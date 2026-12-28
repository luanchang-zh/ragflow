//
//  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	memorypkg "ragflow/internal/memory"
	"sort"
	"strings"
)

type memorySchedulerStatus struct {
	Supported bool   `json:"supported"`
	Installed bool   `json:"installed"`
	Enabled   bool   `json:"enabled"`
	Kind      string `json:"kind,omitempty"`
}

// memoryCLISchedulerStatus reports that delivery is owned by the Desktop spool
// consumer; setup, hook, uninstall and status never touch external schedulers.
func memoryCLISchedulerStatus() memorySchedulerStatus {
	return memorySchedulerStatus{Kind: "desktop-spool"}
}

type agentBatchSummary struct {
	BatchID      string `json:"batch_id"`
	State        string `json:"state"`
	Reason       string `json:"reason,omitempty"`
	Host         string `json:"host,omitempty"`
	MemoryID     string `json:"memory_id"`
	SessionID    string `json:"session_id"`
	AgentID      string `json:"agent_id"`
	TurnCount    int    `json:"turn_count"`
	PayloadBytes int    `json:"payload_bytes"`
	Attempts     int    `json:"attempts,omitempty"`
	LastError    string `json:"last_error,omitempty"`
	SealedAt     string `json:"sealed_at"`
	NextRetryAt  string `json:"next_retry_at,omitempty"`
	RawID        string `json:"raw_id,omitempty"`
}

type agentQueueStatus struct {
	Version                int                 `json:"version"`
	HostObservations       map[string]any      `json:"host_observations,omitempty"`
	ActiveSessions         int                 `json:"active_sessions"`
	ActiveTurns            int                 `json:"active_turns"`
	ReadyTurns             int                 `json:"ready_turns"`
	CapacityPaused         bool                `json:"capacity_paused"`
	DroppedIncompleteCount int                 `json:"dropped_incomplete_count,omitempty"`
	SkippedEmptyCount      int                 `json:"skipped_empty_count,omitempty"`
	LastUploadAt           string              `json:"last_upload_at,omitempty"`
	LastError              string              `json:"last_error,omitempty"`
	Metrics                map[string]any      `json:"metrics,omitempty"`
	Batches                map[string]int      `json:"batches"`
	BatchList              []agentBatchSummary `json:"batch_list,omitempty"`
	UsageBytes             int64               `json:"usage_bytes"`
	QueueMaxBytes          int64               `json:"queue_max_bytes"`
}

type agentStatusResult struct {
	ConfigPath    string                          `json:"config_path"`
	ConfigPresent bool                            `json:"config_present"`
	Hosts         map[string]memorypkg.HostTarget `json:"hosts,omitempty"`
	Capabilities  []memorypkg.HostCapabilities    `json:"capabilities,omitempty"`
	Hooks         map[string]agentHooksInspect    `json:"hooks,omitempty"`
	Queue         *agentQueueStatus               `json:"queue,omitempty"`
	Scheduler     memorySchedulerStatus           `json:"scheduler"`
}

type agentFlushSummary struct {
	SealedCount      int      `json:"sealed_count"`
	UploadedCount    int      `json:"uploaded_count"`
	Deduplicated     int      `json:"deduplicated_count"`
	RetryCount       int      `json:"retry_count"`
	PausedCount      int      `json:"paused_count"`
	FrozenCount      int      `json:"frozen_count"`
	QuarantinedCount int      `json:"quarantined_count"`
	ForgottenCleared int      `json:"forgotten_cleared_count"`
	SkippedCount     int      `json:"skipped_count"`
	ManagedBy        string   `json:"managed_by,omitempty"`
	Errors           []string `json:"errors,omitempty"`
}

type agentCaptureEnvelope struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

func spoolManifestSummaries(inspect *memorypkg.SpoolInspect) (map[string]int, []agentBatchSummary) {
	counts := map[string]int{}
	if inspect == nil {
		return counts, nil
	}
	for state, count := range inspect.ManifestCounts {
		counts[state] = count
	}
	list := make([]agentBatchSummary, 0, len(inspect.ManifestList))
	for _, item := range inspect.ManifestList {
		list = append(list, agentBatchSummary{
			BatchID: item.BatchID, State: item.State, Reason: item.Reason,
			Host: item.Host, MemoryID: item.MemoryID, SessionID: item.SessionID,
			AgentID: item.AgentID, TurnCount: item.TurnCount,
			LastError: item.Reason, SealedAt: item.CreatedAt, RawID: item.RawID,
		})
	}
	return counts, list
}

func runMemoryStatusCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	format := "text"
	hostFilter := ""
	for i := 0; i < len(args); i++ {
		name, val, hasInline := strings.Cut(args[i], "=")
		nextVal := func() (string, bool) {
			if hasInline {
				return val, true
			}
			if i+1 >= len(args) {
				return "", false
			}
			i++
			return args[i], true
		}
		switch name {
		case "--help", "-h":
			printMemoryAgentCLIUsage(stdout)
			return 0
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "text" && v != "plain") {
				fmt.Fprintln(stderr, "Error: --output must be json or text.")
				return 2
			}
			format = v
		case "--host":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --host requires a value.")
				return 2
			}
			canonical, hostErr := memorypkg.NormalizeHost(v)
			if hostErr != nil {
				fmt.Fprintln(stderr, "Error: "+hostErr.Message)
				return 2
			}
			hostFilter = canonical
		case "--dir":
			if _, ok := nextVal(); !ok {
				fmt.Fprintln(stderr, "Error: --dir requires a value.")
				return 2
			}
		default:
			fmt.Fprintf(stderr, "Error: unknown status flag %q.\n", name)
			return 2
		}
	}
	configPath, err := resolveMemoryConfigPath(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return 2
	}
	cfg, err := loadMemoryConfig(configPath)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		return 2
	}
	result := &agentStatusResult{ConfigPath: configPath, ConfigPresent: len(cfg.Hosts) > 0, Hosts: cfg.Hosts}
	for _, host := range []string{memorypkg.HostCodex, memorypkg.HostDSH, memorypkg.HostWorkBuddy} {
		if hostFilter != "" && host != hostFilter {
			continue
		}
		result.Capabilities = append(result.Capabilities, memorypkg.HostCapabilitiesFor(host))
	}
	result.Hooks = map[string]agentHooksInspect{}
	if hostFilter == "" || hostFilter == memorypkg.HostCodex {
		path, _ := resolveCodexHooksPath(env, "")
		result.Hooks[memorypkg.HostCodex] = inspectAgentHooks(path, memorypkg.HostCodex, codexManagedEvents)
	}
	if hostFilter == "" || hostFilter == memorypkg.HostWorkBuddy {
		path, _ := resolveWorkBuddySettingsPath(env, "")
		result.Hooks[memorypkg.HostWorkBuddy] = inspectAgentHooks(path, memorypkg.HostWorkBuddy, workBuddyManagedEvents)
	}
	if hostFilter == "" || hostFilter == memorypkg.HostDSH {
		pluginDir := resolveDSHPluginTargetDir(configPath, "", env)
		patch := pluginDir + "/ragflow-memory.patch.yml"
		result.Hooks[memorypkg.HostDSH] = agentHooksInspect{Path: patch, Configured: fileExists(patch)}
	}
	stateDir, stateErr := resolveMemoryStateDir(env)
	if stateErr != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(stateErr.Error()))
		return 1
	}
	inspect, inspectErr := memorypkg.OpenSpoolStore(stateDir).Inspect()
	if inspectErr != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(inspectErr.Error()))
		return 1
	}
	counts, list := spoolManifestSummaries(inspect)
	if hostFilter != "" {
		filtered := make([]agentBatchSummary, 0, len(list))
		for _, item := range list {
			if item.Host == hostFilter {
				filtered = append(filtered, item)
			}
		}
		list = filtered
		counts = map[string]int{}
		for _, item := range list {
			counts[item.State]++
		}
	}
	queue := &agentQueueStatus{
		Version:          1,
		HostObservations: map[string]any{},
		ActiveSessions:   inspect.SessionCount,
		ActiveTurns:      inspect.SnapshotCount,
		ReadyTurns:       inspect.TurnCount,
		CapacityPaused:   cfg.QueueMaxBytes > 0 && inspect.UsageBytes >= cfg.QueueMaxBytes,
		Batches:          counts,
		BatchList:        list,
		UsageBytes:       inspect.UsageBytes,
		QueueMaxBytes:    cfg.QueueMaxBytes,
	}
	if len(list) > 0 && list[len(list)-1].LastError != "" {
		queue.LastError = list[len(list)-1].LastError
	}
	result.Queue = queue
	result.Scheduler = memoryCLISchedulerStatus()
	if format == "json" {
		encoded, _ := json.Marshal(result)
		fmt.Fprintln(stdout, string(encoded))
		return 0
	}
	fmt.Fprintln(stdout, "RAGFlow Agent Memory status")
	fmt.Fprintf(stdout, "  config: %s\n", result.ConfigPath)
	hosts := make([]string, 0, len(result.Hosts))
	for h := range result.Hosts {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	for _, h := range hosts {
		t := result.Hosts[h]
		fmt.Fprintf(stdout, "  target[%s]: memory=%s mode=%s reminders=%t\n", h, t.MemoryID, t.Mode, memoryRemindersEnabled(cfg, t))
	}
	for _, h := range []string{memorypkg.HostCodex, memorypkg.HostDSH, memorypkg.HostWorkBuddy} {
		if hook, ok := result.Hooks[h]; ok {
			fmt.Fprintf(stdout, "  hooks[%s]: %s configured=%t\n", h, hook.Path, hook.Configured)
		}
	}
	fmt.Fprintf(stdout, "  scheduler: installed=%t enabled=%t supported=%t kind=%s\n", result.Scheduler.Installed, result.Scheduler.Enabled, result.Scheduler.Supported, result.Scheduler.Kind)
	if result.Queue != nil {
		q := result.Queue
		fmt.Fprintf(stdout, "  queue: sessions=%d active_turns=%d ready_turns=%d usage=%d/%d paused=%t\n", q.ActiveSessions, q.ActiveTurns, q.ReadyTurns, q.UsageBytes, q.QueueMaxBytes, q.CapacityPaused)
		states := make([]string, 0, len(q.Batches))
		for s := range q.Batches {
			states = append(states, s)
		}
		sort.Strings(states)
		for _, s := range states {
			fmt.Fprintf(stdout, "    %s: %d\n", s, q.Batches[s])
		}
		if q.LastError != "" {
			fmt.Fprintf(stdout, "  last error: %s\n", q.LastError)
		}
	}
	return 0
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func parseStrictInt(value string) (int, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || strings.ContainsAny(trimmed, ".eE") {
		return 0, fmt.Errorf("not an integer")
	}
	var n int
	if _, err := fmt.Sscan(trimmed, &n); err != nil || fmt.Sprintf("%d", n) != trimmed {
		return 0, fmt.Errorf("not an integer")
	}
	return n, nil
}

func findSpoolManifest(store *memorypkg.SpoolStore, batchID string) (*memorypkg.SpoolManifest, error) {
	names, err := store.ListManifestFiles()
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		manifest, readErr := store.ReadManifest(name)
		if readErr != nil {
			continue
		}
		if manifest.BatchID == batchID {
			return manifest, nil
		}
	}
	return nil, fmt.Errorf("batch %q was not found in the local spool", batchID)
}

func runMemoryQueueCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		printMemoryAgentCLIUsage(stdout)
		return 0
	}
	sub := args[0]
	rest := args[1:]
	format := "plain"
	yes := false
	stateFilter := ""
	var positional []string
	for i := 0; i < len(rest); i++ {
		name, val, hasInline := strings.Cut(rest[i], "=")
		nextVal := func() (string, bool) {
			if hasInline {
				return val, true
			}
			if i+1 >= len(rest) {
				return "", false
			}
			i++
			return rest[i], true
		}
		switch name {
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "plain" && v != "text") {
				fmt.Fprintln(stderr, "Error: --output must be json or plain.")
				return 2
			}
			format = v
		case "--yes":
			yes = true
		case "--state":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --state requires a value.")
				return 2
			}
			stateFilter = v
		default:
			if strings.HasPrefix(name, "-") {
				fmt.Fprintf(stderr, "Error: unknown queue flag %q.\n", name)
				return 2
			}
			positional = append(positional, rest[i])
		}
	}
	configPath, pathErr := resolveMemoryConfigPath(explicitConfigPath, hasExplicitConfig, env)
	if pathErr != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(pathErr.Error()))
		return 2
	}
	if _, cfgErr := loadMemoryConfig(configPath); cfgErr != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(cfgErr.Error()))
		return 2
	}
	stateDir, stateErr := resolveMemoryStateDir(env)
	if stateErr != nil {
		fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(stateErr.Error()))
		return 2
	}
	store := memorypkg.OpenSpoolStore(stateDir)
	switch sub {
	case "list":
		inspect, inspectErr := store.Inspect()
		if inspectErr != nil {
			fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(inspectErr.Error()))
			return 1
		}
		counts, list := spoolManifestSummaries(inspect)
		if stateFilter != "" {
			var filtered []agentBatchSummary
			for _, item := range list {
				if item.State == stateFilter {
					filtered = append(filtered, item)
				}
			}
			list = filtered
		}
		if format == "json" {
			encoded, _ := json.Marshal(map[string]any{"batches": list, "counts": counts})
			fmt.Fprintln(stdout, string(encoded))
			return 0
		}
		if len(list) == 0 {
			fmt.Fprintln(stdout, "No queued batches.")
			return 0
		}
		for _, item := range list {
			fmt.Fprintf(stdout, "%s\t%s\thost=%s\tmemory=%s\tturns=%d\tbytes=%d\tsealed=%s\n",
				item.BatchID, item.State, item.Host, item.MemoryID, item.TurnCount, item.PayloadBytes, item.SealedAt)
			if item.Reason != "" || item.LastError != "" {
				fmt.Fprintf(stdout, "  reason=%s error=%s\n", item.Reason, item.LastError)
			}
		}
		return 0
	case "retry":
		if len(positional) != 1 {
			fmt.Fprintln(stderr, "Error: queue retry requires a batch_id.")
			return 2
		}
		id := positional[0]
		manifest, findErr := findSpoolManifest(store, id)
		if findErr != nil {
			fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(findErr.Error()))
			return 1
		}
		if manifest.State == memorypkg.SpoolStateRejected {
			manifest.State = memorypkg.SpoolStatePending
			manifest.LastReason = ""
			manifest.UpdatedAt = env.now()
			if saveErr := store.SaveManifest(manifest); saveErr != nil {
				fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(saveErr.Error()))
				return 1
			}
		}
		if format == "json" {
			fmt.Fprintf(stdout, "{\"batch_id\":%q,\"state\":%q}\n", id, manifest.State)
		} else {
			fmt.Fprintf(stdout, "Batch %s state is %s (the desktop consumer owns delivery).\n", id, manifest.State)
		}
		return 0
	case "discard":
		if len(positional) != 1 {
			fmt.Fprintln(stderr, "Error: queue discard requires a batch_id.")
			return 2
		}
		id := positional[0]
		if !yes {
			fmt.Fprintln(stderr, "Error: queue discard requires --yes to confirm removing local captured data.")
			return 2
		}
		manifest, findErr := findSpoolManifest(store, id)
		if findErr != nil {
			fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(findErr.Error()))
			return 1
		}
		for _, member := range manifest.Members {
			_ = store.RemoveTurnFile(member.File)
		}
		if removeErr := store.RemoveManifest(manifest.BatchID); removeErr != nil {
			fmt.Fprintf(stderr, "Error: %s\n", memorypkg.RedactDiagnostic(removeErr.Error()))
			return 1
		}
		if format == "json" {
			fmt.Fprintf(stdout, "{\"batch_id\":%q,\"discarded\":true}\n", id)
		} else {
			fmt.Fprintf(stdout, "Batch %s discarded.\n", id)
		}
		return 0
	default:
		fmt.Fprintf(stderr, "Error: unknown queue subcommand %q (expected list, retry, discard).\n", sub)
		return 2
	}
}
