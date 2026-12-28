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
	"path/filepath"
	"strings"
	"time"

	memorypkg "ragflow/internal/memory"
)

const agentReminderText = "RAGFlow Memory is available for this session. Use memory_search_facts for extracted facts and observations, memory_search_messages for raw conversation records, and memory_read_record to read a complete record. Repeat the recall after compaction."

func runMemoryHookCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	host := memorypkg.HostCodex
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
		case "--host":
			v, ok := nextVal()
			if !ok || strings.TrimSpace(v) == "" {
				fmt.Fprintln(stderr, "Error: --host requires a value.")
				return 2
			}
			canonical, hostErr := memorypkg.NormalizeHost(v)
			if hostErr != nil {
				fmt.Fprintln(stderr, "Error: "+hostErr.Message)
				return 2
			}
			host = canonical
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		default:
			fmt.Fprintf(stderr, "Error: unknown hook flag %q.\n", name)
			return 2
		}
	}

	raw, err := io.ReadAll(io.LimitReader(env.Stdin, 4<<20))
	if err != nil {
		fmt.Fprintf(stderr, "Warning: failed to read hook event: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	ev, normErr := memorypkg.NormalizeHostEvent(host, raw)
	if normErr != nil {
		fmt.Fprintf(stderr, "Warning: ignoring hook event: %s\n", memorypkg.RedactDiagnostic(normErr.Message))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	configPath, pathErr := resolveMemoryConfigPath(explicitConfigPath, hasExplicitConfig, env)
	if pathErr != nil {
		fmt.Fprintf(stderr, "Warning: failed to resolve memory hook config: %s\n", memorypkg.RedactDiagnostic(pathErr.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	cfg, cfgErr := loadMemoryConfig(configPath)
	if cfgErr != nil {
		fmt.Fprintf(stderr, "Warning: failed to load memory hook config: %s\n", memorypkg.RedactDiagnostic(cfgErr.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	target, _ := memoryTarget(cfg, host, env)
	stateDir, stateErr := resolveMemoryStateDir(env)
	if stateErr != nil {
		fmt.Fprintf(stderr, "Warning: failed to resolve local memory state: %s\n", memorypkg.RedactDiagnostic(stateErr.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	store := memorypkg.OpenSpoolStore(stateDir)
	if err := ensurePrivateDir(filepath.Join(stateDir, "spool")); err != nil {
		fmt.Fprintf(stderr, "Warning: failed to prepare local memory spool: %s\n", memorypkg.RedactDiagnostic(err.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	unlock, lockErr := lockMemoryAgentFile(filepath.Join(stateDir, "spool", "hook.lock"))
	if lockErr != nil {
		fmt.Fprintf(stderr, "Warning: failed to lock local memory spool: %s\n", memorypkg.RedactDiagnostic(lockErr.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	defer unlock()

	now := env.now()
	reminder, handleErr := handleSpoolHookEvent(store, cfg, target, ev, host, env, now)
	if handleErr != nil {
		fmt.Fprintf(stderr, "Warning: local hook capture failed: %s\n", memorypkg.RedactDiagnostic(handleErr.Error()))
		fmt.Fprintln(stdout, "{}")
		return 0
	}
	// Hooks are strictly local: no HTTP request, no scheduler wake, no CLI
	// background flush. Desktop owns scanning and delivery.
	if reminder != "" && ev.HookEventName == memorypkg.EventUserPrompt {
		out := map[string]any{
			"additionalContext": reminder,
			"hookSpecificOutput": map[string]any{
				"hookEventName":     memorypkg.EventUserPrompt,
				"additionalContext": reminder,
			},
		}
		encoded, _ := json.Marshal(out)
		fmt.Fprintln(stdout, string(encoded))
		return 0
	}
	fmt.Fprintln(stdout, "{}")
	return 0
}

func handleSpoolHookEvent(store *memorypkg.SpoolStore, cfg *memorypkg.FileConfig, target memorypkg.HostTarget, ev *memorypkg.Event, host string, env MemoryCLIEnv, now time.Time) (string, error) {
	if ev == nil {
		return "", nil
	}
	sessionID := strings.TrimSpace(ev.SessionID)
	if sessionID == "" {
		return "", nil
	}
	_, _ = store.PruneSnapshots(now)
	subagentInternal := strings.TrimSpace(ev.AgentID) != "" &&
		ev.HookEventName != memorypkg.EventSubagentStart && ev.HookEventName != memorypkg.EventSubagentStop

	agentID := strings.TrimSpace(target.AgentID)
	if agentID == "" {
		agentID = host
	}
	userID := strings.TrimSpace(target.UserID)
	if userID == "" {
		userID = strings.TrimSpace(cfg.Identity)
	}
	identity := strings.TrimSpace(cfg.Identity)
	if identity == "" {
		identity = userID
	}
	remindersOn := memoryRemindersEnabled(cfg, target) && target.ReadEnabled() && strings.TrimSpace(target.MemoryID) != "" && !subagentInternal
	memoryID := strings.TrimSpace(target.MemoryID)
	sessionKeyMemory := memoryID
	if sessionKeyMemory == "" {
		sessionKeyMemory = "-"
	}

	switch ev.HookEventName {
	case memorypkg.EventSessionStart:
		if !subagentInternal {
			_ = store.ClearSessionEnded(host, sessionID)
			if ev.Source == "compact" && target.ReadEnabled() && memoryID != "" {
				if err := markSpoolCompacted(store, host, sessionKeyMemory, sessionID, now); err != nil {
					return "", err
				}
			}
		}
		return "", nil
	case memorypkg.EventPreCompact, memorypkg.EventPostCompact:
		if !subagentInternal && target.ReadEnabled() && memoryID != "" {
			if err := markSpoolCompacted(store, host, sessionKeyMemory, sessionID, now); err != nil {
				return "", err
			}
		}
		return "", nil
	case memorypkg.EventSessionEnd:
		if subagentInternal {
			return "", nil
		}
		if cfg == nil || cfg.SessionEndFlushEnabled() {
			if err := store.WriteSessionEnded(host, sessionID, now); err != nil {
				return "", err
			}
		}
		if err := store.DeleteSnapshotsForSession(host, sessionID); err != nil {
			return "", err
		}
		if err := store.DeleteSessionsForHostSession(host, sessionID); err != nil {
			return "", err
		}
		return "", nil
	case memorypkg.EventUserPrompt:
		if subagentInternal {
			return "", nil
		}
		return handleSpoolHookPrompt(store, cfg, target, ev, host, sessionID, agentID, userID, identity, sessionKeyMemory, remindersOn, now)
	case memorypkg.EventStop, memorypkg.EventInterrupt:
		if subagentInternal {
			return "", nil
		}
		if err := handleSpoolHookCompletion(store, cfg, ev, host, sessionID, now, env); err != nil {
			return "", err
		}
		return "", nil
	default:
		// PreTool/PostTool/Subagent events are not persisted across Hook
		// processes. DSH aggregates tools inside its long-lived plugin; Codex
		// rebuilds current-turn evidence from its trusted transcript on stop.
		return "", nil
	}
}

func markSpoolCompacted(store *memorypkg.SpoolStore, host, memoryID, sessionID string, now time.Time) error {
	sess, err := store.LoadSession(host, memoryID, sessionID)
	if err != nil {
		return err
	}
	sess.CompactedPending = true
	sess.UpdatedAt = now
	return store.SaveSession(sess)
}

func handleSpoolHookPrompt(store *memorypkg.SpoolStore, cfg *memorypkg.FileConfig, target memorypkg.HostTarget, ev *memorypkg.Event, host, sessionID, agentID, userID, identity, sessionKeyMemory string, remindersOn bool, now time.Time) (string, error) {
	sess, err := store.LoadSession(host, sessionKeyMemory, sessionID)
	if err != nil {
		return "", err
	}
	prompt := memorypkg.RedactText(ev.Prompt)
	attachments := redactHookAttachments(ev.Attachments)
	if strings.TrimSpace(prompt) == "" && len(attachments) == 0 {
		return "", nil
	}
	explicitTurnID := strings.TrimSpace(ev.TurnID)
	if explicitTurnID != "" {
		if sess.CompletedTurns[explicitTurnID] || sess.SeenTurns[explicitTurnID] {
			if existing, readErr := store.ReadSnapshot(host, sessionID, explicitTurnID); readErr == nil && existing != nil {
				mergeSnapshotAttachments(store, existing, attachments)
			}
			return "", nil
		}
		if existing, readErr := store.ReadSnapshot(host, sessionID, explicitTurnID); readErr == nil && existing != nil {
			mergeSnapshotAttachments(store, existing, attachments)
			return "", nil
		}
	} else {
		snaps, listErr := store.ListSnapshots(host, sessionID)
		if listErr == nil {
			for _, existing := range snaps {
				if existing.Target.MemoryID == target.MemoryID && existing.Prompt == prompt && equalAttachments(existing.Attachments, attachments) {
					return "", nil
				}
				if existing.Target.MemoryID == target.MemoryID && existing.Prompt == prompt {
					mergeSnapshotAttachments(store, &existing, attachments)
					return "", nil
				}
			}
		}
	}

	reminder := ""
	if remindersOn {
		if !sess.Reminded || sess.CompactedPending {
			reminder = agentReminderText
			sess.Reminded = true
			sess.CompactedPending = false
		}
	}

	turnID := explicitTurnID
	if turnID == "" {
		seq := sess.TurnCount
		for {
			seq++
			candidate := fmt.Sprintf("turn-%d", seq)
			if sess.SeenTurns[candidate] || sess.CompletedTurns[candidate] {
				continue
			}
			turnID = candidate
			sess.TurnCount = seq
			break
		}
	}
	sess.SeenTurns[turnID] = true
	if explicitTurnID != "" && sess.TurnCount < len(sess.SeenTurns) {
		sess.TurnCount = len(sess.SeenTurns)
	}
	if reminder != "" {
		sess.LastRemindedTurn = turnID
	}
	sess.UpdatedAt = now
	if target.ReadEnabled() && strings.TrimSpace(target.MemoryID) != "" {
		if err := store.SaveSession(sess); err != nil {
			return "", err
		}
	}
	if !target.CaptureEnabled() {
		return reminder, nil
	}
	maxBytes := cfg.QueueMaxBytes
	if maxBytes <= 0 {
		maxBytes = memorypkg.DefaultQueueMaxBytes
	}
	if store.UsageBytes() >= maxBytes {
		// Capacity protection never evicts already accepted files; skip this new
		// turn without creating a placeholder.
		return reminder, nil
	}
	conversationAt := hookConversationAt(ev.Timestamp, now)
	snapshot := memorypkg.SpoolSnapshot{
		Version:        memorypkg.SpoolVersion,
		TurnID:         turnID,
		Target:         hookSpoolTarget(cfg, target, host, agentID, userID, identity),
		Host:           host,
		SessionID:      sessionID,
		ConversationAt: conversationAt,
		Prompt:         prompt,
		Attachments:    attachments,
		CWD:            strings.TrimSpace(ev.CWD),
		CreatedAt:      now,
		ExpiresAt:      now.Add(memorypkg.SpoolSnapshotMaxAge),
	}
	if _, err := store.SaveSnapshot(snapshot); err != nil {
		return "", err
	}
	return reminder, nil
}

func hookSpoolTarget(cfg *memorypkg.FileConfig, target memorypkg.HostTarget, host, agentID, userID, identity string) memorypkg.SpoolTarget {
	out := memorypkg.SpoolTarget{
		MemoryID: strings.TrimSpace(target.MemoryID),
		Host:     host,
		AgentID:  agentID,
		UserID:   userID,
		Identity: identity,
	}
	if cfg != nil {
		if instanceID := strings.TrimSpace(cfg.LocalInstanceID); instanceID != "" {
			out.InstanceID = instanceID
		} else if serverURL := strings.TrimSpace(cfg.ServerURL); serverURL != "" {
			if normalized, err := normalizeMemoryBaseURL(serverURL); err == nil {
				out.ServerURL = normalized
			} else {
				out.ServerURL = strings.TrimRight(serverURL, "/")
			}
		}
	}
	return out
}

func handleSpoolHookCompletion(store *memorypkg.SpoolStore, cfg *memorypkg.FileConfig, ev *memorypkg.Event, host, sessionID string, now time.Time, env MemoryCLIEnv) error {
	explicitTurnID := strings.TrimSpace(ev.TurnID)
	var snapshot *memorypkg.SpoolSnapshot
	if explicitTurnID != "" {
		snap, err := store.ReadSnapshot(host, sessionID, explicitTurnID)
		if err != nil {
			// A Stop/Interrupt without the turn-start snapshot cannot be
			// attributed safely; never recover a half-turn or use a later
			// configured target.
			return nil
		}
		snapshot = snap
	} else {
		snaps, err := store.ListSnapshots(host, sessionID)
		if err != nil || len(snaps) != 1 {
			return err
		}
		snapshot = &snaps[0]
	}
	if snapshot == nil {
		return nil
	}
	turnID := snapshot.TurnID
	cleanup := func() {
		_ = store.DeleteSnapshot(snapshot.Host, snapshot.SessionID, snapshot.TurnID)
		markSpoolTurnCompleted(store, snapshot, now)
	}
	if !snapshot.ExpiresAt.IsZero() && now.After(snapshot.ExpiresAt) {
		cleanup()
		return nil
	}
	conversationAt := snapshot.ConversationAt
	if strings.TrimSpace(conversationAt) == "" {
		conversationAt = hookConversationAt(ev.Timestamp, now)
	}
	prompt := snapshot.Prompt
	attachments := redactHookAttachments(snapshot.Attachments)
	cwd := snapshot.CWD
	if cwd == "" {
		cwd = strings.TrimSpace(ev.CWD)
	}
	response := memorypkg.RedactText(ev.LastAssistantMessage)
	progress := redactProgress(ev.Progress)
	interrupted := ev.HookEventName == memorypkg.EventInterrupt || ev.Interrupted || hookInterruptReason(ev.Reason)
	rawExecution := []memorypkg.ExecutionItem{}

	if host == memorypkg.HostDSH && strings.TrimSpace(prompt) == "" && strings.TrimSpace(ev.Prompt) != "" {
		prompt = memorypkg.RedactText(ev.Prompt)
	}
	if len(attachments) == 0 && len(ev.Attachments) > 0 {
		attachments = redactHookAttachments(ev.Attachments)
	}
	rawExecution = append(rawExecution, hookEventExecution(ev, host, cwd)...)

	if host == memorypkg.HostCodex && explicitTurnID != "" {
		if evidence, ok := readTrustedCodexTurnEvidence(env, ev.TranscriptPath, explicitTurnID); ok {
			if strings.TrimSpace(prompt) == "" && strings.TrimSpace(evidence.UserInput) != "" {
				prompt = memorypkg.RedactText(evidence.UserInput)
			}
			if strings.TrimSpace(response) == "" && strings.TrimSpace(evidence.AssistantResponse) != "" {
				response = memorypkg.RedactText(evidence.AssistantResponse)
			}
			if len(progress) == 0 && len(evidence.Progress) > 0 {
				progress = redactProgress(evidence.Progress)
			}
			if len(ev.ToolCalls) == 0 {
				for _, call := range evidence.ToolCalls {
					calls := memorypkg.ExtractExecution(memorypkg.ToolEvent{
						Host: host, CWD: cwd, ToolName: call.Name, ToolInput: call.Input,
						ToolResult: call.Output, IsError: call.IsError, ResultMissing: call.Missing,
					})
					rawExecution = append(rawExecution, calls...)
				}
			}
			if evidence.Aborted {
				interrupted = true
			}
		}
	}
	execution, omitted := memorypkg.CompactExecution(rawExecution, 200)
	turn := memorypkg.Turn{
		UserInput:        prompt,
		AgentResponse:    response,
		Progress:         progress,
		ConversationAt:   conversationAt,
		Execution:        execution,
		ExecutionOmitted: omitted,
		Attachments:      attachments,
	}
	if interrupted {
		if strings.TrimSpace(response) == "" && len(execution) == 0 {
			cleanup()
			return nil
		}
		turn.TurnStatus = memorypkg.TurnStatusInterrupted
	} else {
		if strings.TrimSpace(response) == "" {
			cleanup()
			return nil
		}
		turn.TurnStatus = memorypkg.TurnStatusCompleted
	}
	turn = memorypkg.RedactTurn(turn)
	if err := memorypkg.ValidateTurn(turn, 0); err != nil {
		cleanup()
		return nil
	}
	spoolTurn := memorypkg.SpoolTurn{
		Version:        memorypkg.SpoolVersion,
		TurnID:         turnID,
		Target:         snapshot.Target,
		Source:         memorypkg.SpoolSource{Host: host, SessionID: sessionID, AgentID: snapshot.Target.AgentID, UserID: snapshot.Target.UserID},
		ConversationAt: conversationAt,
		CompletedAt:    now,
		Turn:           turn,
	}
	maxBytes := int64(memorypkg.DefaultQueueMaxBytes)
	if cfg != nil && cfg.QueueMaxBytes > 0 {
		maxBytes = cfg.QueueMaxBytes
	}
	err := store.PublishTurn(spoolTurn, maxBytes)
	cleanup()
	return err
}

func markSpoolTurnCompleted(store *memorypkg.SpoolStore, snapshot *memorypkg.SpoolSnapshot, now time.Time) {
	if snapshot == nil {
		return
	}
	sess, err := store.LoadSession(snapshot.Host, snapshot.Target.MemoryID, snapshot.SessionID)
	if err != nil {
		return
	}
	sess.CompletedTurns[snapshot.TurnID] = true
	sess.UpdatedAt = now
	_ = store.SaveSession(sess)
}

func hookEventExecution(ev *memorypkg.Event, host, cwd string) []memorypkg.ExecutionItem {
	var out []memorypkg.ExecutionItem
	for _, call := range ev.ToolCalls {
		out = append(out, memorypkg.ExtractExecution(memorypkg.ToolEvent{
			Host: host, CWD: cwd, ToolName: call.ToolName, ToolInput: call.ToolInput,
			ToolResult: call.ToolResponse, IsError: call.IsError, ResultMissing: call.ResultMissing,
		})...)
	}
	for _, sub := range ev.Subagents {
		status := strings.TrimSpace(sub.Status)
		if status == "" {
			status = "completed"
		}
		agentType := strings.TrimSpace(sub.AgentType)
		if agentType == "" {
			agentType = "subagent"
		}
		item := memorypkg.ExecutionItem{
			Type:      "subagent",
			AgentType: memorypkg.RedactAndTruncate(agentType, 128),
			Task:      memorypkg.RedactAndTruncate(sub.Task, 512),
			Summary:   memorypkg.RedactAndTruncate(sub.Summary, 512),
			Output:    memorypkg.RedactAndTruncate(sub.Output, memorypkg.FailureOutputMaxRunes),
			Status:    memorypkg.RedactAndTruncate(status, 64),
		}
		if item.Task == "" && item.AgentType == "" && item.Summary == "" {
			item.Summary = memorypkg.RedactAndTruncate(sub.AgentID, 512)
		}
		if item.Summary == "" && item.Task == "" {
			item.Task = "subagent"
		}
		out = append(out, memorypkg.RedactExecutionItem(item))
	}
	return out
}

func readTrustedCodexTurnEvidence(env MemoryCLIEnv, rawPath, turnID string) (*memorypkg.CodexTurnEvidence, bool) {
	if strings.TrimSpace(rawPath) == "" {
		return nil, false
	}
	root := ""
	if v, ok := env.lookupEnv("CODEX_HOME"); ok && strings.TrimSpace(v) != "" {
		root = filepath.Clean(v)
	} else if home, err := env.homeDir(); err == nil && strings.TrimSpace(home) != "" {
		root = filepath.Join(home, ".codex")
	}
	if root == "" {
		return nil, false
	}
	resolved, err := memorypkg.ResolveTrustedTranscriptPath(root, rawPath)
	if err != nil {
		return nil, false
	}
	evidence, err := memorypkg.ReadCodexTurnEvidence(resolved, turnID)
	if err != nil {
		return nil, false
	}
	return evidence, true
}

func hookInterruptReason(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "", "completed", "complete", "success", "stop", "stopped":
		return false
	default:
		return true
	}
}

func hookConversationAt(timestamp string, now time.Time) string {
	if parsed, err := memorypkg.ParseTimestamp(timestamp); err == nil {
		return parsed.Format(time.RFC3339Nano)
	}
	return now.Format(time.RFC3339Nano)
}

func redactHookAttachments(in []memorypkg.Attachment) []memorypkg.Attachment {
	if len(in) == 0 {
		return nil
	}
	out := make([]memorypkg.Attachment, 0, len(in))
	for _, att := range in {
		clean := memorypkg.RedactAttachment(att)
		if clean.Count > 0 || strings.TrimSpace(clean.Filename) != "" || strings.TrimSpace(clean.MimeType) != "" {
			out = append(out, clean)
		}
	}
	return out
}

func redactProgress(in []string) []string {
	var out []string
	for _, item := range in {
		if cleaned := memorypkg.RedactText(item); strings.TrimSpace(cleaned) != "" {
			out = append(out, cleaned)
		}
	}
	return out
}

func equalAttachments(a, b []memorypkg.Attachment) bool {
	if len(a) != len(b) {
		return false
	}
	encodingA, _ := json.Marshal(a)
	encodingB, _ := json.Marshal(b)
	return string(encodingA) == string(encodingB)
}

func mergeSnapshotAttachments(store *memorypkg.SpoolStore, snapshot *memorypkg.SpoolSnapshot, incoming []memorypkg.Attachment) {
	if snapshot == nil || len(incoming) == 0 {
		return
	}
	merged := append([]memorypkg.Attachment(nil), snapshot.Attachments...)
	for _, att := range incoming {
		duplicate := false
		for _, existing := range merged {
			if equalAttachments([]memorypkg.Attachment{existing}, []memorypkg.Attachment{att}) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			merged = append(merged, att)
		}
	}
	if equalAttachments(merged, snapshot.Attachments) {
		return
	}
	snapshot.Attachments = merged
	_ = store.ReplaceSnapshot(*snapshot)
}
