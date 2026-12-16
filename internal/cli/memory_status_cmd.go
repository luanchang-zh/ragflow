package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

type memoryStatusReport struct {
	CWD        string                      `json:"cwd"`
	Connection memoryStatusConnection      `json:"connection"`
	Targets    memoryStatusTargets         `json:"targets"`
	Pipelines  memoryStatusPipelines       `json:"pipelines"`
	Host       memoryStatusHostIntegration `json:"host"`
	Scheduler  memorySchedulerStatus       `json:"scheduler"`
	Queue      memoryStatusQueue           `json:"queue"`
	Recovery   []string                    `json:"recovery_suggestions,omitempty"`
}

type memoryStatusConnection struct {
	BaseURL               string `json:"base_url"`
	Status                string `json:"status"` // connected | unavailable | auth_error | unconfigured
	AuthenticatedUserID   string `json:"authenticated_user_id"`
	ConfiguredPrincipalID string `json:"configured_principal_id,omitempty"`
	APIKeySource          string `json:"api_key_source"`
	Error                 string `json:"error,omitempty"`
}

type memoryStatusTargets struct {
	Hook           memoryStatusTargetEntry `json:"hook"`
	CLI            memoryStatusTargetEntry `json:"cli"`
	MCP            memoryStatusMCPTarget   `json:"mcp"`
	WriteAccess    string                  `json:"write_access"` // writable | read_only | revoked | unknown
	TargetMismatch bool                    `json:"target_mismatch"`
}

type memoryStatusTargetEntry struct {
	Status      string `json:"status"` // bound | override | unbound
	Source      string `json:"source"` // local_binding | env | config | none
	MemoryID    string `json:"memory_id,omitempty"`
	MemoryName  string `json:"memory_name,omitempty"`
	MatchedPath string `json:"matched_path,omitempty"`
	Enabled     bool   `json:"enabled"`
}

type memoryStatusMCPTarget struct {
	Status            string `json:"status"` // verified | mismatch | unknown
	MemoryID          string `json:"memory_id,omitempty"`
	MatchesHookTarget string `json:"matches_hook_target"` // true | false | unknown
	Advisory          string `json:"advisory,omitempty"`
}

type memoryStatusPipelines struct {
	Raw   memoryStatusRawPipeline   `json:"raw"`
	Facts memoryStatusFactsPipeline `json:"facts"`
	Wiki  memoryStatusWikiPipeline  `json:"wiki"`
}

type memoryStatusRawPipeline struct {
	Status string `json:"status"` // enabled | unknown
}

type memoryStatusFactsPipeline struct {
	Enabled             string         `json:"enabled"`  // true | false | unknown
	Progress            string         `json:"progress"` // ready | processing | unavailable | disabled | unknown
	Settled             *bool          `json:"settled,omitempty"`
	OutstandingTasks    *int64         `json:"outstanding_tasks,omitempty"`
	ConsolidationStatus string         `json:"consolidation_status,omitempty"`
	Rows                map[string]any `json:"rows,omitempty"`
}

type memoryStatusWikiPipeline struct {
	Supported bool   `json:"supported"`
	Enabled   bool   `json:"enabled"`
	Status    string `json:"status"` // unsupported
}

type memoryStatusHostIntegration struct {
	CaptureEnabled   bool                        `json:"capture_enabled"`
	RemindEnabled    bool                        `json:"remind_enabled"`
	HooksPath        string                      `json:"hooks_path,omitempty"`
	HooksConfigured  bool                        `json:"hooks_configured"`
	ConfiguredEvents []string                    `json:"configured_events,omitempty"`
	ObservedHosts    map[string]*hostObservation `json:"observed_hosts,omitempty"`
	HooksError       string                      `json:"hooks_error,omitempty"`
}

type memoryStatusQueue struct {
	BufferedTurns          int                `json:"buffered_turns"`
	PendingBatches         int                `json:"pending_batches"`
	RetryBatches           int                `json:"retry_batches"`
	PausedBatches          int                `json:"paused_batches"`
	FrozenBatches          int                `json:"frozen_batches"`
	QuarantinedBatches     int                `json:"quarantined_batches"`
	UsageBytes             int64              `json:"usage_bytes"`
	MaxBytes               int64              `json:"max_bytes"`
	CapacityPaused         bool               `json:"capacity_paused"`
	DroppedIncompleteCount int                `json:"dropped_incomplete_count"`
	SkippedEmptyCount      int                `json:"skipped_empty_count"`
	LastUploadAt           string             `json:"last_upload_at,omitempty"`
	NextIdleSealAt         string             `json:"next_idle_seal_at,omitempty"`
	LastError              string             `json:"last_error,omitempty"`
	PauseReasons           []string           `json:"pause_reasons,omitempty"`
	Metrics                memoryQueueMetrics `json:"metrics,omitempty"`
}

func runMemoryStatusCLI(args []string, explicitConfigPath string, hasExplicitConfig bool, stdout, stderr io.Writer, env MemoryCLIEnv) int {
	outputFormat := "text"
	dirOverride := ""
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
			printMemoryCLIUsage(stdout)
			return 0
		case "--config":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --config requires a file path.")
				return 2
			}
			explicitConfigPath = v
			hasExplicitConfig = true
		case "--dir":
			v, ok := nextVal()
			if !ok {
				fmt.Fprintln(stderr, "Error: --dir requires a path.")
				return 2
			}
			dirOverride = v
		case "--output":
			v, ok := nextVal()
			if !ok || (v != "json" && v != "text" && v != "plain") {
				fmt.Fprintln(stderr, "Error: --output must be text, plain, or json.")
				return 2
			}
			outputFormat = v
		default:
			fmt.Fprintf(stderr, "Error: unknown status flag %q.\n", name)
			return 2
		}
	}

	settings, err := resolveMemoryHookSettings(explicitConfigPath, hasExplicitConfig, env)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %s\n", redactDiagnostic(err.Error()))
		return 2
	}
	cwd := dirOverride
	if cwd == "" {
		cwd, _ = memoryCLIGetwd(env)
	}
	cwd = canonicalLocalPath(cwd)

	report := buildMemoryStatusReport(cwd, settings, env)
	if outputFormat == "json" {
		b, _ := json.Marshal(report)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	writeMemoryStatusText(stdout, report)
	return 0
}

func buildMemoryStatusReport(cwd string, settings *resolvedHookSettings, env MemoryCLIEnv) memoryStatusReport {
	resolver := newLocalDirTargetResolver(settings.Bindings)
	hookBind, hasHookBind := resolver.ResolveHookTarget(cwd)
	cliBind, hasCLIBind := resolver.ResolveCLITarget(cwd)

	report := memoryStatusReport{
		CWD: cwd,
		Connection: memoryStatusConnection{
			BaseURL:               settings.BaseURL,
			Status:                "unavailable",
			AuthenticatedUserID:   "unknown",
			ConfiguredPrincipalID: settings.PrincipalID,
			APIKeySource:          settings.APIKeySource,
		},
		Targets: memoryStatusTargets{
			Hook:        memoryStatusTargetEntry{Status: "unbound", Source: "none"},
			CLI:         memoryStatusTargetEntry{Status: "unbound", Source: "none"},
			MCP:         memoryStatusMCPTarget{Status: "unknown", MatchesHookTarget: "unknown"},
			WriteAccess: "unknown",
		},
		Pipelines: memoryStatusPipelines{
			Raw:   memoryStatusRawPipeline{Status: "unknown"},
			Facts: memoryStatusFactsPipeline{Enabled: "unknown", Progress: "unknown"},
			Wiki:  memoryStatusWikiPipeline{Supported: false, Enabled: false, Status: "unsupported"},
		},
		Scheduler: memoryCLIScheduler(env).Status(),
	}

	if hasHookBind && hookBind != nil {
		report.Targets.Hook = memoryStatusTargetEntry{
			Status:      "bound",
			Source:      hookBind.Source,
			MemoryID:    hookBind.MemoryID,
			MemoryName:  hookBind.MemoryName,
			MatchedPath: hookBind.MatchedPath,
			Enabled:     settings.CaptureEnabled,
		}
	} else if hasCLIBind && cliBind != nil {
		report.Targets.Hook = memoryStatusTargetEntry{
			Status:      "bound",
			Source:      cliBind.Source,
			MemoryID:    cliBind.MemoryID,
			MemoryName:  cliBind.MemoryName,
			MatchedPath: cliBind.MatchedPath,
			Enabled:     false,
		}
	}

	// CLI active target follows explicit trusted precedence: env > config > local binding.
	if settings.ExplicitMemoryID != "" {
		report.Targets.CLI = memoryStatusTargetEntry{
			Status:   "override",
			Source:   settings.ExplicitSource,
			MemoryID: settings.ExplicitMemoryID,
			Enabled:  true,
		}
	} else if hasCLIBind && cliBind != nil {
		report.Targets.CLI = memoryStatusTargetEntry{
			Status:      "bound",
			Source:      cliBind.Source,
			MemoryID:    cliBind.MemoryID,
			MemoryName:  cliBind.MemoryName,
			MatchedPath: cliBind.MatchedPath,
			Enabled:     true,
		}
	}

	// MCP target comparison: never guess when unknown!
	if settings.MCPMemoryID == "" {
		report.Targets.MCP = memoryStatusMCPTarget{
			Status:            "unknown",
			MatchesHookTarget: "unknown",
			Advisory:          "MCP target memory cannot be verified locally; do not assume the MCP endpoint targets this directory's memory.",
		}
	} else if report.Targets.Hook.MemoryID != "" {
		if settings.MCPMemoryID == report.Targets.Hook.MemoryID {
			report.Targets.MCP = memoryStatusMCPTarget{
				Status:            "verified",
				MemoryID:          settings.MCPMemoryID,
				MatchesHookTarget: "true",
			}
		} else {
			report.Targets.MCP = memoryStatusMCPTarget{
				Status:            "mismatch",
				MemoryID:          settings.MCPMemoryID,
				MatchesHookTarget: "false",
				Advisory:          fmt.Sprintf("MCP target (%s) differs from this directory's bound memory (%s); use ragflow-cli instead of MCP for this workspace.", settings.MCPMemoryID, report.Targets.Hook.MemoryID),
			}
			report.Targets.TargetMismatch = true
		}
	} else {
		report.Targets.MCP = memoryStatusMCPTarget{
			Status:            "verified",
			MemoryID:          settings.MCPMemoryID,
			MatchesHookTarget: "unknown",
			Advisory:          "Current directory has no local memory binding.",
		}
	}
	if report.Targets.Hook.MemoryID != "" && report.Targets.CLI.MemoryID != "" && report.Targets.Hook.MemoryID != report.Targets.CLI.MemoryID {
		report.Targets.TargetMismatch = true
	}

	// Host hook inspection (configured vs actually observed kept separate!).
	hooksPath, _ := resolveCodexHooksPath(env)
	inspected := inspectCodexUserHooks(hooksPath)
	report.Host = memoryStatusHostIntegration{
		CaptureEnabled:   settings.CaptureEnabled,
		RemindEnabled:    settings.RemindEnabled,
		HooksPath:        inspected.Path,
		HooksConfigured:  inspected.Configured,
		ConfiguredEvents: inspected.ConfiguredEvents,
		HooksError:       inspected.Error,
	}

	// Local queue inspection (ALWAYS works even when remote is offline!).
	pauseReasonSet := map[string]bool{}
	if store, err := openMemoryQueueStore(env); err == nil {
		_ = store.withLock(func(state *memoryQueueState) error {
			report.Host.ObservedHosts = state.HostObservations
			report.Queue.UsageBytes = store.totalUsageBytesLocked()
			report.Queue.MaxBytes = settings.QueueMaxBytes
			report.Queue.CapacityPaused = state.CapacityPaused
			report.Queue.DroppedIncompleteCount = state.DroppedIncompleteCount
			report.Queue.SkippedEmptyCount = state.SkippedEmptyCount
			report.Queue.LastUploadAt = state.LastUploadAt
			report.Queue.LastError = state.LastError
			report.Queue.Metrics = state.Metrics

			if state.CapacityPaused {
				pauseReasonSet["queue_capacity_full"] = true
			}
			if !settings.CaptureEnabled {
				pauseReasonSet["user_disabled"] = true
			}
			for _, r := range state.RevokedTargets {
				if r != "" {
					pauseReasonSet[r] = true
				}
			}

			idleDur := time.Duration(settings.FlushIdleMinutes) * time.Minute
			var nextSeal time.Time
			for _, sess := range state.Sessions {
				if sess == nil || sess.MemoryID == "" {
					continue
				}
				report.Queue.BufferedTurns += len(sess.ReadyTurns)
				for _, t := range sess.ActiveTurns {
					if _, ok := finalizeQualifiedTurn(t); ok {
						report.Queue.BufferedTurns++
					}
				}
				if anchor := sessionEffectiveIdleAnchor(sess); !anchor.IsZero() {
					candidate := anchor.Add(idleDur)
					if nextSeal.IsZero() || candidate.Before(nextSeal) {
						nextSeal = candidate
					}
				}
			}
			if !nextSeal.IsZero() {
				report.Queue.NextIdleSealAt = nextSeal.Format(time.RFC3339)
			}

			batches, _ := store.listBatchesLocked()
			for _, b := range batches {
				switch b.State {
				case batchStatePending:
					report.Queue.PendingBatches++
				case batchStateRetry:
					report.Queue.RetryBatches++
				case batchStatePaused:
					report.Queue.PausedBatches++
					if b.Reason != "" {
						pauseReasonSet[b.Reason] = true
					}
				case batchStateFrozen:
					report.Queue.FrozenBatches++
					if b.Reason != "" {
						pauseReasonSet[b.Reason] = true
					}
				case batchStateQuarantined:
					report.Queue.QuarantinedBatches++
					if b.Reason != "" {
						pauseReasonSet[b.Reason] = true
					}
				}
			}
			return nil
		})
	}
	for r := range pauseReasonSet {
		report.Queue.PauseReasons = append(report.Queue.PauseReasons, r)
	}
	sort.Strings(report.Queue.PauseReasons)

	// Remote probe (best-effort; never hides local status if unreachable!).
	activeMemID := report.Targets.Hook.MemoryID
	if activeMemID == "" {
		activeMemID = report.Targets.CLI.MemoryID
	}
	if settings.APIKey == "" {
		report.Connection.Status = "unconfigured"
		report.Connection.Error = "API key is not configured."
		report.Recovery = append(report.Recovery, "Configure api_key in trusted rf.yml or set RAGFLOW_API_KEY.")
		return report
	}

	meData, meErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, settings.BaseURL+"/api/v1/users/me", settings.APIKey, nil)
	if meErr != nil {
		if meErr.Error.Code == "ACCESS_DENIED" || meErr.Error.Code == "UNAUTHENTICATED" {
			report.Connection.Status = "auth_error"
			report.Connection.Error = redactDiagnostic(meErr.Error.Message)
			report.Recovery = append(report.Recovery, "API key is expired or invalid; update your credentials and retry paused batches.")
		} else {
			report.Connection.Status = "unavailable"
			report.Connection.Error = redactDiagnostic(meErr.Error.Message)
			report.Recovery = append(report.Recovery, "Remote server is currently unreachable; local queue will automatically retry when connectivity returns.")
		}
		return report
	}
	var me struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(meData, &me) == nil && strings.TrimSpace(me.ID) != "" {
		report.Connection.Status = "connected"
		report.Connection.AuthenticatedUserID = strings.TrimSpace(me.ID)
	} else {
		report.Connection.Status = "unavailable"
		report.Connection.Error = "Unable to decode user identity response."
		return report
	}

	if activeMemID == "" {
		return report
	}

	cfgEndpoint := fmt.Sprintf("%s/api/v1/memories/%s/config", settings.BaseURL, url.PathEscape(activeMemID))
	cfgData, cfgErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, cfgEndpoint, settings.APIKey, nil)
	if cfgErr != nil {
		if cfgErr.Error.Code == "ACCESS_DENIED" || cfgErr.Error.Code == "NOT_FOUND" {
			report.Targets.WriteAccess = "revoked"
			report.Recovery = append(report.Recovery, "Target memory access appears revoked or missing; verify permissions before retrying.")
		}
		return report
	}
	var memCfg struct {
		ID                 string   `json:"id"`
		Name               string   `json:"name"`
		MemoryType         []string `json:"memory_type"`
		OperatorPermission *int32   `json:"operator_permission"`
	}
	if json.Unmarshal(cfgData, &memCfg) == nil {
		if report.Targets.Hook.MemoryID == memCfg.ID && memCfg.Name != "" {
			report.Targets.Hook.MemoryName = memCfg.Name
		}
		if report.Targets.CLI.MemoryID == memCfg.ID && memCfg.Name != "" {
			report.Targets.CLI.MemoryName = memCfg.Name
		}
		if memCfg.OperatorPermission != nil {
			if operatorPermissionAllowsWrite(*memCfg.OperatorPermission) {
				report.Targets.WriteAccess = "writable"
			} else {
				report.Targets.WriteAccess = "read_only"
				report.Recovery = append(report.Recovery, "Authenticated user has read-only access to the target memory; write access is required for capture.")
			}
		} else {
			report.Targets.WriteAccess = "writable"
		}
		report.Pipelines.Raw.Status = "enabled"

		factsEnabled := false
		for _, mt := range memCfg.MemoryType {
			if strings.EqualFold(strings.TrimSpace(mt), "memory_facts") {
				factsEnabled = true
				break
			}
		}
		if factsEnabled {
			report.Pipelines.Facts.Enabled = "true"
		} else {
			report.Pipelines.Facts.Enabled = "false"
			report.Pipelines.Facts.Progress = "disabled"
		}

		// Query GET /api/v1/memories/:id/status to separate Facts enabled switch from processing progress!
		stEndpoint := fmt.Sprintf("%s/api/v1/memories/%s/status", settings.BaseURL, url.PathEscape(activeMemID))
		if stData, stErr := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, stEndpoint, settings.APIKey, nil); stErr == nil {
			var stResp struct {
				Rows          map[string]any `json:"rows"`
				Tasks         map[string]any `json:"tasks"`
				Consolidation map[string]any `json:"consolidation"`
				Settled       *bool          `json:"settled"`
			}
			if json.Unmarshal(stData, &stResp) == nil {
				report.Pipelines.Facts.Rows = stResp.Rows
				report.Pipelines.Facts.Settled = stResp.Settled
				if stResp.Tasks != nil {
					if v, ok := stResp.Tasks["outstanding"].(float64); ok {
						n := int64(v)
						report.Pipelines.Facts.OutstandingTasks = &n
					}
				}
				if stResp.Consolidation != nil {
					if s, ok := stResp.Consolidation["status"].(string); ok {
						report.Pipelines.Facts.ConsolidationStatus = s
					}
				}
				if factsEnabled {
					if stResp.Settled != nil && *stResp.Settled {
						report.Pipelines.Facts.Progress = "ready"
					} else {
						report.Pipelines.Facts.Progress = "processing"
					}
				}
			}
		} else if factsEnabled {
			report.Pipelines.Facts.Progress = "unavailable"
		}
	}

	if report.Host.HooksConfigured && len(report.Host.ObservedHosts) == 0 {
		report.Recovery = append(report.Recovery, "Codex hooks are configured, but no hook events have been observed yet. Ensure you approved the hooks in Codex CLI/Desktop.")
	}
	if report.Queue.CapacityPaused {
		report.Recovery = append(report.Recovery, "Local queue reached capacity limit; new capture is paused until existing batches drain or are discarded.")
	}
	if report.Queue.QuarantinedBatches > 0 {
		report.Recovery = append(report.Recovery, "Some batches are quarantined due to permanent errors; inspect with `ragflow-cli memory queue list`.")
	}
	return report
}

func writeMemoryStatusText(w io.Writer, r memoryStatusReport) {
	fmt.Fprintf(w, "RAGFlow Memory Status\n")
	fmt.Fprintf(w, "  Directory:        %s\n", r.CWD)
	fmt.Fprintf(w, "  Connection:       %s (%s, auth=%s, user=%s)\n", r.Connection.Status, r.Connection.BaseURL, r.Connection.APIKeySource, r.Connection.AuthenticatedUserID)
	if r.Connection.Error != "" {
		fmt.Fprintf(w, "  Connection Error: %s\n", r.Connection.Error)
	}
	fmt.Fprintf(w, "  Hook Target:      status=%s memory=%s (%s) path=%s capture_enabled=%t\n",
		r.Targets.Hook.Status, nonEmptyOrDash(r.Targets.Hook.MemoryID), nonEmptyOrDash(r.Targets.Hook.MemoryName), nonEmptyOrDash(r.Targets.Hook.MatchedPath), r.Targets.Hook.Enabled)
	fmt.Fprintf(w, "  CLI Target:       status=%s source=%s memory=%s (%s)\n",
		r.Targets.CLI.Status, r.Targets.CLI.Source, nonEmptyOrDash(r.Targets.CLI.MemoryID), nonEmptyOrDash(r.Targets.CLI.MemoryName))
	fmt.Fprintf(w, "  MCP Target:       status=%s memory=%s matches_hook=%s\n",
		r.Targets.MCP.Status, nonEmptyOrDash(r.Targets.MCP.MemoryID), r.Targets.MCP.MatchesHookTarget)
	if r.Targets.MCP.Advisory != "" {
		fmt.Fprintf(w, "  MCP Note:         %s\n", r.Targets.MCP.Advisory)
	}
	fmt.Fprintf(w, "  Write Permission: %s\n", r.Targets.WriteAccess)
	fmt.Fprintf(w, "  Pipelines:\n")
	fmt.Fprintf(w, "    Raw:            %s\n", r.Pipelines.Raw.Status)
	fmt.Fprintf(w, "    Facts:          enabled=%s progress=%s\n", r.Pipelines.Facts.Enabled, r.Pipelines.Facts.Progress)
	fmt.Fprintf(w, "    Wiki:           %s (supported=%t, enabled=%t)\n", r.Pipelines.Wiki.Status, r.Pipelines.Wiki.Supported, r.Pipelines.Wiki.Enabled)
	fmt.Fprintf(w, "  Host Integration: hooks_configured=%t remind_enabled=%t observed_hosts=%d\n",
		r.Host.HooksConfigured, r.Host.RemindEnabled, len(r.Host.ObservedHosts))
	fmt.Fprintf(w, "  Scheduler:        platform=%s supported=%t available=%t enabled=%t active=%t\n",
		r.Scheduler.Platform, r.Scheduler.Supported, r.Scheduler.Available, r.Scheduler.Enabled, r.Scheduler.Active)
	if r.Scheduler.Detail != "" {
		fmt.Fprintf(w, "  Scheduler Detail: %s\n", r.Scheduler.Detail)
	}
	fmt.Fprintf(w, "  Local Queue:      buffered_turns=%d pending=%d retry=%d paused=%d frozen=%d quarantined=%d\n",
		r.Queue.BufferedTurns, r.Queue.PendingBatches, r.Queue.RetryBatches, r.Queue.PausedBatches, r.Queue.FrozenBatches, r.Queue.QuarantinedBatches)
	fmt.Fprintf(w, "  Queue Usage:      %d / %d bytes (capacity_paused=%t)\n", r.Queue.UsageBytes, r.Queue.MaxBytes, r.Queue.CapacityPaused)
	if r.Queue.LastUploadAt != "" {
		fmt.Fprintf(w, "  Last Upload:      %s\n", r.Queue.LastUploadAt)
	}
	if r.Queue.NextIdleSealAt != "" {
		fmt.Fprintf(w, "  Next Idle Seal:   %s\n", r.Queue.NextIdleSealAt)
	}
	if len(r.Queue.PauseReasons) > 0 {
		fmt.Fprintf(w, "  Pause Reasons:    %s\n", strings.Join(r.Queue.PauseReasons, ", "))
	}
	if r.Queue.LastError != "" {
		fmt.Fprintf(w, "  Last Error:       %s\n", r.Queue.LastError)
	}
	if len(r.Recovery) > 0 {
		fmt.Fprintf(w, "  Recovery:\n")
		for _, hint := range r.Recovery {
			fmt.Fprintf(w, "    - %s\n", hint)
		}
	}
}

func nonEmptyOrDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}
