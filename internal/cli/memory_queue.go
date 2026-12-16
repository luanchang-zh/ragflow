package cli

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"ragflow/internal/service"
)

const (
	batchStatePending     = "pending"
	batchStateRetry       = "retry"
	batchStatePaused      = "paused"
	batchStateFrozen      = "frozen"
	batchStateQuarantined = "quarantined"
)

type memoryHookEvent struct {
	HookEventName        string         `json:"hook_event_name"`
	SessionID            string         `json:"session_id"`
	TurnID               string         `json:"turn_id,omitempty"`
	CWD                  string         `json:"cwd,omitempty"`
	WorkspaceCWD         string         `json:"workspace_cwd,omitempty"`
	Model                string         `json:"model,omitempty"`
	PermissionMode       string         `json:"permission_mode,omitempty"`
	Source               string         `json:"source,omitempty"`
	Reason               string         `json:"reason,omitempty"`
	Trigger              string         `json:"trigger,omitempty"`
	Prompt               string         `json:"prompt,omitempty"`
	ToolName             string         `json:"tool_name,omitempty"`
	ToolUseID            string         `json:"tool_use_id,omitempty"`
	ParentToolUseID      string         `json:"parent_tool_use_id,omitempty"`
	ReviewOnly           bool           `json:"review_only,omitempty"`
	ToolInput            map[string]any `json:"tool_input,omitempty"`
	ToolResponse         any            `json:"tool_response,omitempty"`
	LastAssistantMessage string         `json:"last_assistant_message,omitempty"`
	StopHookActive       bool           `json:"stop_hook_active,omitempty"`
	AgentID              string         `json:"agent_id,omitempty"`
	AgentType            string         `json:"agent_type,omitempty"`
	Timestamp            string         `json:"timestamp,omitempty"`
	CreatedAt            string         `json:"created_at,omitempty"`
	// RawPayload captures optional structured fields (such as attachments) without
	// failing on future host extensions. transcript_path is intentionally ignored.
	RawPayload map[string]any `json:"-"`
}

type memoryQueueState struct {
	Version                int                         `json:"version"`
	HostObservations       map[string]*hostObservation `json:"host_observations,omitempty"`
	Sessions               map[string]*sessionBuffer   `json:"sessions,omitempty"`
	RevokedTargets         map[string]string           `json:"revoked_targets,omitempty"`
	ForgottenKeys          map[string]string           `json:"forgotten_keys,omitempty"`
	DroppedIncompleteCount int                         `json:"dropped_incomplete_count,omitempty"`
	SkippedEmptyCount      int                         `json:"skipped_empty_count,omitempty"`
	CapacityPaused         bool                        `json:"capacity_paused,omitempty"`
	LastUploadAt           string                      `json:"last_upload_at,omitempty"`
	LastError              string                      `json:"last_error,omitempty"`
	Metrics                memoryQueueMetrics          `json:"metrics,omitempty"`
}

type hostObservation struct {
	Host        string `json:"host"`
	EventCount  int    `json:"event_count"`
	LastEventAt string `json:"last_event_at"`
	LastEvent   string `json:"last_event,omitempty"`
}

type memoryQueueMetrics struct {
	HookSamples          int     `json:"hook_samples,omitempty"`
	HookTotalMs          float64 `json:"hook_total_ms,omitempty"`
	HookMaxMs            float64 `json:"hook_max_ms,omitempty"`
	UploadConfirmSamples int     `json:"upload_confirm_samples,omitempty"`
	UploadConfirmTotalMs float64 `json:"upload_confirm_total_ms,omitempty"`
	UploadConfirmMaxMs   float64 `json:"upload_confirm_max_ms,omitempty"`
}

type sessionBuffer struct {
	Key                      string                       `json:"key"`
	BaseURL                  string                       `json:"base_url"`
	MemoryID                 string                       `json:"memory_id"`
	PrincipalID              string                       `json:"principal_id,omitempty"`
	AgentID                  string                       `json:"agent_id"`
	SessionID                string                       `json:"session_id"`
	Host                     string                       `json:"host,omitempty"`
	CWD                      string                       `json:"cwd,omitempty"`
	TurnCount                int                          `json:"turn_count"`
	CapturedTurnSeq          int                          `json:"captured_turn_seq,omitempty"`
	CompactedPendingReminder bool                         `json:"compacted_pending_reminder,omitempty"`
	LastRemindedTurnID       string                       `json:"last_reminded_turn_id,omitempty"`
	SeenTurns                map[string]bool              `json:"seen_turns,omitempty"`
	CompletedTurns           map[string]bool              `json:"completed_turns,omitempty"`
	ActiveTurns              map[string]*inFlightTurn     `json:"active_turns,omitempty"`
	ActiveTurnOrder          []string                     `json:"active_turn_order,omitempty"`
	ReadyTurns               []service.MemoryRawWriteTurn `json:"ready_turns,omitempty"`
	LastEnqueuedAt           string                       `json:"last_enqueued_at,omitempty"`
	UpdatedAt                string                       `json:"updated_at,omitempty"`
}

type inFlightTurn struct {
	TurnID              string                         `json:"turn_id"`
	ConversationAt      string                         `json:"conversation_at"`
	LastActivityAt      string                         `json:"last_activity_at"`
	UserInputs          []string                       `json:"user_inputs,omitempty"`
	Attachments         []service.MemoryTurnAttachment `json:"attachments,omitempty"`
	PendingTools        map[string]pendingToolCall     `json:"pending_tools,omitempty"`
	PendingSubagents    map[string]pendingSubagent     `json:"pending_subagents,omitempty"`
	RawExecution        []service.MemoryExecutionItem  `json:"raw_execution,omitempty"`
	CandidateResponse   string                         `json:"candidate_response,omitempty"`
	CandidateValid      bool                           `json:"candidate_valid,omitempty"`
	CandidateAt         string                         `json:"candidate_at,omitempty"`
	ExplicitInterrupted bool                           `json:"explicit_interrupted,omitempty"`
	InterruptedAt       string                         `json:"interrupted_at,omitempty"`
	SeenEvents          map[string]bool                `json:"seen_events,omitempty"`
	Promoted            bool                           `json:"promoted,omitempty"`
}

type pendingToolCall struct {
	ToolUseID string         `json:"tool_use_id"`
	ToolName  string         `json:"tool_name"`
	ToolInput map[string]any `json:"tool_input,omitempty"`
}

type pendingSubagent struct {
	AgentID   string `json:"agent_id"`
	AgentType string `json:"agent_type,omitempty"`
	Task      string `json:"task,omitempty"`
}

// sealedMemoryBatch is stored atomically in its own 0600 file under batches/.
// Its target binding, idempotency key, and serialized request payload are frozen
// at seal time and never silently rewritten on retry or config change.
type sealedMemoryBatch struct {
	BatchID        string          `json:"batch_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	BaseURL        string          `json:"base_url"`
	MemoryID       string          `json:"memory_id"`
	PrincipalID    string          `json:"principal_id,omitempty"`
	AgentID        string          `json:"agent_id"`
	SessionID      string          `json:"session_id"`
	Host           string          `json:"host,omitempty"`
	State          string          `json:"state"`
	Reason         string          `json:"reason,omitempty"`
	SealTrigger    string          `json:"seal_trigger,omitempty"`
	TurnCount      int             `json:"turn_count"`
	PayloadBytes   int             `json:"payload_bytes"`
	CreatedAt      string          `json:"created_at"`
	SealedAt       string          `json:"sealed_at"`
	LastAttemptAt  string          `json:"last_attempt_at,omitempty"`
	NextRetryAt    string          `json:"next_retry_at,omitempty"`
	Attempts       int             `json:"attempts,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	RawID          string          `json:"raw_id,omitempty"`
	Request        json.RawMessage `json:"request"`
}

type memoryQueueStore struct {
	rootDir    string
	batchesDir string
	statePath  string
	lockPath   string
}

func openMemoryQueueStore(env MemoryCLIEnv) (*memoryQueueStore, error) {
	cfgDir, err := env.UserConfigDir()
	if err != nil || strings.TrimSpace(cfgDir) == "" {
		return nil, fmt.Errorf("cannot resolve user config directory: %w", err)
	}
	root := filepath.Join(cfgDir, "ragflow", "memory-hook")
	batches := filepath.Join(root, "batches")
	if err := os.MkdirAll(batches, 0700); err != nil {
		return nil, err
	}
	for _, dir := range []string{root, batches} {
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("invalid private memory queue directory: %s", dir)
		}
		if err := os.Chmod(dir, 0700); err != nil {
			return nil, err
		}
	}
	return &memoryQueueStore{
		rootDir:    root,
		batchesDir: batches,
		statePath:  filepath.Join(root, "state.json"),
		lockPath:   filepath.Join(root, "lock"),
	}, nil
}

func (q *memoryQueueStore) withLock(fn func(state *memoryQueueState) error) error {
	unlock, err := lockMemoryQueueFile(q.lockPath)
	if err != nil {
		return err
	}
	defer unlock()
	state, err := q.loadStateLocked()
	if err != nil {
		return err
	}
	if err := fn(state); err != nil {
		return err
	}
	return q.saveStateLocked(state)
}

func (q *memoryQueueStore) loadStateLocked() (*memoryQueueState, error) {
	state := &memoryQueueState{
		Version:          1,
		HostObservations: map[string]*hostObservation{},
		Sessions:         map[string]*sessionBuffer{},
		RevokedTargets:   map[string]string{},
		ForgottenKeys:    map[string]string{},
	}
	data, err := os.ReadFile(q.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return state, nil
		}
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return state, nil
	}
	if err := json.Unmarshal(data, state); err != nil {
		return nil, fmt.Errorf("corrupt local hook state: %w", err)
	}
	if state.HostObservations == nil {
		state.HostObservations = map[string]*hostObservation{}
	}
	if state.Sessions == nil {
		state.Sessions = map[string]*sessionBuffer{}
	}
	if state.RevokedTargets == nil {
		state.RevokedTargets = map[string]string{}
	}
	if state.ForgottenKeys == nil {
		state.ForgottenKeys = map[string]string{}
	}
	return state, nil
}

func (q *memoryQueueStore) saveStateLocked(state *memoryQueueState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return atomicWritePrivateFile(q.rootDir, q.statePath, data)
}

func (q *memoryQueueStore) saveBatchLocked(b *sealedMemoryBatch) error {
	data, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return atomicWritePrivateFile(q.batchesDir, filepath.Join(q.batchesDir, b.BatchID+".json"), data)
}

func (q *memoryQueueStore) loadBatchLocked(batchID string) (*sealedMemoryBatch, error) {
	if !isSafeBatchID(batchID) {
		return nil, errors.New("invalid batch_id")
	}
	path := filepath.Join(q.batchesDir, batchID+".json")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("batch %s not found or unsafe permissions", batchID)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var b sealedMemoryBatch
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

func (q *memoryQueueStore) deleteBatchLocked(batchID string) error {
	if !isSafeBatchID(batchID) {
		return errors.New("invalid batch_id")
	}
	err := os.Remove(filepath.Join(q.batchesDir, batchID+".json"))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (q *memoryQueueStore) listBatchesLocked() ([]*sealedMemoryBatch, error) {
	entries, err := os.ReadDir(q.batchesDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []*sealedMemoryBatch
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		if b, err := q.loadBatchLocked(id); err == nil {
			out = append(out, b)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SealedAt != out[j].SealedAt {
			return out[i].SealedAt < out[j].SealedAt
		}
		return out[i].BatchID < out[j].BatchID
	})
	return out, nil
}

func (q *memoryQueueStore) totalUsageBytesLocked() int64 {
	var total int64
	if info, err := os.Stat(q.statePath); err == nil {
		total += info.Size()
	}
	if entries, err := os.ReadDir(q.batchesDir); err == nil {
		for _, e := range entries {
			if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			if info, err := e.Info(); err == nil {
				total += info.Size()
			}
		}
	}
	return total
}

func isSafeBatchID(id string) bool {
	if len(id) < 8 || len(id) > 80 {
		return false
	}
	for _, r := range id {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

func newRandomBatchID() string {
	var buf [12]byte
	_, _ = rand.Read(buf[:])
	return "b-" + hex.EncodeToString(buf[:])
}

func eventFingerprint(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:12])
}

// hookIngestResult describes the local outcome of one Hook invocation.
type hookIngestResult struct {
	Captured        bool
	SealedBatchIDs  []string
	ShouldWakeFlush bool
	ReminderText    string
	SkippedReason   string
}

// ingestHookEvent processes a single Codex hook event strictly locally (no
// network calls!) under the queue flock.
func (q *memoryQueueStore) ingestHookEvent(
	now time.Time,
	host string,
	settings *resolvedHookSettings,
	ev memoryHookEvent,
) (*hookIngestResult, error) {
	started := time.Now()
	res := &hookIngestResult{}
	if host == "" {
		host = "codex"
	}
	cwd := strings.TrimSpace(ev.WorkspaceCWD)
	if cwd == "" {
		cwd = strings.TrimSpace(ev.CWD)
	}
	resolver := newLocalDirTargetResolver(settings.Bindings)
	hookTarget, matchedHook := resolver.ResolveHookTarget(cwd)
	cliTarget, matchedCLI := resolver.ResolveCLITarget(cwd)

	err := q.withLock(func(state *memoryQueueState) error {
		// Record real host observation (separates configured vs observed in status).
		obs := state.HostObservations[host]
		if obs == nil {
			obs = &hostObservation{Host: host}
			state.HostObservations[host] = obs
		}
		obs.EventCount++
		obs.LastEventAt = now.Format(time.RFC3339)
		obs.LastEvent = ev.HookEventName

		// Housekeeping: expire incomplete turns > 24h without touching valid ready turns or sealed batches.
		expireIncompleteTurnsLocked(state, now)

		// Determine reminder independently from capture!
		targetForReminder := hookTarget
		if targetForReminder == nil && matchedCLI {
			targetForReminder = cliTarget
		}
		sessKeyForReminder := ""
		if targetForReminder != nil && strings.TrimSpace(ev.SessionID) != "" {
			sessKeyForReminder = targetForReminder.MemoryID + "::" + strings.TrimSpace(ev.SessionID)
		} else if strings.TrimSpace(ev.SessionID) != "" {
			sessKeyForReminder = "_remind::" + strings.TrimSpace(ev.SessionID)
		}

		// Subagent internal events carry a non-empty agent_id on UserPromptSubmit,
		// PreToolUse, PostToolUse, PreCompact, and PostCompact. They must never
		// count as main-session turns or trigger main-session reminders.
		isSubagentInternal := strings.TrimSpace(ev.AgentID) != "" &&
			ev.HookEventName != "SubagentStart" &&
			ev.HookEventName != "SubagentStop"

		// Handle compaction signals for reminder even if capture is disabled.
		if !isSubagentInternal && (ev.HookEventName == "PreCompact" || ev.HookEventName == "PostCompact" ||
			(ev.HookEventName == "SessionStart" && ev.Source == "compact")) && sessKeyForReminder != "" {
			sess := ensureSessionBuffer(state, sessKeyForReminder, settings.BaseURL, targetIDOrEmpty(targetForReminder), host, ev.SessionID, cwd)
			sess.CompactedPendingReminder = true
			sess.UpdatedAt = now.Format(time.RFC3339)
		}

		// Compute a consistent main-session turn ID if UserPromptSubmit lacks turn_id.
		explicitTurnID := strings.TrimSpace(ev.TurnID)
		resolvedPromptTurnID := explicitTurnID
		if !isSubagentInternal && ev.HookEventName == "UserPromptSubmit" && resolvedPromptTurnID == "" && sessKeyForReminder != "" {
			if existing, ok := state.Sessions[sessKeyForReminder]; ok && existing != nil {
				// If an unnamed prompt replays an already-active unfinalized turn verbatim,
				// bind it to that active turn ID so neither reminder TurnCount nor capture double-counts.
				reusedActive := ""
				if len(existing.ActiveTurnOrder) > 0 {
					lastTID := existing.ActiveTurnOrder[len(existing.ActiveTurnOrder)-1]
					if lastTurn := existing.ActiveTurns[lastTID]; lastTurn != nil && !lastTurn.CandidateValid && !lastTurn.ExplicitInterrupted {
						rp := redactMemoryText(ev.Prompt)
						atts := extractTurnAttachments(ev.RawPayload)
						if lastTurn.SeenEvents[eventFingerprint("prompt", lastTID, rp, attachmentsFingerprint(atts))] {
							reusedActive = lastTID
						}
					}
				}
				if reusedActive != "" {
					resolvedPromptTurnID = reusedActive
				} else {
					seq := existing.CapturedTurnSeq
					if existing.TurnCount > seq {
						seq = existing.TurnCount
					}
					resolvedPromptTurnID = fmt.Sprintf("turn-%d", seq+1)
				}
			} else {
				resolvedPromptTurnID = "turn-1"
			}
		}

		// Reminder evaluation on UserPromptSubmit (at most once per main-session turn!).
		if !isSubagentInternal && ev.HookEventName == "UserPromptSubmit" && settings.RemindEnabled && sessKeyForReminder != "" {
			sess := ensureSessionBuffer(state, sessKeyForReminder, settings.BaseURL, targetIDOrEmpty(targetForReminder), host, ev.SessionID, cwd)
			turnID := resolvedPromptTurnID
			if turnID == "" {
				turnID = fmt.Sprintf("turn-%d", sess.TurnCount+1)
			}
			// Do not re-count or re-remind on a replayed already-completed turn.
			if explicitTurnID == "" || !sess.CompletedTurns[explicitTurnID] {
				isNewTurn := !sess.SeenTurns[turnID]
				if isNewTurn {
					sess.SeenTurns[turnID] = true
					sess.TurnCount++
				}
				shouldRemind := false
				if sess.LastRemindedTurnID != turnID {
					if sess.TurnCount == 1 {
						shouldRemind = true
					} else if settings.RemindEveryTurns > 0 && sess.TurnCount > 1 && (sess.TurnCount-1)%settings.RemindEveryTurns == 0 {
						shouldRemind = true
					} else if sess.CompactedPendingReminder {
						shouldRemind = true
					}
				}
				if shouldRemind {
					sess.LastRemindedTurnID = turnID
					sess.CompactedPendingReminder = false
					res.ReminderText = buildMemoryToolReminder(settings, targetForReminder)
				}
			}
		}

		// Now handle auto-capture boundary checks.
		if !settings.CaptureEnabled {
			res.SkippedReason = "capture_disabled"
			return nil
		}
		if !matchedHook || hookTarget == nil {
			res.SkippedReason = "directory_unbound"
			return nil
		}
		if strings.TrimSpace(ev.SessionID) == "" {
			res.SkippedReason = "missing_session_id"
			return nil
		}
		if reason, revoked := state.RevokedTargets[hookTarget.MemoryID]; revoked && reason != "" {
			res.SkippedReason = "target_revoked"
			return nil
		}

		// Check event time against binding enabled_at boundary (only new turns after enablement).
		eventTime := parseEventTimestampOrNow(ev, now)
		if !hookTarget.EnabledAt.IsZero() && eventTime.Before(hookTarget.EnabledAt) {
			res.SkippedReason = "before_enabled_at"
			return nil
		}

		// Capacity enforcement (256 MiB default): pause new capture without evicting old batches!
		// Allow Stop/Interrupt/SessionEnd to seal already-buffered turns so drainage can proceed.
		usage := q.totalUsageBytesLocked()
		isDrainTransition := ev.HookEventName == "Stop" || ev.HookEventName == "Interrupt" || ev.HookEventName == "SessionEnd"
		if usage >= settings.QueueMaxBytes {
			state.CapacityPaused = true
			if !isDrainTransition {
				res.SkippedReason = "queue_capacity_full"
				return nil
			}
		} else if state.CapacityPaused {
			state.CapacityPaused = false
		}

		sessKey := hookTarget.MemoryID + "::" + strings.TrimSpace(ev.SessionID)
		sess := ensureSessionBuffer(state, sessKey, settings.BaseURL, hookTarget.MemoryID, host, ev.SessionID, cwd)
		if sess.PrincipalID == "" && settings.PrincipalID != "" {
			sess.PrincipalID = settings.PrincipalID
		}
		sess.UpdatedAt = now.Format(time.RFC3339)
		if sess.SeenTurns == nil {
			sess.SeenTurns = map[string]bool{}
		}

		idleDur := time.Duration(settings.FlushIdleMinutes) * time.Minute

		// Before accepting a new main-session turn, separate any already idle-expired batch!
		if ev.HookEventName == "UserPromptSubmit" && !isSubagentInternal {
			if sealed, err := q.sealExpiredSessionLocked(state, sess, settings, now, idleDur); err != nil {
				return err
			} else if len(sealed) > 0 {
				res.SealedBatchIDs = append(res.SealedBatchIDs, sealed...)
				res.ShouldWakeFlush = true
			}
		}

		switch ev.HookEventName {
		case "SessionStart":
			// Never import history on resume/fork. Just track session metadata.
			res.Captured = true

		case "UserPromptSubmit":
			if isSubagentInternal {
				// Record subagent task prompt on the pending subagent record without
				// creating a main-session turn.
				if turn := findTargetTurnForTool(sess, ev.TurnID); turn != nil && turn.PendingSubagents != nil {
					if p, ok := turn.PendingSubagents[ev.AgentID]; ok && p.Task == "" {
						p.Task = truncateRunes(strings.TrimSpace(redactMemoryText(ev.Prompt)), 200)
						turn.PendingSubagents[ev.AgentID] = p
					}
				}
				res.SkippedReason = "subagent_prompt"
				return nil
			}
			turnID := resolvedPromptTurnID
			if explicitTurnID != "" && sess.CompletedTurns[explicitTurnID] {
				// Replayed UserPromptSubmit for an already-promoted/completed turn:
				// MUST NOT inflate turn count, resurrect the turn, or extend clocks!
				res.SkippedReason = "duplicate_completed_turn"
				return nil
			}
			redactedPrompt := redactMemoryText(ev.Prompt)
			attachments := extractTurnAttachments(ev.RawPayload)
			if strings.TrimSpace(redactedPrompt) == "" && len(attachments) == 0 {
				state.SkippedEmptyCount++
				res.SkippedReason = "empty_user_input"
				return nil
			}
			if explicitTurnID == "" {
				// If an unnamed turn's exact prompt was just delivered while still active
				// (not yet finalized with a reply), deduplicate against that active turn.
				if len(sess.ActiveTurnOrder) > 0 {
					lastTID := sess.ActiveTurnOrder[len(sess.ActiveTurnOrder)-1]
					if lastTurn := sess.ActiveTurns[lastTID]; lastTurn != nil && !lastTurn.CandidateValid && !lastTurn.ExplicitInterrupted {
						if lastTurn.SeenEvents[eventFingerprint("prompt", lastTID, redactedPrompt, attachmentsFingerprint(attachments))] {
							return nil
						}
					}
				}
				sess.CapturedTurnSeq++
				if turnID == "" || sess.CompletedTurns[turnID] || sess.ActiveTurns[turnID] != nil {
					turnID = fmt.Sprintf("turn-%d", sess.CapturedTurnSeq)
				}
				for sess.CompletedTurns[turnID] || sess.ActiveTurns[turnID] != nil {
					sess.CapturedTurnSeq++
					turnID = fmt.Sprintf("turn-%d", sess.CapturedTurnSeq)
				}
			}
			// If a new turn is starting, finalize any prior active turns that have valid candidates/interrupts!
			if _, alreadyActive := sess.ActiveTurns[turnID]; !alreadyActive {
				if explicitTurnID != "" && !sess.SeenTurns[turnID] {
					sess.CapturedTurnSeq++
				}
				sealed, err := q.promoteOtherQualifiedTurnsLocked(state, sess, turnID, settings, now)
				if err != nil {
					return err
				}
				if len(sealed) > 0 {
					res.SealedBatchIDs = append(res.SealedBatchIDs, sealed...)
					res.ShouldWakeFlush = true
				}
			}
			sess.SeenTurns[turnID] = true
			turn := ensureInFlightTurn(sess, turnID, eventTime)
			fp := eventFingerprint("prompt", turnID, redactedPrompt, attachmentsFingerprint(attachments))
			if turn.SeenEvents[fp] {
				// Duplicate event replay: do NOT duplicate input or extend clocks!
				return nil
			}
			turn.SeenEvents[fp] = true
			if strings.TrimSpace(redactedPrompt) != "" {
				turn.UserInputs = append(turn.UserInputs, redactedPrompt)
			}
			if len(attachments) > 0 {
				turn.Attachments = append(turn.Attachments, attachments...)
			}
			// Appending input to an in-flight turn invalidates any prior Stop candidate!
			turn.CandidateValid = false
			turn.LastActivityAt = now.Format(time.RFC3339)
			res.Captured = true

		case "PreToolUse":
			if isSubagentInternal {
				res.SkippedReason = "subagent_internal_tool"
				return nil
			}
			if ev.ReviewOnly {
				res.SkippedReason = "review_only"
				return nil
			}
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			redactedInput := redactAnyMap(ev.ToolInput)
			inputJSON, _ := json.Marshal(redactedInput)
			fp := eventFingerprint("pre", turn.TurnID, ev.ToolUseID, ev.ToolName, string(inputJSON))
			if turn.SeenEvents[fp] {
				return nil
			}
			turn.SeenEvents[fp] = true
			turn.CandidateValid = false
			turn.LastActivityAt = now.Format(time.RFC3339)
			if ev.ToolUseID != "" {
				if turn.PendingTools == nil {
					turn.PendingTools = map[string]pendingToolCall{}
				}
				turn.PendingTools[ev.ToolUseID] = pendingToolCall{
					ToolUseID: ev.ToolUseID,
					ToolName:  ev.ToolName,
					ToolInput: redactedInput,
				}
			}
			res.Captured = true

		case "PostToolUse":
			if isSubagentInternal {
				res.SkippedReason = "subagent_internal_tool"
				return nil
			}
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			respJSON, _ := json.Marshal(ev.ToolResponse)
			fp := eventFingerprint("post", turn.TurnID, ev.ToolUseID, ev.ToolName, string(respJSON))
			if turn.SeenEvents[fp] {
				return nil
			}
			turn.SeenEvents[fp] = true
			turn.CandidateValid = false
			turn.LastActivityAt = now.Format(time.RFC3339)
			toolName := ev.ToolName
			toolInput := ev.ToolInput
			if ev.ToolUseID != "" && turn.PendingTools != nil {
				if pending, ok := turn.PendingTools[ev.ToolUseID]; ok {
					if toolName == "" {
						toolName = pending.ToolName
					}
					if len(toolInput) == 0 {
						toolInput = pending.ToolInput
					}
					delete(turn.PendingTools, ev.ToolUseID)
				}
			}
			extracted := extractExecutionFromToolEvent(cwd, toolName, toolInput, ev.ToolResponse)
			if len(extracted) > 0 {
				turn.RawExecution = append(turn.RawExecution, extracted...)
			}
			res.Captured = true

		case "SubagentStart":
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			fp := eventFingerprint("substart", turn.TurnID, ev.AgentID, ev.AgentType)
			if turn.SeenEvents[fp] {
				return nil
			}
			turn.SeenEvents[fp] = true
			turn.CandidateValid = false
			turn.LastActivityAt = now.Format(time.RFC3339)
			if turn.PendingSubagents == nil {
				turn.PendingSubagents = map[string]pendingSubagent{}
			}
			turn.PendingSubagents[ev.AgentID] = pendingSubagent{AgentID: ev.AgentID, AgentType: ev.AgentType}
			res.Captured = true

		case "SubagentStop":
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			redactedSummary := truncateRunes(strings.TrimSpace(redactMemoryText(ev.LastAssistantMessage)), 300)
			fp := eventFingerprint("substop", turn.TurnID, ev.AgentID, ev.AgentType, redactedSummary)
			if turn.SeenEvents[fp] {
				return nil
			}
			turn.SeenEvents[fp] = true
			turn.CandidateValid = false
			turn.LastActivityAt = now.Format(time.RFC3339)
			agentType := ev.AgentType
			subTask := ""
			if turn.PendingSubagents != nil {
				if p, ok := turn.PendingSubagents[ev.AgentID]; ok {
					if agentType == "" {
						agentType = p.AgentType
					}
					subTask = p.Task
					delete(turn.PendingSubagents, ev.AgentID)
				}
			}
			if agentType == "" {
				agentType = "subagent"
			}
			turn.RawExecution = append(turn.RawExecution, redactExecutionItem(service.MemoryExecutionItem{
				Type:      "subagent",
				AgentType: agentType,
				Task:      subTask,
				Status:    "completed",
				Summary:   redactedSummary,
			}))
			res.Captured = true

		case "Stop":
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			redactedReply := redactMemoryText(ev.LastAssistantMessage)
			fp := eventFingerprint("stop", turn.TurnID, fmt.Sprintf("%t", ev.StopHookActive), redactedReply)
			if turn.SeenEvents[fp] {
				// Duplicate Stop event: MUST NOT extend idle timer or duplicate candidate!
				return nil
			}
			turn.SeenEvents[fp] = true
			if strings.TrimSpace(redactedReply) != "" {
				turn.CandidateResponse = redactedReply
				turn.CandidateValid = true
				turn.CandidateAt = now.Format(time.RFC3339)
				turn.LastActivityAt = now.Format(time.RFC3339)
				sess.LastEnqueuedAt = now.Format(time.RFC3339)
				res.Captured = true

				// Check if this completed candidate hits the batch turn count (5) or
				// soft code-point threshold (32,000); if so, seal immediately and
				// actively wake the uploader without waiting for the next scan.
				if finalized, ok := finalizeQualifiedTurn(turn); ok {
					turnRunes := estimateTurnRunes(finalized)
					curRunes := 0
					for _, rt := range sess.ReadyTurns {
						curRunes += estimateTurnRunes(rt)
					}
					hitTurns := len(sess.ReadyTurns)+1 >= settings.FlushTurns
					hitChars := curRunes+turnRunes >= settings.FlushChars || turnRunes >= settings.FlushChars
					if hitTurns || hitChars {
						turn.Promoted = true
						markCompletedTurn(sess, turn.TurnID)
						delete(sess.ActiveTurns, turn.TurnID)
						removeFromOrder(&sess.ActiveTurnOrder, turn.TurnID)
						sealed, err := q.enqueueFinalizedTurnLocked(state, sess, finalized, settings, now)
						if err != nil {
							return err
						}
						if len(sealed) > 0 {
							res.SealedBatchIDs = append(res.SealedBatchIDs, sealed...)
							res.ShouldWakeFlush = true
						}
					}
				}
			}

		case "Interrupt":
			turn := findTargetTurnForTool(sess, ev.TurnID)
			if turn == nil {
				return nil
			}
			fp := eventFingerprint("interrupt", turn.TurnID)
			if turn.SeenEvents[fp] {
				return nil
			}
			turn.SeenEvents[fp] = true
			turn.ExplicitInterrupted = true
			turn.CandidateValid = false
			turn.InterruptedAt = now.Format(time.RFC3339)
			turn.LastActivityAt = now.Format(time.RFC3339)
			if len(normalizeTurnExecution(turn.RawExecution)) > 0 {
				sess.LastEnqueuedAt = now.Format(time.RFC3339)
			}
			res.Captured = true

		case "SessionEnd":
			if settings.FlushOnSessionEnd {
				sealed, err := q.sealAllQualifiedOnSessionEndLocked(state, sess, settings, now)
				if err != nil {
					return err
				}
				if len(sealed) > 0 {
					res.SealedBatchIDs = append(res.SealedBatchIDs, sealed...)
					res.ShouldWakeFlush = true
				}
			}
			res.Captured = true
		}

		// Record hook execution latency metric.
		durMs := float64(time.Since(started).Microseconds()) / 1000.0
		state.Metrics.HookSamples++
		state.Metrics.HookTotalMs += durMs
		if durMs > state.Metrics.HookMaxMs {
			state.Metrics.HookMaxMs = durMs
		}
		return nil
	})
	return res, err
}

// sealIdleBatchesLocked scans all sessions for expired incomplete turns (>24h)
// and idle-expired open batches (>= flush_idle_minutes since last valid enqueue).
func (q *memoryQueueStore) sealIdleBatchesLocked(state *memoryQueueState, settings *resolvedHookSettings, now time.Time) ([]string, error) {
	expireIncompleteTurnsLocked(state, now)
	idleDur := time.Duration(settings.FlushIdleMinutes) * time.Minute
	var sealedAll []string
	for _, sess := range state.Sessions {
		if sess == nil || sess.MemoryID == "" {
			continue
		}
		sealed, err := q.sealExpiredSessionLocked(state, sess, settings, now, idleDur)
		if err != nil {
			return sealedAll, err
		}
		sealedAll = append(sealedAll, sealed...)
	}
	return sealedAll, nil
}

func (q *memoryQueueStore) sealExpiredSessionLocked(state *memoryQueueState, sess *sessionBuffer, settings *resolvedHookSettings, now time.Time, idleDur time.Duration) ([]string, error) {
	if idleDur <= 0 {
		idleDur = time.Duration(memoryHookDefaultFlushIdleMinutes) * time.Minute
	}
	// Check if the session has any qualified active turn or ready turns whose last valid enqueue has expired.
	lastEnq := sessionEffectiveIdleAnchor(sess)
	if lastEnq.IsZero() || now.Sub(lastEnq) < idleDur {
		return nil, nil
	}
	// Promote qualified active turns whose own candidate/interrupt timestamp is also due.
	var sealed []string
	var remainOrder []string
	for _, tid := range sess.ActiveTurnOrder {
		turn := sess.ActiveTurns[tid]
		if turn == nil || turn.Promoted {
			delete(sess.ActiveTurns, tid)
			continue
		}
		if finalized, ok := finalizeQualifiedTurn(turn); ok {
			turn.Promoted = true
			markCompletedTurn(sess, tid)
			delete(sess.ActiveTurns, tid)
			s, err := q.enqueueFinalizedTurnLocked(state, sess, finalized, settings, now)
			if err != nil {
				return sealed, err
			}
			sealed = append(sealed, s...)
		} else {
			remainOrder = append(remainOrder, tid)
		}
	}
	sess.ActiveTurnOrder = remainOrder
	if len(sess.ReadyTurns) > 0 {
		id, err := q.sealReadyTurnsLocked(state, sess, "idle", now)
		if err != nil {
			return sealed, err
		}
		if id != "" {
			sealed = append(sealed, id)
		}
	}
	return sealed, nil
}

func (q *memoryQueueStore) promoteOtherQualifiedTurnsLocked(state *memoryQueueState, sess *sessionBuffer, currentTurnID string, settings *resolvedHookSettings, now time.Time) ([]string, error) {
	var sealed []string
	var remainOrder []string
	for _, tid := range sess.ActiveTurnOrder {
		turn := sess.ActiveTurns[tid]
		if turn == nil || turn.Promoted {
			delete(sess.ActiveTurns, tid)
			continue
		}
		if tid == currentTurnID {
			remainOrder = append(remainOrder, tid)
			continue
		}
		if finalized, ok := finalizeQualifiedTurn(turn); ok {
			turn.Promoted = true
			markCompletedTurn(sess, tid)
			delete(sess.ActiveTurns, tid)
			s, err := q.enqueueFinalizedTurnLocked(state, sess, finalized, settings, now)
			if err != nil {
				return sealed, err
			}
			sealed = append(sealed, s...)
		} else {
			remainOrder = append(remainOrder, tid)
		}
	}
	sess.ActiveTurnOrder = remainOrder
	return sealed, nil
}

func (q *memoryQueueStore) sealAllQualifiedOnSessionEndLocked(state *memoryQueueState, sess *sessionBuffer, settings *resolvedHookSettings, now time.Time) ([]string, error) {
	var sealed []string
	var remainOrder []string
	for _, tid := range sess.ActiveTurnOrder {
		turn := sess.ActiveTurns[tid]
		if turn == nil || turn.Promoted {
			delete(sess.ActiveTurns, tid)
			continue
		}
		if finalized, ok := finalizeQualifiedTurn(turn); ok {
			turn.Promoted = true
			markCompletedTurn(sess, tid)
			delete(sess.ActiveTurns, tid)
			s, err := q.enqueueFinalizedTurnLocked(state, sess, finalized, settings, now)
			if err != nil {
				return sealed, err
			}
			sealed = append(sealed, s...)
		} else {
			remainOrder = append(remainOrder, tid)
		}
	}
	sess.ActiveTurnOrder = remainOrder
	if len(sess.ReadyTurns) > 0 {
		id, err := q.sealReadyTurnsLocked(state, sess, "session_end", now)
		if err != nil {
			return sealed, err
		}
		if id != "" {
			sealed = append(sealed, id)
		}
	}
	return sealed, nil
}

// enqueueFinalizedTurnLocked enforces the 32,000 Unicode code point soft threshold
// (sealing the old batch before adding a turn that would exceed it, and sealing an
// oversized single turn independently) and the 5-turn batch threshold.
func (q *memoryQueueStore) enqueueFinalizedTurnLocked(
	state *memoryQueueState,
	sess *sessionBuffer,
	turn service.MemoryRawWriteTurn,
	settings *resolvedHookSettings,
	now time.Time,
) ([]string, error) {
	var sealed []string
	turnRunes := estimateTurnRunes(turn)
	curRunes := 0
	for _, rt := range sess.ReadyTurns {
		curRunes += estimateTurnRunes(rt)
	}
	// If adding this turn would exceed flush_chars (32,000), seal the existing batch FIRST!
	if len(sess.ReadyTurns) > 0 && curRunes+turnRunes > settings.FlushChars {
		id, err := q.sealReadyTurnsLocked(state, sess, "chars", now)
		if err != nil {
			return sealed, err
		}
		if id != "" {
			sealed = append(sealed, id)
		}
	}
	sess.ReadyTurns = append(sess.ReadyTurns, turn)
	sess.LastEnqueuedAt = now.Format(time.RFC3339)

	// Recalculate total code points across all buffered turns so BOTH single oversized
	// turns and multi-turn batches reaching exact flush_chars (32,000) seal immediately!
	totalRunes := 0
	for _, rt := range sess.ReadyTurns {
		totalRunes += estimateTurnRunes(rt)
	}
	if len(sess.ReadyTurns) >= settings.FlushTurns {
		id, err := q.sealReadyTurnsLocked(state, sess, "turns", now)
		if err != nil {
			return sealed, err
		}
		if id != "" {
			sealed = append(sealed, id)
		}
		return sealed, nil
	}
	if totalRunes >= settings.FlushChars {
		id, err := q.sealReadyTurnsLocked(state, sess, "chars", now)
		if err != nil {
			return sealed, err
		}
		if id != "" {
			sealed = append(sealed, id)
		}
	}
	return sealed, nil
}

func (q *memoryQueueStore) sealReadyTurnsLocked(state *memoryQueueState, sess *sessionBuffer, trigger string, now time.Time) (string, error) {
	if len(sess.ReadyTurns) == 0 {
		return "", nil
	}
	batchID := newRandomBatchID()
	idemKey := fmt.Sprintf("hook-%s-%s", sanitizeKeyFragment(sess.SessionID, 40), batchID)
	if len(idemKey) > 128 {
		idemKey = idemKey[:128]
	}
	// Build exact POST /api/v1/messages payload (frozen at seal time!).
	// Note: user_id is populated at upload time only if empty? NO — wait:
	// API token requests require user_id! If PrincipalID was captured/resolved,
	// include it; if captured offline before identity was ever resolved, uploader
	// binds principal on first verified identity BEFORE sending, and freezes it.
	reqObj := service.MemoryRawWriteRequest{
		MemoryID:       sess.MemoryID,
		UserID:         sess.PrincipalID,
		AgentID:        sess.AgentID,
		SessionID:      sess.SessionID,
		Origin:         service.MemoryAgentOriginHook,
		IdempotencyKey: idemKey,
		Messages:       append([]service.MemoryRawWriteTurn(nil), sess.ReadyTurns...),
	}
	reqBytes, err := json.Marshal(reqObj)
	if err != nil {
		return "", err
	}
	batch := &sealedMemoryBatch{
		BatchID:        batchID,
		IdempotencyKey: idemKey,
		BaseURL:        sess.BaseURL,
		MemoryID:       sess.MemoryID,
		PrincipalID:    sess.PrincipalID,
		AgentID:        sess.AgentID,
		SessionID:      sess.SessionID,
		Host:           sess.Host,
		State:          batchStatePending,
		SealTrigger:    trigger,
		TurnCount:      len(sess.ReadyTurns),
		PayloadBytes:   len(reqBytes),
		CreatedAt:      now.Format(time.RFC3339),
		SealedAt:       now.Format(time.RFC3339),
		Request:        reqBytes,
	}
	if err := q.saveBatchLocked(batch); err != nil {
		return "", err
	}
	sess.ReadyTurns = nil
	sess.LastEnqueuedAt = ""
	return batchID, nil
}

func finalizeQualifiedTurn(turn *inFlightTurn) (service.MemoryRawWriteTurn, bool) {
	if turn == nil || turn.ConversationAt == "" {
		return service.MemoryRawWriteTurn{}, false
	}
	userInput := strings.Join(turn.UserInputs, "\n\n")
	hasInput := strings.TrimSpace(userInput) != "" || len(turn.Attachments) > 0
	if !hasInput {
		return service.MemoryRawWriteTurn{}, false
	}
	normalizedExec := normalizeTurnExecution(turn.RawExecution)
	budgetedExec, omitted := applyTurnExecutionBudget(normalizedExec, memoryHookTurnExecutionRuneBudget)

	if turn.CandidateValid && strings.TrimSpace(turn.CandidateResponse) != "" {
		return service.MemoryRawWriteTurn{
			UserInput:        userInput,
			AgentResponse:    turn.CandidateResponse,
			ConversationAt:   turn.ConversationAt,
			Execution:        budgetedExec,
			ExecutionOmitted: omitted,
			Attachments:      turn.Attachments,
		}, true
	}
	if turn.ExplicitInterrupted && len(budgetedExec) > 0 {
		return service.MemoryRawWriteTurn{
			UserInput:        userInput,
			ConversationAt:   turn.ConversationAt,
			Execution:        budgetedExec,
			ExecutionOmitted: omitted,
			Attachments:      turn.Attachments,
			TurnStatus:       service.MemoryTurnStatusInterrupted,
		}, true
	}
	return service.MemoryRawWriteTurn{}, false
}

// expireIncompleteTurnsLocked clears temporary bodies of unformed turns that
// have no valid candidate reply and no explicit interrupt+execution after 24h
// since last meaningful activity, preserving only a redacted anomaly counter.
func expireIncompleteTurnsLocked(state *memoryQueueState, now time.Time) {
	for _, sess := range state.Sessions {
		if sess == nil || len(sess.ActiveTurns) == 0 {
			continue
		}
		var keepOrder []string
		for _, tid := range sess.ActiveTurnOrder {
			turn := sess.ActiveTurns[tid]
			if turn == nil {
				delete(sess.ActiveTurns, tid)
				continue
			}
			// Never expire turns that already have a valid candidate or qualified interrupt!
			if _, qualified := finalizeQualifiedTurn(turn); qualified {
				keepOrder = append(keepOrder, tid)
				continue
			}
			lastAct, err := time.Parse(time.RFC3339Nano, turn.LastActivityAt)
			if err != nil {
				lastAct, err = time.Parse(time.RFC3339Nano, turn.ConversationAt)
			}
			if err == nil && now.Sub(lastAct) >= memoryHookIncompleteTurnRetention {
				delete(sess.ActiveTurns, tid)
				state.DroppedIncompleteCount++
				continue
			}
			keepOrder = append(keepOrder, tid)
		}
		sess.ActiveTurnOrder = keepOrder
	}
}

func sessionEffectiveIdleAnchor(sess *sessionBuffer) time.Time {
	var latest time.Time
	consider := func(ts string) {
		if ts == "" {
			return
		}
		if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			if latest.IsZero() || t.After(latest) {
				latest = t
			}
		}
	}
	if len(sess.ReadyTurns) > 0 {
		consider(sess.LastEnqueuedAt)
	}
	for _, turn := range sess.ActiveTurns {
		if _, ok := finalizeQualifiedTurn(turn); ok {
			if turn.CandidateValid {
				consider(turn.CandidateAt)
			} else if turn.ExplicitInterrupted {
				consider(turn.InterruptedAt)
			}
		}
	}
	return latest
}

func ensureSessionBuffer(state *memoryQueueState, key, baseURL, memoryID, host, sessionID, cwd string) *sessionBuffer {
	sess := state.Sessions[key]
	if sess == nil {
		agentID := host
		if agentID == "" {
			agentID = "codex"
		}
		sess = &sessionBuffer{
			Key:            key,
			BaseURL:        baseURL,
			MemoryID:       memoryID,
			AgentID:        agentID,
			SessionID:      sessionID,
			Host:           host,
			CWD:            cwd,
			SeenTurns:      map[string]bool{},
			CompletedTurns: map[string]bool{},
			ActiveTurns:    map[string]*inFlightTurn{},
		}
		state.Sessions[key] = sess
	}
	if sess.SeenTurns == nil {
		sess.SeenTurns = map[string]bool{}
	}
	if sess.CompletedTurns == nil {
		sess.CompletedTurns = map[string]bool{}
	}
	if sess.ActiveTurns == nil {
		sess.ActiveTurns = map[string]*inFlightTurn{}
	}
	return sess
}

func markCompletedTurn(sess *sessionBuffer, turnID string) {
	if sess == nil || strings.TrimSpace(turnID) == "" {
		return
	}
	if sess.CompletedTurns == nil {
		sess.CompletedTurns = map[string]bool{}
	}
	sess.CompletedTurns[turnID] = true
}

func ensureInFlightTurn(sess *sessionBuffer, turnID string, firstAt time.Time) *inFlightTurn {
	t := sess.ActiveTurns[turnID]
	if t == nil {
		ts := firstAt.Format(time.RFC3339)
		t = &inFlightTurn{
			TurnID:         turnID,
			ConversationAt: ts,
			LastActivityAt: ts,
			PendingTools:   map[string]pendingToolCall{},
			SeenEvents:     map[string]bool{},
		}
		sess.ActiveTurns[turnID] = t
		sess.ActiveTurnOrder = append(sess.ActiveTurnOrder, turnID)
	}
	if t.SeenEvents == nil {
		t.SeenEvents = map[string]bool{}
	}
	return t
}

func findTargetTurnForTool(sess *sessionBuffer, turnID string) *inFlightTurn {
	tid := strings.TrimSpace(turnID)
	if tid != "" {
		// When an explicit turn_id is supplied, ONLY match that exact active turn;
		// never fall back to a different active turn (prevents cross-turn misattribution).
		return sess.ActiveTurns[tid]
	}
	for i := len(sess.ActiveTurnOrder) - 1; i >= 0; i-- {
		if t := sess.ActiveTurns[sess.ActiveTurnOrder[i]]; t != nil {
			return t
		}
	}
	return nil
}

func parseEventTimestampOrNow(ev memoryHookEvent, now time.Time) time.Time {
	for _, raw := range []string{ev.Timestamp, ev.CreatedAt} {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return t
		}
	}
	return now
}

func attachmentsFingerprint(atts []service.MemoryTurnAttachment) string {
	if len(atts) == 0 {
		return ""
	}
	b, _ := json.Marshal(atts)
	return string(b)
}

func targetIDOrEmpty(t *memoryTargetBinding) string {
	if t == nil {
		return ""
	}
	return t.MemoryID
}

func sanitizeKeyFragment(s string, maxLen int) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
		if b.Len() >= maxLen {
			break
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "sess"
	}
	return out
}

func buildMemoryToolReminder(settings *resolvedHookSettings, bound *memoryTargetBinding) string {
	// Concise English reminder naming only confirmed-available tools and pipelines.
	// Never mentions MCP unless verified to target the exact same bound memory.
	// Never mentions Wiki as available (unsupported in PR4). Never injects history.
	parts := []string{
		"RAGFlow Memory is available for this workspace via ragflow-cli:",
		"`ragflow-cli memory search --scope raw [query]` (search or browse raw session history),",
		"`ragflow-cli memory get <id>` (read full raw record),",
		"`ragflow-cli memory add --content \"...\"` (save durable notes).",
	}
	if bound != nil && bound.MemoryID != "" && settings.MCPMemoryID != "" && settings.MCPMemoryID == bound.MemoryID {
		parts = append(parts, "The configured Memory MCP endpoint targets the same memory and exposes `memory_search`, `memory_get`, and `memory_add`.")
	}
	return strings.Join(parts, " ")
}

func removeFromOrder(order *[]string, target string) {
	if order == nil {
		return
	}
	out := (*order)[:0]
	for _, id := range *order {
		if id != target {
			out = append(out, id)
		}
	}
	*order = out
}

func decodeHookEventJSON(data []byte) (memoryHookEvent, error) {
	var ev memoryHookEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return ev, err
	}
	_ = json.Unmarshal(data, &ev.RawPayload)
	// Enforce UTF-8 safety on key string fields without reading transcript_path.
	if !utf8.ValidString(ev.Prompt) {
		ev.Prompt = strings.ToValidUTF8(ev.Prompt, "")
	}
	if !utf8.ValidString(ev.LastAssistantMessage) {
		ev.LastAssistantMessage = strings.ToValidUTF8(ev.LastAssistantMessage, "")
	}
	return ev, nil
}
