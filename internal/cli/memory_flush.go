package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"ragflow/internal/permission"
	"ragflow/internal/service"
)

type memoryFlushSummary struct {
	SealedCount      int      `json:"sealed_count"`
	UploadedCount    int      `json:"uploaded_count"`
	Deduplicated     int      `json:"deduplicated_count"`
	RetryCount       int      `json:"retry_count"`
	PausedCount      int      `json:"paused_count"`
	QuarantinedCount int      `json:"quarantined_count"`
	ForgottenCleared int      `json:"forgotten_cleared_count"`
	SkippedCount     int      `json:"skipped_count"`
	Errors           []string `json:"errors,omitempty"`
}

func memoryFlushBackoff(attempts int) time.Duration {
	if attempts <= 1 {
		return 15 * time.Second
	}
	d := 15 * time.Second
	for i := 1; i < attempts; i++ {
		d *= 2
		if d >= 5*time.Minute {
			return 5 * time.Minute
		}
	}
	return d
}

// runMemoryFlushOnce executes one full flush pass:
//  1. Acquires the separate flush lock (never blocking memory hook capture).
//  2. Seals idle-expired sessions and expires >24h incomplete turns.
//  3. Uploads all due pending/retry batches with frozen target/key/payload.
func runMemoryFlushOnce(settings *resolvedHookSettings, env MemoryCLIEnv, onlyBatchID string, allowPausedRetry bool) (*memoryFlushSummary, error) {
	store, err := openMemoryQueueStore(env)
	if err != nil {
		return nil, err
	}
	flushLockPath := filepath.Join(store.rootDir, "flush.lock")
	unlockFlush, err := lockMemoryQueueFile(flushLockPath)
	if err != nil {
		return nil, err
	}
	defer unlockFlush()

	now := memoryCLINow(env)
	summary := &memoryFlushSummary{}

	// Step 1: Under short state lock, seal idle-expired batches and pick eligible candidates.
	var candidates []*sealedMemoryBatch
	err = store.withLock(func(state *memoryQueueState) error {
		if onlyBatchID == "" && settings.CaptureEnabled {
			sealed, err := store.sealIdleBatchesLocked(state, settings, now)
			if err != nil {
				return err
			}
			summary.SealedCount = len(sealed)
		} else {
			expireIncompleteTurnsLocked(state, now)
		}

		if onlyBatchID != "" {
			b, err := store.loadBatchLocked(onlyBatchID)
			if err != nil {
				return err
			}
			candidates = []*sealedMemoryBatch{b}
			return nil
		}

		all, err := store.listBatchesLocked()
		if err != nil {
			return err
		}
		for _, b := range all {
			switch b.State {
			case batchStatePending:
				candidates = append(candidates, b)
			case batchStateRetry:
				if b.NextRetryAt == "" {
					candidates = append(candidates, b)
				} else if due, err := time.Parse(time.RFC3339Nano, b.NextRetryAt); err != nil || !now.Before(due) {
					candidates = append(candidates, b)
				} else {
					summary.SkippedCount++
				}
			default:
				summary.SkippedCount++
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return summary, nil
	}

	// Per-run caches for /users/me and /memories/:id/config (no stale cross-run cache).
	type identityResult struct {
		userID string
		errEnv *memoryCLIErrorEnvelope
	}
	identityCache := map[string]identityResult{}
	resolveIdentity := func(baseURL string) (string, *memoryCLIErrorEnvelope) {
		if r, ok := identityCache[baseURL]; ok {
			return r.userID, r.errEnv
		}
		if settings.APIKey == "" {
			e := &memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "ACCESS_DENIED", Message: "API key is missing in background environment.", Retryable: false}}
			identityCache[baseURL] = identityResult{errEnv: e}
			return "", e
		}
		data, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, baseURL+"/api/v1/users/me", settings.APIKey, nil)
		if errEnv != nil {
			identityCache[baseURL] = identityResult{errEnv: errEnv}
			return "", errEnv
		}
		var user struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(data, &user) != nil || strings.TrimSpace(user.ID) == "" {
			e := &memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: "Failed to resolve authenticated user.", Retryable: true}}
			identityCache[baseURL] = identityResult{errEnv: e}
			return "", e
		}
		identityCache[baseURL] = identityResult{userID: strings.TrimSpace(user.ID)}
		return strings.TrimSpace(user.ID), nil
	}

	type targetPermResult struct {
		writable bool
		errEnv   *memoryCLIErrorEnvelope
	}
	permCache := map[string]targetPermResult{}
	checkTargetWritable := func(baseURL, memoryID string) (bool, *memoryCLIErrorEnvelope) {
		cacheKey := baseURL + "::" + memoryID
		if r, ok := permCache[cacheKey]; ok {
			return r.writable, r.errEnv
		}
		endpoint := fmt.Sprintf("%s/api/v1/memories/%s/config", baseURL, url.PathEscape(memoryID))
		data, errEnv := doMemoryCLIRequest(env.HTTPClient, http.MethodGet, endpoint, settings.APIKey, nil)
		if errEnv != nil {
			permCache[cacheKey] = targetPermResult{writable: false, errEnv: errEnv}
			return false, errEnv
		}
		var cfgResp struct {
			ID                 string `json:"id"`
			OperatorPermission *int32 `json:"operator_permission"`
		}
		if json.Unmarshal(data, &cfgResp) != nil {
			e := &memoryCLIErrorEnvelope{Error: memoryCLIErrorBody{Code: "UNAVAILABLE", Message: "Malformed memory config response.", Retryable: true}}
			permCache[cacheKey] = targetPermResult{writable: false, errEnv: e}
			return false, e
		}
		writable := true
		if cfgResp.OperatorPermission != nil {
			writable = operatorPermissionAllowsWrite(*cfgResp.OperatorPermission)
		}
		permCache[cacheKey] = targetPermResult{writable: writable}
		return writable, nil
	}

	// Step 2: Process each batch sequentially (never holding state.lock across HTTP!).
	for _, b := range candidates {
		// Re-check batch state & tombstones right before sending.
		var latest *sealedMemoryBatch
		var forgottenTombstone bool
		if err := store.withLock(func(state *memoryQueueState) error {
			if _, ok := state.ForgottenKeys[b.IdempotencyKey]; ok {
				forgottenTombstone = true
				_ = store.deleteBatchLocked(b.BatchID)
				return nil
			}
			loaded, loadErr := store.loadBatchLocked(b.BatchID)
			if loadErr != nil {
				return nil
			}
			latest = loaded
			return nil
		}); err != nil {
			summary.Errors = append(summary.Errors, redactDiagnostic(err.Error()))
			continue
		}
		if forgottenTombstone {
			summary.ForgottenCleared++
			continue
		}
		if latest == nil {
			continue
		}
		b = latest

		// Enforce freeze / quarantine / pause guards (cannot bypass freeze or revocation!).
		if b.State == batchStateFrozen {
			summary.PausedCount++
			if onlyBatchID != "" {
				return summary, fmt.Errorf("batch %s is frozen (%s); re-enable auto-capture before retrying", b.BatchID, b.Reason)
			}
			continue
		}
		if b.State == batchStateQuarantined {
			summary.QuarantinedCount++
			if onlyBatchID != "" {
				return summary, fmt.Errorf("batch %s is quarantined (%s); payload or key cannot be retried automatically", b.BatchID, b.Reason)
			}
			continue
		}
		if b.State == batchStatePaused && !allowPausedRetry {
			summary.PausedCount++
			continue
		}
		if onlyBatchID != "" && !settings.CaptureEnabled {
			return summary, fmt.Errorf("cannot retry batch %s while auto-capture is disabled", b.BatchID)
		}

		// Service binding check: never drift to a different configured BaseURL.
		if b.BaseURL == "" {
			b.BaseURL = settings.BaseURL
		}
		if b.BaseURL != settings.BaseURL {
			msg := "batch is bound to a different RAGFlow service URL"
			_ = markBatchState(store, b, batchStatePaused, "service_mismatch", msg, "", now)
			summary.PausedCount++
			if onlyBatchID != "" {
				return summary, fmt.Errorf("batch %s: %s", b.BatchID, msg)
			}
			continue
		}

		// Verify authenticated identity against frozen batch principal.
		userID, idErr := resolveIdentity(b.BaseURL)
		if idErr != nil {
			if idErr.Error.Code == "ACCESS_DENIED" || idErr.Error.Code == "UNAUTHENTICATED" {
				reason := "auth_expired"
				if settings.APIKey == "" {
					reason = "auth_missing"
				}
				_ = markBatchState(store, b, batchStatePaused, reason, idErr.Error.Message, "", now)
				summary.PausedCount++
				if onlyBatchID != "" {
					return summary, fmt.Errorf("batch %s paused (%s): %s", b.BatchID, reason, redactDiagnostic(idErr.Error.Message))
				}
				continue
			}
			b.Attempts++
			next := now.Add(memoryFlushBackoff(b.Attempts)).Format(time.RFC3339)
			_ = markBatchState(store, b, batchStateRetry, "network_unavailable", idErr.Error.Message, next, now)
			summary.RetryCount++
			continue
		}
		if b.PrincipalID != "" && b.PrincipalID != userID {
			msg := "authenticated user does not match batch principal"
			_ = markBatchState(store, b, batchStatePaused, "identity_mismatch", msg, "", now)
			summary.PausedCount++
			if onlyBatchID != "" {
				return summary, fmt.Errorf("batch %s paused (identity_mismatch): %s", b.BatchID, msg)
			}
			continue
		}

		// Verify write permission on the frozen target memory before sending.
		writable, permErr := checkTargetWritable(b.BaseURL, b.MemoryID)
		if permErr != nil {
			switch permErr.Error.Code {
			case "ACCESS_DENIED", "UNAUTHENTICATED":
				_ = markBatchPausedAndRevokeTarget(store, b, "access_revoked", permErr.Error.Message, now)
				summary.PausedCount++
				if onlyBatchID != "" {
					return summary, fmt.Errorf("batch %s paused (access_revoked): %s", b.BatchID, redactDiagnostic(permErr.Error.Message))
				}
				continue
			case "NOT_FOUND":
				// Ordinary NOT_FOUND is ambiguous: preserve local batch and pause for verification!
				_ = markBatchPausedAndRevokeTarget(store, b, "not_found_verify", permErr.Error.Message, now)
				summary.PausedCount++
				if onlyBatchID != "" {
					return summary, fmt.Errorf("batch %s paused (not_found_verify): %s", b.BatchID, redactDiagnostic(permErr.Error.Message))
				}
				continue
			default:
				b.Attempts++
				next := now.Add(memoryFlushBackoff(b.Attempts)).Format(time.RFC3339)
				_ = markBatchState(store, b, batchStateRetry, "network_unavailable", permErr.Error.Message, next, now)
				summary.RetryCount++
				continue
			}
		}
		if !writable {
			msg := "write permission is revoked or read-only on target memory"
			_ = markBatchPausedAndRevokeTarget(store, b, "access_revoked", msg, now)
			summary.PausedCount++
			if onlyBatchID != "" {
				return summary, fmt.Errorf("batch %s paused (access_revoked): %s", b.BatchID, msg)
			}
			continue
		}

		// Clear stale revocation marker if permission was confirmed writable again.
		_ = store.withLock(func(state *memoryQueueState) error {
			delete(state.RevokedTargets, b.MemoryID)
			return nil
		})

		// If batch was sealed offline without PrincipalID/user_id, bind it ONCE before first send.
		if b.PrincipalID == "" {
			if err := bindBatchPrincipalOnce(store, b, userID); err != nil {
				summary.Errors = append(summary.Errors, redactDiagnostic(err.Error()))
				continue
			}
		}

		// Send the exact frozen request payload (never mutating idempotency_key!).
		respData, sendErr := doMemoryCLIRequest(env.HTTPClient, http.MethodPost, b.BaseURL+"/api/v1/messages", settings.APIKey, b.Request)
		if sendErr != nil {
			switch sendErr.Error.Code {
			case "PAYLOAD_TOO_LARGE":
				_ = markBatchState(store, b, batchStateQuarantined, "payload_too_large", sendErr.Error.Message, "", now)
				summary.QuarantinedCount++
			case "INVALID_ARGUMENT":
				_ = markBatchState(store, b, batchStateQuarantined, "invalid_argument", sendErr.Error.Message, "", now)
				summary.QuarantinedCount++
			case "IDEMPOTENCY_CONFLICT":
				_ = markBatchState(store, b, batchStateQuarantined, "idempotency_conflict", sendErr.Error.Message, "", now)
				summary.QuarantinedCount++
			case "FORGOTTEN", "SOURCE_FORGOTTEN":
				_ = markBatchConfirmedForgotten(store, b, settings.QueueMaxBytes, now)
				summary.ForgottenCleared++
			case "NOT_FOUND":
				// Check if we can reliably confirm forgotten via raw_id management query;
				// otherwise NEVER delete local data — pause for verification!
				if b.RawID != "" && confirmRawIDForgotten(env.HTTPClient, b.BaseURL, settings.APIKey, b.MemoryID, b.RawID) {
					_ = markBatchConfirmedForgotten(store, b, settings.QueueMaxBytes, now)
					summary.ForgottenCleared++
				} else {
					_ = markBatchState(store, b, batchStatePaused, "not_found_verify", sendErr.Error.Message, "", now)
					summary.PausedCount++
				}
			case "ACCESS_DENIED", "UNAUTHENTICATED":
				_ = markBatchPausedAndRevokeTarget(store, b, "access_revoked", sendErr.Error.Message, now)
				summary.PausedCount++
			default:
				// Transient UNAVAILABLE / OUTCOME_UNKNOWN -> keep exact payload & key and retry with backoff!
				b.Attempts++
				next := now.Add(memoryFlushBackoff(b.Attempts)).Format(time.RFC3339)
				reason := "network_unavailable"
				if sendErr.Error.Code == "OUTCOME_UNKNOWN" {
					reason = "outcome_unknown"
				}
				_ = markBatchState(store, b, batchStateRetry, reason, sendErr.Error.Message, next, now)
				summary.RetryCount++
			}
			continue
		}

		// Validate strict save receipt before clearing pending local payload!
		var receipt struct {
			ID           string `json:"id"`
			Type         string `json:"type"`
			Origin       string `json:"origin"`
			Status       string `json:"status"`
			Deduplicated *bool  `json:"deduplicated"`
		}
		if json.Unmarshal(respData, &receipt) != nil || receipt.ID == "" || receipt.Type != "raw" || receipt.Status != "saved" || receipt.Deduplicated == nil {
			b.Attempts++
			next := now.Add(memoryFlushBackoff(b.Attempts)).Format(time.RFC3339)
			_ = markBatchState(store, b, batchStateRetry, "outcome_unknown", "invalid save receipt; retaining batch for original-key verification", next, now)
			summary.RetryCount++
			continue
		}

		// Confirmed saved! Purge local pending text and update metrics/capacity state.
		confirmTime := memoryCLINow(env)
		if err := store.withLock(func(state *memoryQueueState) error {
			if err := store.deleteBatchLocked(b.BatchID); err != nil {
				return err
			}
			state.LastUploadAt = confirmTime.Format(time.RFC3339)
			state.LastError = ""
			if sealedAt, err := time.Parse(time.RFC3339Nano, b.SealedAt); err == nil {
				latencyMs := float64(confirmTime.Sub(sealedAt).Microseconds()) / 1000.0
				if latencyMs >= 0 {
					state.Metrics.UploadConfirmSamples++
					state.Metrics.UploadConfirmTotalMs += latencyMs
					if latencyMs > state.Metrics.UploadConfirmMaxMs {
						state.Metrics.UploadConfirmMaxMs = latencyMs
					}
				}
			}
			if state.CapacityPaused && store.totalUsageBytesLocked() < settings.QueueMaxBytes {
				state.CapacityPaused = false
			}
			return nil
		}); err != nil {
			summary.Errors = append(summary.Errors, redactDiagnostic(err.Error()))
			continue
		}
		summary.UploadedCount++
		if *receipt.Deduplicated {
			summary.Deduplicated++
		}
	}

	return summary, nil
}

func operatorPermissionAllowsWrite(mask int32) bool {
	if mask == 0 {
		return false
	}
	return mask&(permission.ResourcePermissionWrite|permission.ResourcePermissionManage|permission.ResourcePermissionOwner) != 0
}

func bindBatchPrincipalOnce(store *memoryQueueStore, b *sealedMemoryBatch, userID string) error {
	var reqObj service.MemoryRawWriteRequest
	if err := json.Unmarshal(b.Request, &reqObj); err != nil {
		return err
	}
	reqObj.UserID = userID
	encoded, err := json.Marshal(reqObj)
	if err != nil {
		return err
	}
	return store.withLock(func(state *memoryQueueState) error {
		b.PrincipalID = userID
		b.Request = encoded
		b.PayloadBytes = len(encoded)
		return store.saveBatchLocked(b)
	})
}

func markBatchState(store *memoryQueueStore, b *sealedMemoryBatch, newState, reason, errMsg, nextRetryAt string, now time.Time) error {
	return store.withLock(func(state *memoryQueueState) error {
		b.State = newState
		b.Reason = reason
		b.LastAttemptAt = now.Format(time.RFC3339)
		b.NextRetryAt = nextRetryAt
		b.LastError = redactDiagnostic(errMsg)
		state.LastError = b.LastError
		return store.saveBatchLocked(b)
	})
}

func markBatchPausedAndRevokeTarget(store *memoryQueueStore, b *sealedMemoryBatch, reason, errMsg string, now time.Time) error {
	return store.withLock(func(state *memoryQueueState) error {
		b.State = batchStatePaused
		b.Reason = reason
		b.LastAttemptAt = now.Format(time.RFC3339)
		b.NextRetryAt = ""
		b.LastError = redactDiagnostic(errMsg)
		state.LastError = b.LastError
		if reason == "access_revoked" {
			state.RevokedTargets[b.MemoryID] = reason
		}
		return store.saveBatchLocked(b)
	})
}

func markBatchConfirmedForgotten(store *memoryQueueStore, b *sealedMemoryBatch, maxBytes int64, now time.Time) error {
	return store.withLock(func(state *memoryQueueState) error {
		state.ForgottenKeys[b.IdempotencyKey] = now.Format(time.RFC3339)
		if err := store.deleteBatchLocked(b.BatchID); err != nil {
			return err
		}
		if state.CapacityPaused && store.totalUsageBytesLocked() < maxBytes {
			state.CapacityPaused = false
		}
		return nil
	})
}

func confirmRawIDForgotten(client *http.Client, baseURL, apiKey, memoryID, rawID string) bool {
	if rawID == "" {
		return false
	}
	endpoint := fmt.Sprintf("%s/api/v1/memories/%s?page=1&page_size=100", baseURL, url.PathEscape(memoryID))
	data, errEnv := doMemoryCLIRequest(client, http.MethodGet, endpoint, apiKey, nil)
	if errEnv != nil {
		return false
	}
	var resp struct {
		Messages    []map[string]any `json:"messages"`
		MessageList []map[string]any `json:"message_list"`
	}
	if json.Unmarshal(data, &resp) != nil {
		return false
	}
	rows := resp.Messages
	if len(rows) == 0 {
		rows = resp.MessageList
	}
	for _, row := range rows {
		idStr := fmt.Sprintf("%v", row["message_id"])
		if idStr == rawID {
			if fa, ok := row["forget_at"]; ok && fa != nil && strings.TrimSpace(fmt.Sprintf("%v", fa)) != "" {
				return true
			}
		}
	}
	return false
}
