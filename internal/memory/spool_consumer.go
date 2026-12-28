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

package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SpoolConsumerOptions binds the single Desktop spool consumer. Tests inject
// the clock, HTTP client, state directory and trusted local identity.
type SpoolConsumerOptions struct {
	StateDir     string
	ConfigPath   string
	Endpoint     string
	InstanceID   string
	OwnerUserID  string
	HTTPClient   *http.Client
	Now          func() time.Time
	ScanInterval time.Duration
	Logf         func(format string, args ...any)
}

type SpoolConsumer struct {
	opts SpoolConsumerOptions
	mu   sync.Mutex
}

func NewSpoolConsumer(opts SpoolConsumerOptions) *SpoolConsumer {
	if opts.ScanInterval <= 0 {
		opts.ScanInterval = 5 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.ConfigPath == "" {
		opts.ConfigPath = DefaultConfigPath()
	}
	opts.Endpoint = strings.TrimRight(strings.TrimSpace(opts.Endpoint), "/")
	return &SpoolConsumer{opts: opts}
}

// Run scans immediately and then every ScanInterval until ctx is cancelled.
// Only the Desktop process calls this; the regular server never scans a user
// spool directory.
func (c *SpoolConsumer) Run(ctx context.Context) {
	c.scanAndLog(ctx)
	ticker := time.NewTicker(c.opts.ScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.scanAndLog(ctx)
		}
	}
}

func (c *SpoolConsumer) scanAndLog(ctx context.Context) {
	res, err := c.ScanOnce(ctx)
	if c.opts.Logf == nil {
		return
	}
	if err != nil {
		c.opts.Logf("memory spool scan failed: %s", RedactDiagnostic(truncateRunes(err.Error(), 200)))
		return
	}
	if res.CreatedBatches > 0 || res.Confirmed > 0 || res.Retry > 0 || res.Rejected > 0 || res.SkippedTurns > 0 ||
		res.InvalidTurns > 0 || res.ExpiredTurns > 0 || res.ExpiredBatches > 0 {
		c.opts.Logf("memory spool scan: created=%d confirmed=%d retry=%d rejected=%d skipped=%d invalid=%d expired_turns=%d expired_batches=%d",
			res.CreatedBatches, res.Confirmed, res.Retry, res.Rejected, res.SkippedTurns, res.InvalidTurns, res.ExpiredTurns, res.ExpiredBatches)
	}
}

type SpoolScanResult struct {
	CreatedBatches    int `json:"created_batches"`
	Confirmed         int `json:"confirmed"`
	Deduplicated      int `json:"deduplicated"`
	Retry             int `json:"retry"`
	Rejected          int `json:"rejected"`
	SkippedTurns      int `json:"skipped_turns"`
	InvalidTurns      int `json:"invalid_turns"`
	ExpiredTurns      int `json:"expired_turns"`
	ExpiredBatches    int `json:"expired_batches"`
	ConfirmedCleanups int `json:"confirmed_cleanups"`
	SnapshotPruned    int `json:"snapshot_pruned"`
}

func (c *SpoolConsumer) now() time.Time {
	return c.opts.Now()
}

// ScanOnce executes one deterministic scan: cleanup, retry frozen manifests,
// then freeze newly eligible turns and try each new batch at most once.
func (c *SpoolConsumer) ScanOnce(ctx context.Context) (SpoolScanResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var res SpoolScanResult
	if strings.TrimSpace(c.opts.StateDir) == "" {
		return res, errors.New("memory spool state directory is required")
	}
	if strings.TrimSpace(c.opts.ConfigPath) == "" {
		return res, errors.New("memory config path is required")
	}
	cfg, err := LoadFileConfig(c.opts.ConfigPath, true)
	if err != nil {
		return res, err
	}
	store := OpenSpoolStore(c.opts.StateDir)
	if err := store.ensureDirs(); err != nil {
		return res, err
	}
	now := c.now()
	if pruned, pruneErr := store.PruneSnapshots(now); pruneErr == nil {
		res.SnapshotPruned = pruned
	}
	store.PruneSessionEnded(now)

	manifests, err := loadSpoolManifests(store)
	if err != nil {
		return res, err
	}
	sort.Slice(manifests, func(i, j int) bool {
		if manifests[i].CreatedAt.Equal(manifests[j].CreatedAt) {
			return manifests[i].BatchID < manifests[j].BatchID
		}
		return manifests[i].CreatedAt.Before(manifests[j].CreatedAt)
	})

	// Confirmed manifests only need idempotent cleanup. Pending manifests stay
	// referenced even while failing so their members are never regrouped.
	var pending []*SpoolManifest
	referenced := map[string]bool{}
	for _, manifest := range manifests {
		switch manifest.State {
		case SpoolStateConfirmed:
			if cleanupSpoolManifest(store, manifest) {
				res.ConfirmedCleanups++
				continue
			}
			// A partial cleanup must finish before any remaining member can
			// be considered by a later planner.
			for _, member := range manifest.Members {
				referenced[member.File] = true
			}
			continue
		case SpoolStatePending, SpoolStateRejected:
			for _, member := range manifest.Members {
				referenced[member.File] = true
			}
		default:
			// Unknown state is a corrupt manifest: keep it referenced only via
			// its members if readable, but never deliver it.
			manifest.State = SpoolStateRejected
			manifest.LastReason = "unknown_manifest_state"
			manifest.UpdatedAt = now
			if err := store.SaveManifest(manifest); err != nil {
				return res, err
			}
			for _, member := range manifest.Members {
				referenced[member.File] = true
			}
		}
	}
	for _, manifest := range manifests {
		if manifest.State != SpoolStatePending && manifest.State != SpoolStateRejected {
			continue
		}
		if spoolManifestExpired(manifest, now) {
			for _, member := range manifest.Members {
				_ = store.RemoveTurnFile(member.File)
			}
			_ = store.RemoveManifest(manifest.BatchID)
			res.ExpiredBatches++
			deleteReferenced(referenced, manifest)
			continue
		}
		if manifest.State == SpoolStatePending {
			pending = append(pending, manifest)
		}
	}

	turnNames, err := store.ListTurnFiles()
	if err != nil {
		return res, err
	}
	groups := map[string][]spoolTurnItem{}
	groupOrder := []string{}
	for _, name := range turnNames {
		if referenced[name] {
			continue
		}
		turn, readErr := store.ReadTurnFile(name)
		if readErr != nil {
			_ = store.RemoveTurnFile(name)
			res.InvalidTurns++
			continue
		}
		if turn.CompletedAt.Add(SpoolPendingMaxAge).Before(now) {
			_ = store.RemoveTurnFile(name)
			res.ExpiredTurns++
			continue
		}
		key := turn.Target.GroupKey() + "\x00" + turn.Source.SessionID + "\x00" + turn.Source.AgentID + "\x00" + turn.Source.UserID
		if _, exists := groups[key]; !exists {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(groups[key], spoolTurnItem{file: name, turn: turn})
	}
	sort.Strings(groupOrder)
	for _, key := range groupOrder {
		sort.SliceStable(groups[key], func(i, j int) bool {
			a, b := groups[key][i], groups[key][j]
			if !a.turn.CompletedAt.Equal(b.turn.CompletedAt) {
				return a.turn.CompletedAt.Before(b.turn.CompletedAt)
			}
			if a.turn.ConversationAt != b.turn.ConversationAt {
				return a.turn.ConversationAt < b.turn.ConversationAt
			}
			return a.turn.TurnID < b.turn.TurnID
		})
	}

	// Existing frozen batches are attempted first, in creation order. A
	// retryable failure is left pending and does not stop later batches.
	for _, manifest := range pending {
		attemptSpoolManifest(ctx, store, cfg, manifest, &res, c)
	}

	// Freeze newly eligible turns. Each group is planned independently and
	// never mixed with another target or session.
	for _, key := range groupOrder {
		created := planGroup(store, cfg, groups[key], now, &res)
		for _, manifest := range created {
			res.CreatedBatches++
			attemptSpoolManifest(ctx, store, cfg, manifest, &res, c)
		}
	}
	return res, nil
}

type spoolTurnItem struct {
	file string
	turn SpoolTurn
}

type plannedSpoolTurn struct {
	item   spoolTurnItem
	member SpoolManifestMember
}

func loadSpoolManifests(store *SpoolStore) ([]*SpoolManifest, error) {
	names, err := store.ListManifestFiles()
	if err != nil {
		return nil, err
	}
	out := make([]*SpoolManifest, 0, len(names))
	for _, name := range names {
		manifest, readErr := store.ReadManifest(name)
		if readErr != nil {
			// A structurally unreadable manifest cannot identify its members;
			// drop only the corrupt manifest record so the files can be
			// validated individually on the next step.
			_ = os.Remove(filepath.Join(store.manifestsDir(), name))
			continue
		}
		out = append(out, manifest)
	}
	return out, nil
}

func deleteReferenced(referenced map[string]bool, manifest *SpoolManifest) {
	for _, member := range manifest.Members {
		delete(referenced, member.File)
	}
}

func spoolManifestExpired(manifest *SpoolManifest, now time.Time) bool {
	if manifest.CreatedAt.IsZero() {
		return true
	}
	return manifest.CreatedAt.Add(SpoolPendingMaxAge).Before(now)
}

func planGroup(store *SpoolStore, cfg *FileConfig, items []spoolTurnItem, now time.Time, res *SpoolScanResult) []*SpoolManifest {
	if len(items) == 0 {
		return nil
	}
	flushTurns := min(cfg.FlushTurns, SpoolMaxBatchTurns)
	idle := time.Duration(cfg.FlushIdleMinutes) * time.Minute
	maxBytes := cfg.MaxRequestBytes
	host := items[0].turn.Target.Host
	sessionID := items[0].turn.Source.SessionID
	ended := cfg.SessionEndFlushEnabled() && store.SessionEnded(host, sessionID)
	idleDue := !items[len(items)-1].turn.CompletedAt.Add(idle).After(now)

	var (
		created []*SpoolManifest
		current []plannedSpoolTurn
		chars   int
	)
	flushCurrent := func() {
		if len(current) == 0 {
			return
		}
		manifest := buildSpoolManifest(items[0].turn.Target, items[0].turn.Source, current, now)
		if err := store.SaveManifest(manifest); err == nil {
			created = append(created, manifest)
		}
		current = nil
		chars = 0
	}

	for _, item := range items {
		if len(current) > 0 {
			trial := append(append([]plannedSpoolTurn(nil), current...), plannedSpoolTurn{item: item})
			key := spoolBatchIdempotencyKey(current[0].item.turn.Target, current[0].item.turn.Source, plannedFiles(trial))
			if !validSpoolRequest(trial, key, maxBytes) {
				flushCurrent()
			}
		}
		if len(current) == 0 {
			fitted, member, ok := fitSpoolTurn(item, items[0].turn.Target, items[0].turn.Source, maxBytes)
			if !ok {
				_ = store.RemoveTurnFile(item.file)
				res.SkippedTurns++
				continue
			}
			item.turn = fitted
			current = append(current, plannedSpoolTurn{item: item, member: member})
			chars = EstimateTurnRunes(fitted.Turn)
		} else {
			chars += EstimateTurnRunes(item.turn.Turn)
			current = append(current, plannedSpoolTurn{
				item: item,
				member: SpoolManifestMember{
					File: item.file, TurnID: item.turn.TurnID,
				},
			})
		}
		if len(current) >= flushTurns || chars >= cfg.FlushChars {
			flushCurrent()
		}
	}
	if (ended || idleDue) && len(current) > 0 {
		flushCurrent()
	}
	return created
}

func plannedFiles(members []plannedSpoolTurn) []string {
	files := make([]string, 0, len(members))
	for _, member := range members {
		files = append(files, member.item.file)
	}
	return files
}

func spoolBatchIdempotencyKey(target SpoolTarget, source SpoolSource, files []string) string {
	parts := []string{"batch", target.GroupKey(), source.SessionID, source.AgentID, source.UserID}
	parts = append(parts, files...)
	return "batch:" + SpoolKeyHash(parts...)
}

func buildSpoolManifest(target SpoolTarget, source SpoolSource, members []plannedSpoolTurn, now time.Time) *SpoolManifest {
	files := plannedFiles(members)
	key := spoolBatchIdempotencyKey(target, source, files)
	batchID := "b-" + SpoolKeyHash("batch-id", target.GroupKey(), source.SessionID, source.AgentID, source.UserID, strings.Join(files, "\x00"))
	manifest := &SpoolManifest{
		Version:        SpoolVersion,
		BatchID:        batchID,
		IdempotencyKey: key,
		Target:         target,
		Source:         source,
		State:          SpoolStatePending,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	for _, member := range members {
		manifest.Members = append(manifest.Members, member.member)
	}
	return manifest
}

func fitSpoolTurn(item spoolTurnItem, target SpoolTarget, source SpoolSource, maxBytes int) (SpoolTurn, SpoolManifestMember, bool) {
	member := SpoolManifestMember{File: item.file, TurnID: item.turn.TurnID}
	trial := []plannedSpoolTurn{{item: item, member: member}}
	key := spoolBatchIdempotencyKey(target, source, []string{item.file})
	if validSpoolRequest(trial, key, maxBytes) {
		return item.turn, member, true
	}
	// First drop only progress.
	withoutProgress := item.turn
	withoutProgress.Turn.Progress = nil
	member.TrimProgress = true
	trial[0].item.turn = withoutProgress
	trial[0].member = member
	if validSpoolRequest(trial, key, maxBytes) {
		return withoutProgress, member, true
	}
	// Then trim only execution evidence while preserving the complete Q&A.
	execLen := len(item.turn.Turn.Execution)
	for keep := execLen - 1; keep >= 0; keep-- {
		trimmed := withoutProgress
		trimmed.Turn.Execution = nil
		if keep > 0 {
			trimmed.Turn.Execution = append([]ExecutionItem(nil), item.turn.Turn.Execution[execLen-keep:]...)
		}
		trimmed.Turn.ExecutionOmitted += execLen - keep
		keepCopy := keep
		member.KeepExecution = &keepCopy
		trial[0].item.turn = trimmed
		trial[0].member = member
		if validSpoolRequest(trial, key, maxBytes) {
			return trimmed, member, true
		}
	}
	return SpoolTurn{}, SpoolManifestMember{}, false
}

func validSpoolRequest(trial []plannedSpoolTurn, key string, maxBytes int) bool {
	req, ok := buildSpoolCaptureRequest(trial, key)
	if !ok {
		return false
	}
	encoded, err := json.Marshal(req)
	return err == nil && len(encoded) <= maxBytes
}

func buildSpoolCaptureRequest(trial []plannedSpoolTurn, key string) (*CaptureRequest, bool) {
	if len(trial) == 0 {
		return nil, false
	}
	first := trial[0].item.turn
	req := &CaptureRequest{
		IdempotencyKey: key,
		Host:           first.Target.Host,
		UserID:         first.Target.UserID,
		AgentID:        first.Target.AgentID,
		SessionID:      first.Source.SessionID,
	}
	if req.AgentID == "" {
		req.AgentID = first.Source.AgentID
	}
	if req.UserID == "" {
		req.UserID = first.Source.UserID
	}
	for _, planned := range trial {
		turn := planned.item.turn.Turn
		if planned.member.TrimProgress {
			turn.Progress = nil
		}
		if planned.member.KeepExecution != nil {
			keep := *planned.member.KeepExecution
			if keep < 0 {
				keep = 0
			}
			if keep == 0 {
				if len(turn.Execution) > 0 {
					turn.ExecutionOmitted += len(turn.Execution)
				}
				turn.Execution = nil
			} else if keep < len(turn.Execution) {
				removed := len(turn.Execution) - keep
				turn.Execution = append([]ExecutionItem(nil), turn.Execution[removed:]...)
				turn.ExecutionOmitted += removed
			}
		}
		req.Messages = append(req.Messages, turn)
	}
	return req, ValidateCaptureRequest(req) == nil
}

type spoolDeliveryOutcome struct {
	confirmed    bool
	deduplicated bool
	rejected     bool
	reason       string
}

func attemptSpoolManifest(ctx context.Context, store *SpoolStore, cfg *FileConfig, manifest *SpoolManifest, res *SpoolScanResult, consumer *SpoolConsumer) {
	if manifest == nil || manifest.State != SpoolStatePending {
		return
	}
	if reason := consumer.validateSpoolTarget(cfg, manifest); reason != "" {
		markSpoolRejected(store, manifest, reason, consumer.now())
		res.Rejected++
		return
	}
	trial, loadReason := loadManifestRequest(store, manifest)
	if loadReason != "" {
		markSpoolRejected(store, manifest, loadReason, consumer.now())
		res.Rejected++
		return
	}
	if strings.TrimSpace(consumer.opts.Endpoint) == "" {
		res.Retry++
		return
	}
	req, ok := buildSpoolCaptureRequest(trial, manifest.IdempotencyKey)
	if !ok {
		markSpoolRejected(store, manifest, "invalid_request", consumer.now())
		res.Rejected++
		return
	}
	encoded, err := json.Marshal(req)
	if err != nil {
		markSpoolRejected(store, manifest, "encode_failed", consumer.now())
		res.Rejected++
		return
	}
	// Local batching limits apply when freezing a batch. Retries must keep
	// the original body and still respect the server's hard limit.
	if len(encoded) > MaxCaptureRequest {
		markSpoolRejected(store, manifest, "payload_too_large", consumer.now())
		res.Rejected++
		return
	}
	endpoint := consumer.opts.Endpoint + "/api/v1/memories/" + url.PathEscape(manifest.Target.MemoryID) + "/raw"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		markSpoolRejected(store, manifest, "invalid_endpoint", consumer.now())
		res.Rejected++
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set(MemoryIDHeader, manifest.Target.MemoryID)
	client := consumer.opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		res.Retry++
		manifest.LastReason = "transport_error"
		manifest.UpdatedAt = consumer.now()
		_ = store.SaveManifest(manifest)
		return
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if readErr != nil {
		res.Retry++
		manifest.LastReason = "response_read_error"
		manifest.UpdatedAt = consumer.now()
		_ = store.SaveManifest(manifest)
		return
	}
	outcome := classifySpoolDelivery(resp.StatusCode, body)
	if outcome.confirmed {
		manifest.State = SpoolStateConfirmed
		manifest.RawID = outcome.reason
		manifest.LastReason = ""
		manifest.UpdatedAt = consumer.now()
		if err := store.SaveManifest(manifest); err != nil {
			res.Retry++
			return
		}
		res.Confirmed++
		if outcome.deduplicated {
			res.Deduplicated++
		}
		if cleanupSpoolManifest(store, manifest) {
			res.ConfirmedCleanups++
		}
		return
	}
	if outcome.rejected {
		markSpoolRejected(store, manifest, outcome.reason, consumer.now())
		res.Rejected++
		return
	}
	res.Retry++
	manifest.LastReason = outcome.reason
	if manifest.LastReason == "" {
		manifest.LastReason = "outcome_unknown"
	}
	manifest.UpdatedAt = consumer.now()
	_ = store.SaveManifest(manifest)
}

func (c *SpoolConsumer) validateSpoolTarget(cfg *FileConfig, manifest *SpoolManifest) string {
	target := manifest.Target
	if cfg == nil {
		return "config_unavailable"
	}
	host := target.Host
	if canonical, err := NormalizeHost(host); err != nil || canonical != host {
		return "invalid_target"
	}
	selected, ok := cfg.Target(host)
	if !ok {
		return "target_missing"
	}
	// The currently selected memory may differ (A -> B): the turn remains
	// bound to A. Only capture being disabled or identity changing blocks it.
	if !selected.CaptureEnabled() {
		return "capture_disabled"
	}
	if target.MemoryID == "" {
		return "target_missing"
	}
	if target.Identity != "" {
		if strings.TrimSpace(cfg.Identity) == "" || cfg.Identity != target.Identity {
			return "identity_changed"
		}
	}
	if c.opts.OwnerUserID != "" {
		if cfg.Identity != "" && cfg.Identity != c.opts.OwnerUserID {
			return "identity_mismatch"
		}
		if target.UserID != "" && target.UserID != c.opts.OwnerUserID {
			return "identity_mismatch"
		}
	}
	if target.InstanceID != "" && target.InstanceID != c.opts.InstanceID {
		return "instance_mismatch"
	}
	if target.ServerURL != "" {
		if c.opts.Endpoint == "" || strings.TrimRight(strings.TrimSpace(target.ServerURL), "/") != c.opts.Endpoint {
			return "remote_target"
		}
	}
	return ""
}

func loadManifestRequest(store *SpoolStore, manifest *SpoolManifest) ([]plannedSpoolTurn, string) {
	trial := make([]plannedSpoolTurn, 0, len(manifest.Members))
	for _, member := range manifest.Members {
		turn, err := store.ReadTurnFile(member.File)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, "member_missing"
			}
			return nil, "member_corrupt"
		}
		if turn.TurnID != member.TurnID || turn.Target.GroupKey() != manifest.Target.GroupKey() ||
			turn.Source != manifest.Source {
			return nil, "member_mismatch"
		}
		trial = append(trial, plannedSpoolTurn{item: spoolTurnItem{file: member.File, turn: turn}, member: member})
	}
	return trial, ""
}

func markSpoolRejected(store *SpoolStore, manifest *SpoolManifest, reason string, now time.Time) {
	manifest.State = SpoolStateRejected
	manifest.LastReason = RedactDiagnostic(truncateRunes(reason, 200))
	manifest.UpdatedAt = now
	_ = store.SaveManifest(manifest)
}

func cleanupSpoolManifest(store *SpoolStore, manifest *SpoolManifest) bool {
	for _, member := range manifest.Members {
		if err := store.RemoveTurnFile(member.File); err != nil {
			return false
		}
	}
	if err := store.RemoveManifest(manifest.BatchID); err != nil {
		return false
	}
	return true
}

func classifySpoolDelivery(status int, body []byte) spoolDeliveryOutcome {
	if status < 200 || status >= 300 {
		if status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500 {
			return spoolDeliveryOutcome{reason: fmt.Sprintf("http_%d", status)}
		}
		return spoolDeliveryOutcome{rejected: true, reason: fmt.Sprintf("http_%d", status)}
	}
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return spoolDeliveryOutcome{reason: "malformed_response"}
	}
	if envelope.Code == 0 {
		var receipt CaptureReceipt
		if err := json.Unmarshal(envelope.Data, &receipt); err != nil || strings.TrimSpace(receipt.ID) == "" || receipt.Status != "saved" {
			return spoolDeliveryOutcome{reason: "incomplete_receipt"}
		}
		return spoolDeliveryOutcome{confirmed: true, deduplicated: receipt.Deduplicated, reason: receipt.ID}
	}
	var detail struct {
		Error Error `json:"error"`
	}
	_ = json.Unmarshal(envelope.Data, &detail)
	switch envelope.Code {
	case 101, 400, 401, 403, 404, 409, 413:
		return spoolDeliveryOutcome{rejected: true, reason: spoolEnvelopeReason(envelope.Message, detail.Error, envelope.Code)}
	}
	// Unknown or outcome-unknown business failure: keep the frozen batch for
	// the next scan instead of guessing.
	return spoolDeliveryOutcome{reason: spoolEnvelopeReason(envelope.Message, detail.Error, envelope.Code)}
}

// spoolEnvelopeReason formats only a short non-content reason for local diagnostics.
func spoolEnvelopeReason(envelopeMessage string, detail Error, code int) string {
	if strings.TrimSpace(detail.Code) != "" {
		return detail.Code
	}
	if strings.TrimSpace(detail.Message) != "" {
		return RedactDiagnostic(truncateRunes(detail.Message, 160))
	}
	if strings.TrimSpace(envelopeMessage) != "" {
		return RedactDiagnostic(truncateRunes(envelopeMessage, 160))
	}
	return fmt.Sprintf("business_error_%d", code)
}

func truncateRunes(value string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}
