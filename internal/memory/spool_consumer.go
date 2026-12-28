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
	CreatedBatches int `json:"created_batches"`
	Confirmed      int `json:"confirmed"`
	Retry          int `json:"retry"`
	Rejected       int `json:"rejected"`
	SkippedTurns   int `json:"skipped_turns"`
	InvalidTurns   int `json:"invalid_turns"`
	ExpiredTurns   int `json:"expired_turns"`
	ExpiredBatches int `json:"expired_batches"`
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
	_ = store.PruneSnapshots(now)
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

	// Keep members reserved until their manifest has been removed, including
	// when a cleanup stops partway through.
	referenced := map[string]bool{}
	for _, manifest := range manifests {
		switch manifest.State {
		case SpoolStateConfirmed:
			if store.RemoveBatch(manifest) == nil {
				continue
			}
		case SpoolStatePending, SpoolStateRejected:
			if manifest.OldestCompletedAt.Add(SpoolPendingMaxAge).Before(now) {
				if store.RemoveBatch(manifest) == nil {
					res.ExpiredBatches++
					continue
				}
			} else if manifest.State == SpoolStatePending {
				c.attemptManifest(ctx, store, cfg, manifest, &res)
			}
		default:
			markSpoolRejected(store, manifest, "unknown_manifest_state")
		}
		for _, member := range manifest.Members {
			referenced[member.File] = true
		}
	}

	turnNames, err := store.ListTurnFiles()
	if err != nil {
		return res, err
	}
	groups := map[spoolGroup][]spoolBatchTurn{}
	var groupOrder []spoolGroup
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
		key := turn.group()
		if _, exists := groups[key]; !exists {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(groups[key], spoolBatchTurn{turn: turn, member: SpoolManifestMember{File: name, TurnID: turn.TurnID}})
	}
	for _, key := range groupOrder {
		sort.SliceStable(groups[key], func(i, j int) bool {
			a, b := groups[key][i], groups[key][j]
			if !a.turn.CompletedAt.Equal(b.turn.CompletedAt) {
				return a.turn.CompletedAt.Before(b.turn.CompletedAt)
			}
			if a.turn.Turn.ConversationAt != b.turn.Turn.ConversationAt {
				return a.turn.Turn.ConversationAt < b.turn.Turn.ConversationAt
			}
			return a.turn.TurnID < b.turn.TurnID
		})
		created := c.planGroup(store, cfg, groups[key], now, &res)
		for _, manifest := range created {
			res.CreatedBatches++
			c.attemptManifest(ctx, store, cfg, manifest, &res)
		}
	}
	return res, nil
}

type spoolBatchTurn struct {
	turn   SpoolTurn
	member SpoolManifestMember
}

type spoolGroup struct {
	target    SpoolTarget
	sessionID string
}

func (turn SpoolTurn) group() spoolGroup {
	return spoolGroup{target: turn.Target, sessionID: turn.SessionID}
}

func (manifest SpoolManifest) group() spoolGroup {
	return spoolGroup{target: manifest.Target, sessionID: manifest.SessionID}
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

func (c *SpoolConsumer) planGroup(store *SpoolStore, cfg *FileConfig, items []spoolBatchTurn, now time.Time, res *SpoolScanResult) []*SpoolManifest {
	if len(items) == 0 {
		return nil
	}
	flushTurns := min(cfg.FlushTurns, SpoolMaxBatchTurns)
	idle := time.Duration(cfg.FlushIdleMinutes) * time.Minute
	group := items[0].turn.group()
	ended := cfg.SessionEndFlushEnabled() && store.SessionEnded(group.target.Host, group.sessionID)
	idleDue := !items[len(items)-1].turn.CompletedAt.Add(idle).After(now)

	request := group.request(spoolBatchKey(items[:1]))
	request.Messages = []Turn{items[0].turn.Turn}
	if ValidateCaptureRequest(&request) != nil {
		for _, item := range items {
			_ = store.RemoveTurnFile(item.member.File)
			res.SkippedTurns++
		}
		return nil
	}
	// The request envelope and key length are fixed within a group. The
	// remaining bytes are the encoded turns and the commas between them.
	request.Messages = []Turn{}
	envelope, err := json.Marshal(request)
	if err != nil {
		return nil
	}
	maxTurnBytes := cfg.MaxRequestBytes - len(envelope)

	var (
		created   []*SpoolManifest
		current   []spoolBatchTurn
		chars     int
		bodyBytes int
	)
	flushCurrent := func() {
		if len(current) == 0 {
			return
		}
		manifest := buildSpoolManifest(current, c.now())
		if err := store.SaveManifest(manifest); err == nil {
			created = append(created, manifest)
		}
		current = nil
		chars = 0
		bodyBytes = 0
	}

	for _, item := range items {
		size := spoolTurnBytes(item.turn.Turn)
		if len(current) > 0 && bodyBytes+1+size > maxTurnBytes {
			flushCurrent()
		}
		if size > maxTurnBytes {
			size = fitSpoolTurn(&item, maxTurnBytes)
			if size == 0 {
				_ = store.RemoveTurnFile(item.member.File)
				res.SkippedTurns++
				continue
			}
		}
		if len(current) > 0 {
			bodyBytes++
		}
		bodyBytes += size
		current = append(current, item)
		chars += EstimateTurnRunes(trimSpoolEvidence(item))
		if len(current) >= flushTurns || chars >= cfg.FlushChars {
			flushCurrent()
		}
	}
	if (ended || idleDue) && len(current) > 0 {
		flushCurrent()
	}
	return created
}

func spoolBatchKey(members []spoolBatchTurn) string {
	first := members[0].turn
	target := first.Target
	parts := make([]string, 0, 8+len(members))
	parts = append(parts, target.InstanceID, target.ServerURL, target.Identity, target.MemoryID,
		target.Host, target.AgentID, target.UserID, first.SessionID)
	for _, member := range members {
		parts = append(parts, member.member.File)
	}
	return "batch:" + spoolKeyHash(parts...)
}

func buildSpoolManifest(members []spoolBatchTurn, now time.Time) *SpoolManifest {
	first := members[0].turn
	key := spoolBatchKey(members)
	manifest := &SpoolManifest{
		BatchID:           "b-" + spoolKeyHash(key),
		IdempotencyKey:    key,
		Target:            first.Target,
		SessionID:         first.SessionID,
		State:             SpoolStatePending,
		CreatedAt:         now,
		OldestCompletedAt: first.CompletedAt,
		Members:           make([]SpoolManifestMember, 0, len(members)),
	}
	for _, member := range members {
		manifest.Members = append(manifest.Members, member.member)
	}
	return manifest
}

func spoolTurnBytes(turn Turn) int {
	encoded, _ := json.Marshal(turn)
	return len(encoded)
}

func fitSpoolTurn(item *spoolBatchTurn, maxBytes int) int {
	// Keep the complete question and answer. Drop progress first, then
	// remove the oldest execution evidence until the request fits.
	item.member.TrimProgress = true
	if size := spoolTurnBytes(trimSpoolEvidence(*item)); size <= maxBytes {
		return size
	}
	for keep := len(item.turn.Turn.Execution); keep > 0; {
		keep--
		item.member.KeepExecution = &keep
		turn := trimSpoolEvidence(*item)
		if size := spoolTurnBytes(turn); size <= maxBytes && ValidateTurn(turn, 0) == nil {
			return size
		}
	}
	return 0
}

func trimSpoolEvidence(planned spoolBatchTurn) Turn {
	turn := planned.turn.Turn
	if planned.member.TrimProgress {
		turn.Progress = nil
	}
	if planned.member.KeepExecution != nil {
		keep := max(0, *planned.member.KeepExecution)
		if removed := len(turn.Execution) - keep; removed > 0 {
			turn.Execution = turn.Execution[removed:]
			turn.ExecutionOmitted += removed
		}
	}
	return turn
}

func (group spoolGroup) request(key string) CaptureRequest {
	return CaptureRequest{
		IdempotencyKey: key, Host: group.target.Host,
		UserID: group.target.UserID, AgentID: group.target.AgentID, SessionID: group.sessionID,
	}
}

func encodeSpoolRequest(trial []spoolBatchTurn, key string, maxBytes int) ([]byte, string) {
	req := trial[0].turn.group().request(key)
	req.Messages = make([]Turn, 0, len(trial))
	for _, planned := range trial {
		req.Messages = append(req.Messages, trimSpoolEvidence(planned))
	}
	if ValidateCaptureRequest(&req) != nil {
		return nil, "invalid_request"
	}
	encoded, err := json.Marshal(req)
	if err != nil {
		return nil, "encode_failed"
	}
	if len(encoded) > maxBytes {
		return nil, "payload_too_large"
	}
	return encoded, ""
}

type spoolDeliveryOutcome struct {
	confirmed bool
	rejected  bool
	reason    string
}

func (c *SpoolConsumer) attemptManifest(ctx context.Context, store *SpoolStore, cfg *FileConfig, manifest *SpoolManifest, res *SpoolScanResult) {
	if reason := c.validateSpoolTarget(cfg, manifest); reason != "" {
		markSpoolRejected(store, manifest, reason)
		res.Rejected++
		return
	}
	trial, loadReason := loadManifestRequest(store, manifest)
	if loadReason != "" {
		markSpoolRejected(store, manifest, loadReason)
		res.Rejected++
		return
	}
	if strings.TrimSpace(c.opts.Endpoint) == "" {
		res.Retry++
		return
	}
	// Retries use the frozen trim decisions and ignore current batching settings.
	encoded, reason := encodeSpoolRequest(trial, manifest.IdempotencyKey, MaxCaptureRequest)
	if reason != "" {
		markSpoolRejected(store, manifest, reason)
		res.Rejected++
		return
	}
	outcome := c.deliver(ctx, manifest.Target.MemoryID, encoded)
	switch {
	case outcome.confirmed:
		manifest.State = SpoolStateConfirmed
		manifest.RawID = outcome.reason
		manifest.LastReason = ""
		if err := store.SaveManifest(manifest); err != nil {
			res.Retry++
			return
		}
		res.Confirmed++
		_ = store.RemoveBatch(manifest)
	case outcome.rejected:
		markSpoolRejected(store, manifest, outcome.reason)
		res.Rejected++
	default:
		res.Retry++
		manifest.LastReason = outcome.reason
		_ = store.SaveManifest(manifest)
	}
}

func (c *SpoolConsumer) deliver(ctx context.Context, memoryID string, encoded []byte) spoolDeliveryOutcome {
	endpoint := c.opts.Endpoint + "/api/v1/memories/" + url.PathEscape(memoryID) + "/raw"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return spoolDeliveryOutcome{rejected: true, reason: "invalid_endpoint"}
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set(MemoryIDHeader, memoryID)
	client := c.opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return spoolDeliveryOutcome{reason: "transport_error"}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if readErr != nil {
		return spoolDeliveryOutcome{reason: "response_read_error"}
	}
	return classifySpoolDelivery(resp.StatusCode, body)
}

func (c *SpoolConsumer) validateSpoolTarget(cfg *FileConfig, manifest *SpoolManifest) string {
	target := manifest.Target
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
	if target.Identity != "" && cfg.Identity != target.Identity {
		return "identity_changed"
	}
	if owner := c.opts.OwnerUserID; owner != "" &&
		((cfg.Identity != "" && cfg.Identity != owner) || (target.UserID != "" && target.UserID != owner)) {
		return "identity_mismatch"
	}
	if target.InstanceID != "" && target.InstanceID != c.opts.InstanceID {
		return "instance_mismatch"
	}
	if target.ServerURL != "" && (c.opts.Endpoint == "" ||
		strings.TrimRight(strings.TrimSpace(target.ServerURL), "/") != c.opts.Endpoint) {
		return "remote_target"
	}
	return ""
}

func loadManifestRequest(store *SpoolStore, manifest *SpoolManifest) ([]spoolBatchTurn, string) {
	trial := make([]spoolBatchTurn, 0, len(manifest.Members))
	for _, member := range manifest.Members {
		turn, err := store.ReadTurnFile(member.File)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, "member_missing"
			}
			return nil, "member_corrupt"
		}
		if turn.TurnID != member.TurnID || turn.group() != manifest.group() {
			return nil, "member_mismatch"
		}
		trial = append(trial, spoolBatchTurn{turn: turn, member: member})
	}
	return trial, ""
}

func markSpoolRejected(store *SpoolStore, manifest *SpoolManifest, reason string) {
	manifest.State = SpoolStateRejected
	manifest.LastReason = RedactDiagnostic(truncateRunes(reason, 200))
	_ = store.SaveManifest(manifest)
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
		return spoolDeliveryOutcome{confirmed: true, reason: receipt.ID}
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
