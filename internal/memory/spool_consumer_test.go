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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type spoolTestCapture struct {
	HeaderMemory string
	Body         CaptureRequest
	RawBody      []byte
}

type spoolTestServer struct {
	mu       sync.Mutex
	server   *httptest.Server
	captures []spoolTestCapture
	respond  func(n int, req CaptureRequest) (int, any)
}

func newSpoolTestServer(t *testing.T) *spoolTestServer {
	t.Helper()
	s := &spoolTestServer{}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(io.LimitReader(r.Body, MaxCaptureRequest+1))
		var req CaptureRequest
		_ = json.Unmarshal(raw, &req)
		s.mu.Lock()
		s.captures = append(s.captures, spoolTestCapture{HeaderMemory: r.Header.Get(MemoryIDHeader), Body: req, RawBody: raw})
		n := len(s.captures)
		respond := s.respond
		s.mu.Unlock()
		if respond != nil {
			status, payload := respond(n, req)
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0, "message": "success",
			"data": CaptureReceipt{ID: fmt.Sprintf("%d", 1000+n), Type: RecordTypeRaw, Origin: OriginHook, Status: "saved"},
		})
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *spoolTestServer) snapshot() []spoolTestCapture {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]spoolTestCapture, len(s.captures))
	copy(out, s.captures)
	return out
}

type spoolConsumerTestEnv struct {
	t         *testing.T
	dir       string
	stateDir  string
	config    string
	now       time.Time
	store     *SpoolStore
	server    *spoolTestServer
	endpoint  string
	instance  string
	owner     string
	scanClock func() time.Time
}

func newSpoolConsumerTestEnv(t *testing.T, server *spoolTestServer) *spoolConsumerTestEnv {
	t.Helper()
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	configPath := filepath.Join(dir, "config.json")
	cfg := DefaultFileConfig()
	cfg.Identity = "user-1"
	cfg.LocalInstanceID = "inst-1"
	cfg.Hosts[HostCodex] = HostTarget{MemoryID: "mem-1", Mode: ModeReadCapture, AgentID: "codex", UserID: "user-1"}
	if err := SaveFileConfig(configPath, &cfg); err != nil {
		t.Fatal(err)
	}
	env := &spoolConsumerTestEnv{
		t: t, dir: dir, stateDir: stateDir, config: configPath,
		now: time.Date(2026, 12, 24, 10, 0, 0, 0, time.Local), store: OpenSpoolStore(stateDir),
		server: server, instance: "inst-1", owner: "user-1",
	}
	if server != nil {
		env.endpoint = server.server.URL
	}
	env.scanClock = func() time.Time { return env.now }
	return env
}

func (e *spoolConsumerTestEnv) updateConfig(update func(cfg *FileConfig)) {
	e.t.Helper()
	cfg, err := LoadFileConfig(e.config, false)
	if err != nil {
		e.t.Fatal(err)
	}
	update(cfg)
	if err := SaveFileConfig(e.config, cfg); err != nil {
		e.t.Fatal(err)
	}
}

func (e *spoolConsumerTestEnv) consumer() *SpoolConsumer {
	return NewSpoolConsumer(SpoolConsumerOptions{
		StateDir: e.stateDir, ConfigPath: e.config, Endpoint: e.endpoint,
		InstanceID: e.instance, OwnerUserID: e.owner, Now: e.scanClock,
	})
}

func (e *spoolConsumerTestEnv) scan() SpoolScanResult {
	e.t.Helper()
	res, err := e.consumer().ScanOnce(context.Background())
	if err != nil {
		e.t.Fatalf("scan: %v", err)
	}
	return res
}

func (e *spoolConsumerTestEnv) publish(turn SpoolTurn) {
	e.t.Helper()
	if err := e.store.PublishTurn(turn, 0); err != nil {
		e.t.Fatalf("publish %s: %v", turn.TurnID, err)
	}
}

func testSpoolTurn(id, memoryID, host, session, text string, completed time.Time) SpoolTurn {
	at := completed.Format(time.RFC3339Nano)
	return SpoolTurn{
		TurnID: id,
		Target: SpoolTarget{
			MemoryID: memoryID, Host: host, AgentID: host, UserID: "user-1", Identity: "user-1", InstanceID: "inst-1",
		},
		SessionID: session, CompletedAt: completed,
		Turn: Turn{
			UserInput: text, AgentResponse: "answer " + text, ConversationAt: at, TurnStatus: TurnStatusCompleted,
		},
	}
}

func TestSpoolConsumerDefaultBatchesAndSessionEndTwelveTurns(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	base := env.now
	for i := 1; i <= 12; i++ {
		env.publish(testSpoolTurn(fmt.Sprintf("t-%02d", i), "mem-1", HostCodex, "s-1", fmt.Sprintf("turn %02d", i), base.Add(time.Duration(i)*time.Second)))
	}
	if err := env.store.WriteSessionEnded(HostCodex, "s-1", base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	env.now = base.Add(21 * time.Second)
	res := env.scan()
	if res.CreatedBatches != 3 || res.Confirmed != 3 || res.Retry != 0 || res.Rejected != 0 {
		t.Fatalf("scan result = %+v", res)
	}
	captures := server.snapshot()
	if len(captures) != 3 {
		t.Fatalf("requests = %d, want 3", len(captures))
	}
	wantSizes := []int{5, 5, 2}
	for i, capture := range captures {
		if len(capture.Body.Messages) != wantSizes[i] {
			t.Fatalf("batch %d size = %d, want %d", i, len(capture.Body.Messages), wantSizes[i])
		}
		if capture.HeaderMemory != "mem-1" || capture.Body.Host != HostCodex || capture.Body.AgentID != "codex" || capture.Body.SessionID != "s-1" || capture.Body.UserID != "user-1" {
			t.Fatalf("batch %d envelope = %+v header=%q", i, capture.Body, capture.HeaderMemory)
		}
		if !strings.HasPrefix(capture.Body.IdempotencyKey, "batch:") {
			t.Fatalf("batch %d key = %q", i, capture.Body.IdempotencyKey)
		}
	}
	for batch, idx := range []int{0, 5, 10} {
		for j := 0; j < wantSizes[batch]; j++ {
			want := fmt.Sprintf("turn %02d", idx+j+1)
			if captures[batch].Body.Messages[j].UserInput != want {
				t.Fatalf("batch %d member %d = %q, want %q", batch, j, captures[batch].Body.Messages[j].UserInput, want)
			}
		}
	}
	if names, _ := env.store.ListTurnFiles(); len(names) != 0 {
		t.Fatalf("confirmed turn files remained: %v", names)
	}
	if names, _ := env.store.ListManifestFiles(); len(names) != 0 {
		t.Fatalf("confirmed manifests remained: %v", names)
	}
}

func TestSpoolConsumerThresholdIdleAndOneTurnConfig(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	base := env.now
	// FlushTurns=1 publishes each turn independently.
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 1 })
	env.publish(testSpoolTurn("a", "mem-1", HostCodex, "s-1", "one", base))
	env.publish(testSpoolTurn("b", "mem-1", HostCodex, "s-1", "two", base.Add(time.Second)))
	if res := env.scan(); res.Confirmed != 2 || len(server.snapshot()) != 2 {
		t.Fatalf("flush_turns=1 result=%+v captures=%d", res, len(server.snapshot()))
	}
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 5; cfg.FlushIdleMinutes = 5 })
	// A full batch flushes immediately; an undersized tail waits for idle.
	for i := 0; i < 5; i++ {
		env.publish(testSpoolTurn(fmt.Sprintf("full-%d", i), "mem-1", HostCodex, "s-2", fmt.Sprintf("full %d", i), base.Add(time.Duration(i)*time.Second)))
	}
	env.publish(testSpoolTurn("tail-1", "mem-1", HostCodex, "s-3", "tail one", base))
	env.publish(testSpoolTurn("tail-2", "mem-1", HostCodex, "s-3", "tail two", base.Add(time.Second)))
	env.now = base.Add(2 * time.Second)
	if res := env.scan(); res.Confirmed != 1 || len(server.snapshot()) != 3 {
		t.Fatalf("threshold scan result=%+v captures=%d", res, len(server.snapshot()))
	}
	env.now = base.Add(4 * time.Minute)
	if res := env.scan(); res.Confirmed != 0 || len(server.snapshot()) != 3 {
		t.Fatalf("idle flushed too early: result=%+v captures=%d", res, len(server.snapshot()))
	}
	env.now = base.Add(5*time.Minute + 2*time.Second)
	if res := env.scan(); res.Confirmed != 1 || len(server.snapshot()) != 4 {
		t.Fatalf("idle tail not flushed: result=%+v captures=%d", res, len(server.snapshot()))
	}
	last := server.snapshot()[3]
	if len(last.Body.Messages) != 2 || last.Body.Messages[0].UserInput != "tail one" {
		t.Fatalf("idle tail batch = %+v", last.Body)
	}
}

func TestSpoolConsumerCharThresholdAndMax100(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 5; cfg.FlushChars = 10 })
	base := env.now
	env.publish(testSpoolTurn("c1", "mem-1", HostCodex, "s-char", "alpha", base))
	env.publish(testSpoolTurn("c2", "mem-1", HostCodex, "s-char", "beta", base.Add(time.Second)))
	if res := env.scan(); res.Confirmed != 2 {
		t.Fatalf("char threshold result = %+v", res)
	}
	for _, capture := range server.snapshot() {
		if len(capture.Body.Messages) != 1 {
			t.Fatalf("char threshold batch size = %d", len(capture.Body.Messages))
		}
	}
	// A configured flush_turns above the protocol limit is capped at 100.
	server2 := newSpoolTestServer(t)
	env2 := newSpoolConsumerTestEnv(t, server2)
	env2.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 200; cfg.FlushChars = 10_000_000 })
	for i := 0; i < 101; i++ {
		env2.publish(testSpoolTurn(fmt.Sprintf("m-%03d", i), "mem-1", HostCodex, "s-max", "long enough text", base.Add(time.Duration(i)*time.Second)))
	}
	if err := env2.store.WriteSessionEnded(HostCodex, "s-max", base.Add(200*time.Second)); err != nil {
		t.Fatal(err)
	}
	env2.now = base.Add(201 * time.Second)
	if res := env2.scan(); res.Confirmed != 2 || len(server2.snapshot()) != 2 {
		t.Fatalf("max100 result=%+v captures=%d", res, len(server2.snapshot()))
	}
	if len(server2.snapshot()[0].Body.Messages) != 100 || len(server2.snapshot()[1].Body.Messages) != 1 {
		t.Fatalf("max100 sizes = %d, %d", len(server2.snapshot()[0].Body.Messages), len(server2.snapshot()[1].Body.Messages))
	}
}

func TestSpoolConsumerFrozenBatchRetryAndLateTurn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		payload any
	}{
		{"transient HTTP error", http.StatusServiceUnavailable, nil},
		{"lost receipt", http.StatusOK, map[string]any{"code": 0, "data": map[string]any{"id": ""}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newSpoolTestServer(t)
			env := newSpoolConsumerTestEnv(t, server)
			base := env.now
			for i := 1; i <= 5; i++ {
				env.publish(testSpoolTurn(fmt.Sprintf("f-%d", i), "mem-1", HostCodex, "s-freeze", fmt.Sprintf("frozen %d", i), base.Add(time.Duration(i)*time.Second)))
			}
			server.respond = func(n int, req CaptureRequest) (int, any) {
				if n == 1 {
					return tc.status, tc.payload
				}
				return http.StatusOK, map[string]any{"code": 0, "message": "success", "data": CaptureReceipt{ID: "900", Type: RecordTypeRaw, Origin: OriginHook, Status: "saved"}}
			}
			env.now = base.Add(10 * time.Second)
			first := env.scan()
			if first.Retry != 1 || first.Confirmed != 0 {
				t.Fatalf("first scan = %+v", first)
			}
			manifests, _ := env.store.ListManifestFiles()
			if len(manifests) != 1 {
				t.Fatalf("pending manifests = %v", manifests)
			}
			manifest, err := env.store.ReadManifest(manifests[0])
			if err != nil {
				t.Fatal(err)
			}
			frozenKey := manifest.IdempotencyKey
			if manifest.State != SpoolStatePending || len(manifest.Members) != 5 {
				t.Fatalf("frozen manifest = %+v", manifest)
			}
			// Late sixth turn must not join the frozen manifest.
			env.publish(testSpoolTurn("f-6", "mem-1", HostCodex, "s-freeze", "late sixth", base.Add(11*time.Second)))
			if err := env.store.WriteSessionEnded(HostCodex, "s-freeze", base.Add(12*time.Second)); err != nil {
				t.Fatal(err)
			}
			// A lower limit applies to the new turn without invalidating the frozen batch.
			env.updateConfig(func(cfg *FileConfig) { cfg.MaxRequestBytes = 600 })
			env.now = base.Add(13 * time.Second)
			res := env.scan()
			if res.Confirmed != 2 || res.Retry != 0 || len(server.snapshot()) != 3 {
				t.Fatalf("retry scan result=%+v total captures=%d", res, len(server.snapshot()))
			}
			captures := server.snapshot()
			if captures[0].Body.IdempotencyKey != captures[1].Body.IdempotencyKey || captures[1].Body.IdempotencyKey != frozenKey {
				t.Fatalf("retry changed idempotency key: %q %q %q", captures[0].Body.IdempotencyKey, captures[1].Body.IdempotencyKey, frozenKey)
			}
			if string(captures[0].RawBody) != string(captures[1].RawBody) {
				t.Fatal("retry rebuilt a different request body")
			}
			if len(captures[1].Body.Messages) != 5 {
				t.Fatalf("late turn joined old batch: %d messages", len(captures[1].Body.Messages))
			}
			for i := 0; i < 5; i++ {
				if captures[1].Body.Messages[i].UserInput != fmt.Sprintf("frozen %d", i+1) {
					t.Fatalf("retried member %d = %q", i, captures[1].Body.Messages[i].UserInput)
				}
			}
			if len(captures[2].Body.Messages) != 1 || captures[2].Body.Messages[0].UserInput != "late sixth" ||
				captures[2].Body.IdempotencyKey == frozenKey {
				t.Fatalf("late turn batch = %+v", captures[2].Body)
			}
			if names, _ := env.store.ListTurnFiles(); len(names) != 0 {
				t.Fatalf("turns remained after confirmation: %v", names)
			}
		})
	}
}

func TestSpoolConsumerFailureDoesNotBlockLaterBatch(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	base := env.now
	for i := 1; i <= 10; i++ {
		env.publish(testSpoolTurn(fmt.Sprintf("iso-%d", i), "mem-1", HostCodex, "s-iso", fmt.Sprintf("iso %d", i), base.Add(time.Duration(i)*time.Second)))
	}
	server.respond = func(n int, req CaptureRequest) (int, any) {
		if len(req.Messages) > 0 && strings.HasPrefix(req.Messages[0].UserInput, "iso 1") {
			return http.StatusServiceUnavailable, map[string]any{"code": 500, "message": "temporary"}
		}
		return http.StatusOK, map[string]any{"code": 0, "message": "success", "data": CaptureReceipt{ID: "200", Type: RecordTypeRaw, Origin: OriginHook, Status: "saved"}}
	}
	env.now = base.Add(20 * time.Second)
	res := env.scan()
	if res.CreatedBatches != 2 || res.Retry != 1 || res.Confirmed != 1 {
		t.Fatalf("failure isolation result = %+v captures=%d", res, len(server.snapshot()))
	}
	if len(server.snapshot()) != 2 {
		t.Fatalf("expected both batches attempted, got %d", len(server.snapshot()))
	}
	if len(server.snapshot()[1].Body.Messages) != 5 || server.snapshot()[1].Body.Messages[0].UserInput != "iso 6" {
		t.Fatalf("later batch = %+v", server.snapshot()[1].Body)
	}
	// Pending first batch remains frozen; later confirmed files are already gone.
	manifests, _ := env.store.ListManifestFiles()
	if len(manifests) != 1 {
		t.Fatalf("pending manifests = %v", manifests)
	}
	pending, err := env.store.ReadManifest(manifests[0])
	if err != nil {
		t.Fatal(err)
	}
	if pending.State != SpoolStatePending || len(pending.Members) != 5 {
		t.Fatalf("pending manifest = %+v", pending)
	}
	if turns, _ := env.store.ListTurnFiles(); len(turns) != 5 {
		t.Fatalf("remaining turn files = %d, want pending batch 5", len(turns))
	}
}

func TestSpoolConsumerPartialCleanupMissingMemberAndCorruption(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	base := env.now
	// Confirmed manifest whose cleanup starts from a partially-removed member set:
	// the next scan must finish cleanup without sending or regrouping.
	var members []SpoolManifestMember
	for i := 1; i <= 3; i++ {
		turn := testSpoolTurn(fmt.Sprintf("clean-%d", i), "mem-1", HostCodex, "s-clean", "clean", base)
		env.publish(turn)
		members = append(members, SpoolManifestMember{File: SpoolTurnFileName(turn.Target.Host, turn.SessionID, turn.TurnID), TurnID: turn.TurnID})
	}
	// Simulate one member already deleted before the cleanup crashed.
	if err := os.Remove(filepath.Join(env.store.turnsDir(), members[0].File)); err != nil {
		t.Fatal(err)
	}
	confirmed := &SpoolManifest{
		BatchID: "b-confirmed", IdempotencyKey: "batch:confirmed",
		Target:    testSpoolTurn("x", "mem-1", HostCodex, "s-clean", "x", base).Target,
		SessionID: "s-clean",
		State:     SpoolStateConfirmed, Members: members, CreatedAt: base, OldestCompletedAt: base, RawID: "777",
	}
	if err := env.store.SaveManifest(confirmed); err != nil {
		t.Fatal(err)
	}
	env.scan()
	if len(server.snapshot()) != 0 {
		t.Fatal("confirmed batch was sent during cleanup")
	}
	if turns, _ := env.store.ListTurnFiles(); len(turns) != 0 {
		t.Fatalf("confirmed partial cleanup left turns: %v", turns)
	}
	if manifests, _ := env.store.ListManifestFiles(); len(manifests) != 0 {
		t.Fatalf("confirmed manifest remained: %v", manifests)
	}

	// Pending manifest missing one member is rejected and cannot be regrouped.
	turnA := testSpoolTurn("miss-a", "mem-1", HostCodex, "s-miss", "missing member", base)
	turnB := testSpoolTurn("miss-b", "mem-1", HostCodex, "s-miss", "corrupt member", base)
	env.publish(turnA)
	env.publish(turnB)
	pending := &SpoolManifest{
		BatchID: "b-missing", IdempotencyKey: "batch:missing",
		Target: turnA.Target, SessionID: turnA.SessionID, State: SpoolStatePending,
		Members: []SpoolManifestMember{
			{File: SpoolTurnFileName(turnA.Target.Host, turnA.SessionID, turnA.TurnID), TurnID: turnA.TurnID},
			{File: SpoolTurnFileName(turnB.Target.Host, turnB.SessionID, turnB.TurnID), TurnID: turnB.TurnID},
		},
		CreatedAt: base, OldestCompletedAt: base,
	}
	if err := env.store.SaveManifest(pending); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(env.store.turnsDir(), pending.Members[0].File)); err != nil {
		t.Fatal(err)
	}
	env.now = base.Add(time.Second)
	res := env.scan()
	if res.Rejected != 1 || len(server.snapshot()) != 0 {
		t.Fatalf("missing member scan = %+v captures=%d", res, len(server.snapshot()))
	}
	rejected, err := env.store.ReadManifest(SpoolManifestFileName("b-missing"))
	if err != nil || rejected.State != SpoolStateRejected {
		t.Fatalf("missing member manifest = %+v err=%v", rejected, err)
	}
	if turns, _ := env.store.ListTurnFiles(); len(turns) != 1 {
		t.Fatalf("remaining member was regrouped/deleted early: %v", turns)
	}
	// Expiry cleans the whole rejected batch and its remaining member.
	env.now = base.Add(SpoolPendingMaxAge + time.Hour)
	res = env.scan()
	if res.ExpiredBatches != 1 || len(server.snapshot()) != 0 {
		t.Fatalf("expired rejected batch scan = %+v captures=%d", res, len(server.snapshot()))
	}
	if turns, _ := env.store.ListTurnFiles(); len(turns) != 0 {
		t.Fatalf("expired rejected batch left turns: %v", turns)
	}
	if manifests, _ := env.store.ListManifestFiles(); len(manifests) != 0 {
		t.Fatalf("expired rejected manifest remained: %v", manifests)
	}
	// Corrupt turn file is removed as invalid.
	corruptName := SpoolTurnFileName(HostCodex, "s-corrupt", "c")
	if err := os.WriteFile(filepath.Join(env.store.turnsDir(), corruptName), []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	env.now = base.Add(2 * SpoolPendingMaxAge)
	res = env.scan()
	if res.InvalidTurns != 1 {
		t.Fatalf("corrupt turn scan = %+v", res)
	}
}

func TestSpoolConsumerBatchExpiresFromOldestCompletion(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	dayZero := env.now
	env.publish(testSpoolTurn("oldest", "mem-1", HostCodex, "s-expiry", "first", dayZero))
	env.now = dayZero.Add(6 * 24 * time.Hour)
	env.publish(testSpoolTurn("latest", "mem-1", HostCodex, "s-expiry", "second", env.now))
	if err := env.store.WriteSessionEnded(HostCodex, "s-expiry", env.now); err != nil {
		t.Fatal(err)
	}
	server.respond = func(_ int, _ CaptureRequest) (int, any) {
		return http.StatusServiceUnavailable, nil
	}
	env.scan()
	captures := server.snapshot()
	if len(captures) != 1 || len(captures[0].Body.Messages) != 2 {
		t.Fatalf("expected the full batch to be attempted on day six, got %+v", captures)
	}
	names, err := env.store.ListManifestFiles()
	if err != nil || len(names) != 1 {
		t.Fatalf("expected one frozen manifest, got %v, %v", names, err)
	}
	manifest, err := env.store.ReadManifest(names[0])
	if err != nil || manifest.State != SpoolStatePending || !manifest.CreatedAt.Equal(env.now) ||
		!manifest.OldestCompletedAt.Equal(dayZero) || manifest.LastReason != "http_503" {
		t.Fatalf("day-six manifest = %+v, %v", manifest, err)
	}

	env.now = dayZero.Add(8 * 24 * time.Hour)
	env.scan()
	if got := len(server.snapshot()); got != 1 {
		t.Fatalf("expired batch or its newer member was sent again: %d requests", got)
	}
	if names, err := env.store.ListManifestFiles(); err != nil || len(names) != 0 {
		t.Fatalf("expired manifests: %v, %v", names, err)
	}
	if names, err := env.store.ListTurnFiles(); err != nil || len(names) != 0 {
		t.Fatalf("expired batch members: %v, %v", names, err)
	}
}

func TestSpoolConsumerExpiryCapacityAndEvidenceTrim(t *testing.T) {
	if DefaultFlushTurns != 5 || DefaultFlushChars != 32000 || DefaultFlushIdleMinutes != 5 ||
		DefaultQueueMaxBytes != 256<<20 || DefaultMaxRequestBytes != 1<<20 {
		t.Fatal("default spool configuration changed")
	}
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	base := env.now
	// Missing unmanifested turn is removed without sending; a pending file is
	// still delivered even when the configured storage cap is already exceeded
	// (existing accepted files are protected).
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 1 })
	old := testSpoolTurn("old", "mem-1", HostCodex, "s-old", "too old", base.Add(-SpoolPendingMaxAge-time.Hour))
	env.publish(old)
	env.updateConfig(func(cfg *FileConfig) { cfg.QueueMaxBytes = 1 })
	fresh := testSpoolTurn("fresh", "mem-1", HostCodex, "s-fresh", "protected existing", base)
	env.publish(fresh)
	res := env.scan()
	if res.ExpiredTurns != 1 || res.Confirmed != 1 || len(server.snapshot()) != 1 {
		t.Fatalf("expiry/capacity scan = %+v captures=%d", res, len(server.snapshot()))
	}
	if server.snapshot()[0].Body.Messages[0].UserInput != "protected existing" {
		t.Fatalf("capacity evicted existing turn: %+v", server.snapshot()[0].Body)
	}
	// Evidence-only trimming preserves the complete question and answer under
	// the configured request limit.
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 1; cfg.MaxRequestBytes = 4096 })
	big := testSpoolTurn("trim", "mem-1", HostCodex, "s-trim", "complete question", base.Add(time.Second))
	big.Turn.AgentResponse = "complete answer"
	big.Turn.Progress = []string{strings.Repeat("progress ", 400)}
	for i := 0; i < 30; i++ {
		big.Turn.Execution = append(big.Turn.Execution, ExecutionItem{Type: "tool", Tool: "custom", Status: "completed", Output: strings.Repeat("x", 120)})
	}
	env.publish(big)
	if res := env.scan(); res.Confirmed != 1 || res.SkippedTurns != 0 {
		t.Fatalf("trim scan = %+v", res)
	}
	if len(server.snapshot()) != 2 {
		t.Fatalf("trim request not sent: %d", len(server.snapshot()))
	}
	trimmed := server.snapshot()[1].Body.Messages[0]
	if trimmed.UserInput != "complete question" || trimmed.AgentResponse != "complete answer" {
		t.Fatalf("trim changed Q&A: %+v", trimmed)
	}
	if len(server.snapshot()[1].RawBody) > 4096 {
		t.Fatalf("trimmed request bytes = %d > 4096", len(server.snapshot()[1].RawBody))
	}
	if len(trimmed.Progress) != 0 || len(trimmed.Execution) >= len(big.Turn.Execution) ||
		len(trimmed.Execution)+trimmed.ExecutionOmitted != len(big.Turn.Execution) {
		t.Fatalf("trim did not remove progress/execution evidence: %+v", trimmed)
	}
	// A turn whose Q&A alone exceeds the limit is skipped without truncation.
	tooBig := testSpoolTurn("too-big", "mem-1", HostCodex, "s-big", strings.Repeat("q", 5000), base.Add(2*time.Second))
	env.publish(tooBig)
	if res := env.scan(); res.SkippedTurns != 1 || res.Confirmed != 0 {
		t.Fatalf("oversized turn scan = %+v", res)
	}
	if len(server.snapshot()) != 2 {
		t.Fatal("oversized turn was sent")
	}
	if turns, _ := env.store.ListTurnFiles(); len(turns) != 0 {
		t.Fatalf("oversized turn file remained: %v", turns)
	}
}

func TestSpoolConsumerIsolationTargetSwitchIdentityAndMode(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	env.updateConfig(func(cfg *FileConfig) {
		cfg.FlushTurns = 1
		cfg.Hosts[HostCodex] = HostTarget{MemoryID: "mem-2", Mode: ModeReadCapture, AgentID: "codex", UserID: "user-1"}
		cfg.Hosts[HostWorkBuddy] = HostTarget{MemoryID: "mem-2", Mode: ModeReadCapture, AgentID: "workbuddy", UserID: "user-1"}
	})
	base := env.now
	// Turn frozen to mem-1 still delivers after current selection switched to mem-2.
	env.publish(testSpoolTurn("mem1-turn", "mem-1", HostCodex, "shared", "for memory one", base))
	// Same session on another host and separate session on mem-2 never mix.
	env.publish(testSpoolTurn("mem2-turn", "mem-2", HostCodex, "s-two", "for memory two", base.Add(time.Second)))
	env.publish(testSpoolTurn("other-host", "mem-2", HostWorkBuddy, "s-two", "other host turn", base.Add(2*time.Second)))
	res := env.scan()
	if res.Confirmed != 3 {
		t.Fatalf("isolation scan = %+v", res)
	}
	captures := server.snapshot()
	if len(captures) != 3 {
		t.Fatalf("captures = %d", len(captures))
	}
	seen := map[string]spoolTestCapture{}
	for _, capture := range captures {
		key := capture.Body.Host + "|" + capture.Body.SessionID + "|" + capture.Body.AgentID
		seen[key] = capture
	}
	if seen["codex|shared|codex"].HeaderMemory != "mem-1" || seen["codex|shared|codex"].Body.Messages[0].UserInput != "for memory one" {
		t.Fatalf("switched old target not preserved: %+v", seen)
	}
	if seen["codex|s-two|codex"].HeaderMemory != "mem-2" || seen["workbuddy|s-two|workbuddy"].HeaderMemory != "mem-2" {
		t.Fatalf("target/host isolation failed: %+v", seen)
	}

	// Identity change, capture disabled, instance mismatch, and remote target
	// are rejected permanently without sending or redirecting.
	env.now = base.Add(10 * time.Second)
	before := len(server.snapshot())
	env.publish(testSpoolTurn("id-turn", "mem-2", HostCodex, "s-id", "identity turn", base.Add(3*time.Second)))
	env.updateConfig(func(cfg *FileConfig) { cfg.Identity = "user-2" })
	if res := env.scan(); res.Rejected != 1 || len(server.snapshot()) != before {
		t.Fatalf("identity rejection scan = %+v captures=%d", res, len(server.snapshot()))
	}
	// Reset identity; disable capture mode.
	env.updateConfig(func(cfg *FileConfig) {
		cfg.Identity = "user-1"
		cfg.Hosts[HostCodex] = HostTarget{MemoryID: "mem-2", Mode: ModeReadOnly, UserID: "user-1"}
	})
	env.publish(testSpoolTurn("mode-turn", "mem-2", HostCodex, "s-mode", "mode turn", base.Add(4*time.Second)))
	if res := env.scan(); res.Rejected != 1 || len(server.snapshot()) != before {
		t.Fatalf("mode rejection scan = %+v captures=%d", res, len(server.snapshot()))
	}
	env.updateConfig(func(cfg *FileConfig) {
		cfg.Hosts[HostCodex] = HostTarget{MemoryID: "mem-2", Mode: ModeReadCapture, AgentID: "codex", UserID: "user-1"}
	})
	badInstance := testSpoolTurn("instance-turn", "mem-2", HostCodex, "s-inst", "instance turn", base.Add(5*time.Second))
	badInstance.Target.InstanceID = "other-instance"
	env.publish(badInstance)
	remote := testSpoolTurn("remote-turn", "mem-2", HostCodex, "s-remote", "remote turn", base.Add(6*time.Second))
	remote.Target.ServerURL = "https://remote.invalid"
	env.publish(remote)
	env.now = base.Add(20 * time.Second)
	res = env.scan()
	if len(server.snapshot()) != before {
		t.Fatalf("permanent validation errors sent requests: %d -> %d", before, len(server.snapshot()))
	}
	if res.Confirmed != 0 || res.Rejected < 2 {
		t.Fatalf("validation rejection scan = %+v", res)
	}
	// Rejected manifests keep their files until expiry rather than regrouping.
	manifests, _ := env.store.ListManifestFiles()
	if len(manifests) < 3 {
		t.Fatalf("rejected manifests = %v", manifests)
	}
	for _, name := range manifests {
		manifest, err := env.store.ReadManifest(name)
		if err != nil || manifest.State != SpoolStateRejected {
			t.Fatalf("manifest %s = %+v err=%v", name, manifest, err)
		}
	}
}

func TestSpoolStoreSnapshotExpiryAndPublishCapacity(t *testing.T) {
	dir := t.TempDir()
	store := OpenSpoolStore(dir)
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.Local)
	snap := SpoolSnapshot{
		TurnID:    "t1",
		Target:    SpoolTarget{MemoryID: "mem-1", Host: HostCodex, AgentID: "codex", UserID: "user-1", Identity: "user-1"},
		SessionID: "s-1", ConversationAt: now.Format(time.RFC3339Nano),
		Prompt: "redacted prompt", CreatedAt: now,
	}
	if created, err := store.SaveSnapshot(snap); err != nil || !created {
		t.Fatalf("SaveSnapshot = %v, %v", created, err)
	}
	if err := store.PruneSnapshots(now.Add(SpoolSnapshotMaxAge + time.Second)); err != nil {
		t.Fatal(err)
	}
	if snaps, _ := store.ListSnapshots(HostCodex, "s-1"); len(snaps) != 0 {
		t.Fatalf("expired snapshot remained: %+v", snaps)
	}
	turn := testSpoolTurn("cap-1", "mem-1", HostCodex, "s-1", "existing", now)
	if err := store.PublishTurn(turn, 1024*1024); err != nil {
		t.Fatal(err)
	}
	// Duplicate publication of the same turn ID is idempotent.
	if err := store.PublishTurn(turn, 1); err != nil {
		t.Fatalf("duplicate publish should be idempotent, got %v", err)
	}
	// Capacity rejects a new turn without removing the existing one.
	second := testSpoolTurn("cap-2", "mem-1", HostCodex, "s-1", "new", now.Add(time.Second))
	if err := store.PublishTurn(second, 1); err != ErrSpoolCapacity {
		t.Fatalf("capacity err = %v, want ErrSpoolCapacity", err)
	}
	files, _ := store.ListTurnFiles()
	if len(files) != 1 {
		t.Fatalf("capacity changed accepted files: %v", files)
	}
	// Turn file names include host and session, so session-local turn IDs do
	// not collide.
	other := testSpoolTurn("cap-1", "mem-1", HostCodex, "s-2", "other session", now)
	if err := store.PublishTurn(other, 1024*1024); err != nil {
		t.Fatal(err)
	}
	if files, _ := store.ListTurnFiles(); len(files) != 2 {
		t.Fatalf("same turn id in another session collided: %v", files)
	}
}

func TestSpoolConsumerRunScansAtStartupAndOnInterval(t *testing.T) {
	server := newSpoolTestServer(t)
	env := newSpoolConsumerTestEnv(t, server)
	env.updateConfig(func(cfg *FileConfig) { cfg.FlushTurns = 1 })
	base := env.now
	env.publish(testSpoolTurn("run-1", "mem-1", HostCodex, "s-run", "first run scan", base))
	consumer := env.consumer()
	consumer.opts.ScanInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	waitFor := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(server.snapshot()) >= want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("captures = %d, want at least %d", len(server.snapshot()), want)
	}
	waitFor(1)
	env.publish(testSpoolTurn("run-2", "mem-1", HostCodex, "s-run", "second interval scan", base.Add(time.Second)))
	waitFor(2)
	cancel()
	<-done
}
