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

package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	"ragflow/internal/ingestion/component"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
	"ragflow/internal/testutil"
)

type aggTestDocEngine struct {
	recoveryStore
	insertCalls    int
	failWrites     int
	partialFailOne bool
}

func newAggTestDocEngine() *aggTestDocEngine {
	return &aggTestDocEngine{recoveryStore: recoveryStore{sources: map[string]map[string]any{}, counts: map[string]int64{}}}
}

func (e *aggTestDocEngine) save(_ context.Context, _ *CreateMemoryResponse, rows []map[string]any) error {
	e.insertCalls++
	if e.failWrites > 0 {
		e.failWrites--
		return errors.New("engine write unavailable")
	}
	for _, row := range rows {
		id := memoryStringParam(row["id"])
		if e.sources[id] != nil {
			return fmt.Errorf("repeated write of %s", id)
		}
		e.sources[id] = row
		e.counts[memoryStringParam(row["message_type"])]++
		if e.partialFailOne {
			e.partialFailOne = false
			return errors.New("partial write before response lost")
		}
	}
	return nil
}

type aggCache map[string]string

func (c aggCache) Get(_ context.Context, key string) (string, error) { return c[key], nil }

func (c aggCache) Set(_ context.Context, key, value string, _ time.Duration) bool {
	c[key] = value
	return true
}

type aggHarness struct {
	db    *gorm.DB
	store *aggTestDocEngine
	svc   *MemoryMessageService
	pub   *recordingTaskPublisher
	cache aggCache
	now   time.Time
}

func setupAggHarness(t *testing.T, cfg config.MemoryIngestConfig, memoryType int64) *aggHarness {
	t.Helper()
	db := setupConsolidationTestDB(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	if err := db.Model(&entity.Memory{}).Where("id = ?", "mem-1").Update("memory_type", memoryType).Error; err != nil {
		t.Fatal(err)
	}
	store := newAggTestDocEngine()
	ms := NewMemoryService(db, store, WithMemoryConfig(config.MemoryConfig{Ingest: cfg}))
	worker := NewMemoryMessageService(ms)
	pub := &recordingTaskPublisher{}
	worker.taskPublisher = pub
	worker.tierResolver = (&fakeTierResolver{tier: common.TierDefault}).resolve
	cache := aggCache{}
	worker.idempotencyCache = cache
	worker.saveMessages = store.save
	h := &aggHarness{db: db, store: store, svc: worker, pub: pub, cache: cache, now: time.Date(2026, 12, 30, 10, 0, 0, 0, time.FixedZone("CST", 8*3600))}
	orig := memoryNow
	memoryNow = func() time.Time { return h.now }
	t.Cleanup(func() { memoryNow = orig })
	return h
}

func (h *aggHarness) ctx(user, tenant string) context.Context {
	return permission.WithIdentity(context.Background(), user, tenant)
}

func (h *aggHarness) submit(t *testing.T, ctx context.Context, memoryIDs []string, msg MemoryMessage, key string) *QueueSaveResult {
	t.Helper()
	res, err := h.svc.queueSaveToMemoryTask(ctx, memoryIDs, msg, key)
	if err != nil {
		t.Fatalf("queueSaveToMemoryTask: %v (%+v)", err, res)
	}
	return res
}

func (h *aggHarness) task(t *testing.T, id string) *entity.MemoryTask {
	t.Helper()
	return mustGetAggTask(t, h.db, id)
}

func TestMemoryAggregationFiveTurnBatchLifecycle(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw|dao.MemoryTypeFacts)
	ctx := h.ctx("user-1", "tenant-1")

	var taskID string
	for i := 1; i <= 5; i++ {
		res := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: fmt.Sprintf("问题%d", i), AgentResponse: fmt.Sprintf("回答%d", i)}, "")
		if len(res.Tasks) != 1 || res.Tasks[0].State != entity.MemoryTaskStateCollecting {
			t.Fatalf("submit %d state = %+v, want 202 collecting", i, res.Tasks)
		}
		if i == 1 {
			taskID = res.Tasks[0].TaskID
		} else if res.Tasks[0].TaskID != taskID {
			t.Fatalf("turn %d used task %s, want shared %s", i, res.Tasks[0].TaskID, taskID)
		}
		wantPubs := 0
		if i == 5 {
			wantPubs = 1
		}
		if len(h.pub.messages) != wantPubs {
			t.Fatalf("after turn %d wakeups = %d, want %d", i, len(h.pub.messages), wantPubs)
		}
		if i == 4 {
			task := h.task(t, taskID)
			if intFromJSONMap(task.Input, "turn_count") != 4 || task.AttemptCount != 0 || task.NextRetryAt == nil || !task.NextRetryAt.After(h.now) {
				t.Fatalf("collecting task = %+v", task)
			}
			status, err := h.svc.memories.GetMemoryStatus(ctx, "mem-1")
			if err != nil || status["settled"] != false || status["tasks"].(map[string]any)["outstanding"] != int64(1) {
				t.Fatalf("collecting status = %+v, err = %v", status, err)
			}
			if h.store.counts["raw"] != 0 {
				t.Fatal("collecting turns reached engine before seal")
			}
			if _, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", task.SourceID); err == nil {
				t.Fatal("unwritten raw source readable before worker ran")
			}
		}
	}
	var ui, mt int64
	h.db.Model(&entity.Task{}).Where("id = ?", taskID).Count(&ui)
	h.db.Model(&entity.MemoryTask{}).Where("task_id = ?", taskID).Count(&mt)
	if ui != 1 || mt != 1 {
		t.Fatalf("task pairs = (%d, %d), want one shared pair", ui, mt)
	}

	disp, err := h.svc.HandleSaveToMemoryTask(ctx, taskID, "worker-1")
	if err != nil || disp != MemoryTaskAcknowledge {
		t.Fatalf("worker: %v %v", disp, err)
	}
	task := h.task(t, taskID)
	if task.State != entity.MemoryTaskStateCompleted || task.Input["turns"] != nil || task.Input["request_hash"] != nil || h.store.counts["raw"] != 1 {
		t.Fatalf("completed raw = %+v rawCount=%d", task, h.store.counts["raw"])
	}
	extractID := memoryExtractionTaskID(taskID)
	extract := h.task(t, extractID)
	if extract.State != entity.MemoryTaskStatePending || extract.SourceID != task.SourceID {
		t.Fatalf("extract handoff = %+v", extract)
	}
	restored, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", task.SourceID)
	if err != nil || len(restored.Turns) != 5 {
		t.Fatalf("restored turns = %d, err = %v", len(restored.Turns), err)
	}
}

func TestMemoryAggregationRawOnlySettles(t *testing.T) {
	rawOnlyCfg := config.DefaultMemoryIngestConfig()
	rawOnly := setupAggHarness(t, rawOnlyCfg, dao.MemoryTypeRaw)
	rctx := rawOnly.ctx("user-1", "tenant-1")
	rres := rawOnly.submit(t, rctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "q", AgentResponse: "a"}, "")
	rid := rres.Tasks[0].TaskID
	rawOnly.now = rawOnly.now.Add(6 * time.Minute)
	if err := rawOnly.svc.ReconcileMemoryTasks(rctx, 100); err != nil || len(rawOnly.pub.messages) != 1 {
		t.Fatalf("reconcile due raw-only: %v pubs=%d", err, len(rawOnly.pub.messages))
	}
	if _, err := rawOnly.svc.HandleSaveToMemoryTask(rctx, rid, "w"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawOnly.svc.memoryTaskDAO.GetByID(rctx, rawOnly.db, memoryExtractionTaskID(rid)); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("raw-only memory scheduled facts task: %v", err)
	}
	st, err := rawOnly.svc.memories.GetMemoryStatus(rctx, "mem-1")
	if err != nil || st["settled"] != true {
		t.Fatalf("raw-only settled status = %+v, err = %v", st, err)
	}
}

func TestMemoryAggregationBeyondRequestLimits(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	cfg.MaxBatchTurns = 4
	cfg.MaxBatchChars = 500
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")
	// Single over-limit request rejected before any task row exists.
	bigTurn := strings.Repeat("长", 520)
	bad, detail, err := h.svc.memories.AddMessage(ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "bad", UserInput: bigTurn, AgentResponse: "x"}, "")
	var limitErr *MemoryIngestLimitError
	if err == nil || !errors.As(err, &limitErr) || bad != nil || detail == "" {
		t.Fatalf("over-limit single request accepted: %v %s", err, detail)
	}
	// Two individually legal ~450-char requests combine past 500 chars and past 4 turns (3+4=7 turns).
	mkTurns := func(n, chars int) []MemoryTurn {
		turns := make([]MemoryTurn, n)
		for i := range turns {
			turns[i] = MemoryTurn{UserInput: strings.Repeat("甲", chars/n) + fmt.Sprint(i), AgentResponse: "答"}
		}
		return turns
	}
	var id string
	for _, n := range []int{3, 4} {
		res, _, err := h.svc.memories.AddMessage(ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "merge", Turns: mkTurns(n, 420)}, "")
		if err != nil || len(res.Tasks) != 1 || id != "" && res.Tasks[0].TaskID != id {
			t.Fatalf("merge %d turns: %+v %v", n, res, err)
		}
		id = res.Tasks[0].TaskID
	}
	batch := h.task(t, id)
	if batch.NextRetryAt == nil || batch.NextRetryAt.After(h.now) || intFromJSONMap(batch.Input, "turn_count") != 7 {
		t.Fatal("3+4 turns should seal one batch")
	}
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w"); err != nil {
		t.Fatal(err)
	}
	task := h.task(t, id)
	restored, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", task.SourceID)
	if err != nil || len(restored.Turns) != 7 || intFromJSONMap(task.Input, "turn_count") != 0 {
		t.Fatalf("large merged raw turns=%d err=%v input=%v", len(restored.Turns), err, task.Input)
	}
	fullRaw := renderMemoryRawContent(restored.Turns).Content
	if !strings.Contains(fullRaw, "甲甲") || utf8.RuneCountInString(fullRaw) < 840 {
		t.Fatalf("merged raw truncated: runes=%d", utf8.RuneCountInString(fullRaw))
	}
}

func TestMemoryAggregationIsolationAndConcurrencySQLite(t *testing.T) {
	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "agg.db")) + "?_pragma=busy_timeout(15000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: testutil.NewDBLogger(), TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(16)
	t.Cleanup(func() { sqlDB.Close() })
	if err := db.AutoMigrate(&entity.Memory{}, &entity.User{}, &entity.Task{}, &entity.MemoryTask{}, &entity.MemoryConsolidation{}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"mem-a", "mem-b"} {
		if err := db.Create(&entity.Memory{ID: id, Name: id, UserID: "u", TenantID: "tenant-1", Permissions: "me", MemoryType: dao.MemoryTypeRaw}).Error; err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 100
	ms := NewMemoryService(db, newAggTestDocEngine(), WithMemoryConfig(config.MemoryConfig{Ingest: cfg}))
	// Isolation dimensions: effective user, agent, session, and memory_id.
	baseCtx := permission.WithIdentity(context.Background(), "u", "tenant-1")
	base := MemoryMessage{UserID: "u1", AgentID: "a1", SessionID: "s1", UserInput: "q", AgentResponse: "a"}
	ids := map[string]string{}
	for _, variant := range []MemoryMessage{
		base,
		{UserID: "u2", AgentID: "a1", SessionID: "s1", UserInput: "q", AgentResponse: "a"},
		{UserID: "u1", AgentID: "a2", SessionID: "s1", UserInput: "q", AgentResponse: "a"},
		{UserID: "u1", AgentID: "a1", SessionID: "s2", UserInput: "q", AgentResponse: "a"},
	} {
		res, _, err := ms.AddMessage(baseCtx, []string{"mem-a"}, variant, "")
		if err != nil || len(res.Tasks) != 1 {
			t.Fatalf("isolation submit: %+v %v", res, err)
		}
		ids[res.Tasks[0].TaskID] = res.Tasks[0].TaskID
	}
	multi, _, err := ms.AddMessage(baseCtx, []string{"mem-a", "mem-b"}, base, "")
	if err != nil || len(multi.Tasks) != 2 {
		t.Fatalf("multi target aggregation = %+v, %v", multi, err)
	}
	var rawTaskCount int64
	db.Model(&entity.MemoryTask{}).Where("kind = ? AND state = ?", entity.MemoryTaskKindRaw, entity.MemoryTaskStateCollecting).Count(&rawTaskCount)
	// 4 distinct (user, agent, session) groups on mem-a; base joins mem-a's group while mem-b opens its own.
	if len(ids) != 4 || rawTaskCount != 5 || multi.Tasks[0].MemoryID != "mem-a" || multi.Tasks[1].MemoryID != "mem-b" || multi.Tasks[0].TaskID == multi.Tasks[1].TaskID {
		t.Fatalf("isolated collecting batches = %d (ids=%v), multi = %+v", rawTaskCount, ids, multi.Tasks)
	}

	checkConcurrentAggregation(t, db, ms, baseCtx, "mem-a")
}

func checkConcurrentAggregation(t *testing.T, db *gorm.DB, ms *MemoryService, ctx context.Context, memoryID string) {
	t.Helper()
	var shared string
	want := map[string]bool{}
	for _, batch := range []struct {
		size  int
		keyed bool
	}{{24, false}, {40, false}, {16, true}} {
		n, keyed := batch.size, batch.keyed
		key, session := "", "concurrent"
		if keyed {
			key, session = "same-key", "retry"
			shared = ""
			want = map[string]bool{}
		}
		inputs := make([]string, n)
		for i := range inputs {
			inputs[i] = fmt.Sprintf("batch-%d-%d", n, i)
			if keyed {
				inputs[i] = "same body"
			}
			want[inputs[i]] = true
		}
		results := runConcurrentSubmits(t, n, func(i int) (*QueueSaveResult, string, error) {
			return ms.AddMessage(ctx, []string{memoryID}, MemoryMessage{AgentID: "a", SessionID: session, UserInput: inputs[i], AgentResponse: "a"}, key)
		})
		for _, res := range results {
			task := res.Tasks[0]
			if shared == "" {
				shared = task.TaskID
			}
			if task.TaskID != shared || task.State != entity.MemoryTaskStateCollecting {
				t.Fatalf("expected shared collecting task %s, got %+v", shared, task)
			}
		}
		input := mustGetAggTask(t, db, shared).Input
		turns := decodeMemoryTurnsFromInput(input["turns"])
		if len(turns) != len(want) || intFromJSONMap(input, "turn_count") != len(want) {
			t.Fatalf("got %d turns, want %d", len(turns), len(want))
		}
		seen := map[string]bool{}
		for _, turn := range turns {
			if !want[turn.UserInput] || seen[turn.UserInput] {
				t.Fatalf("unexpected or duplicate turn %q", turn.UserInput)
			}
			seen[turn.UserInput] = true
		}
	}
}

// runConcurrentSubmits runs n submissions simultaneously from one start barrier and
// asserts each returns one task with no per-target failure.
func runConcurrentSubmits(t *testing.T, n int, fn func(i int) (*QueueSaveResult, string, error)) []*QueueSaveResult {
	t.Helper()
	results := make([]*QueueSaveResult, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], _, errs[i] = fn(i)
		}()
	}
	close(start)
	wg.Wait()
	for i := range results {
		if errs[i] != nil || results[i] == nil || len(results[i].Tasks) != 1 || len(results[i].Failed) > 0 {
			t.Fatalf("concurrent submit %d failed: %+v %v", i, results[i], errs[i])
		}
	}
	return results
}

func mustGetAggTask(t *testing.T, db *gorm.DB, id string) *entity.MemoryTask {
	t.Helper()
	task, err := dao.NewMemoryTaskDAO().GetByID(context.Background(), db, id)
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func TestMemoryAggregationTimeNormalizationAndOrdering(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 4
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")
	acceptLocal := h.now.In(time.Local).Format(memoryTimeLayout)
	topLocal, _, _ := NormalizeConversationAt("2026-12-30T10:05:00+08:00")

	// Own turn time beats top-level; missing turn time falls back to top-level preserving offset.
	r1 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{
		AgentID: "a", SessionID: "times",
		CreatedAt: "2026-12-30 10:05:00", OriginalConversationAt: "2026-12-30T10:05:00+08:00",
		Turns: []MemoryTurn{
			{UserInput: "own", AgentResponse: "a", CreatedAt: "2026-12-30 12:00:00", OriginalConversationAt: "2026-12-30T12:00:00+08:00"},
			{UserInput: "top", AgentResponse: "b"},
		},
	}, "")
	// Missing turn and top-level time falls back to server acceptance clock.
	r2 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "times", UserInput: "server", AgentResponse: "c"}, "")
	if r1.Tasks[0].TaskID != r2.Tasks[0].TaskID {
		t.Fatal("expected turns to share batch")
	}
	turns := decodeMemoryTurnsFromInput(h.task(t, r1.Tasks[0].TaskID).Input["turns"])
	if turns[0].OriginalConversationAt != "2026-12-30T12:00:00+08:00" ||
		turns[1].OriginalConversationAt != "2026-12-30T10:05:00+08:00" || turns[1].CreatedAt != topLocal ||
		turns[2].CreatedAt != acceptLocal || turns[2].OriginalConversationAt != "" {
		t.Fatalf("resolved turn clocks = %+v", turns)
	}

	// Stable sort by actual instant across timezones, preserving original timezone strings.
	times := []string{"2026-12-30T10:02:00+08:00", "2026-12-30T02:01:00Z", "2026-12-30T10:01:00+08:00", "2026-12-30T02:03:00Z"}
	var id string
	for i, at := range times {
		r := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "ord", UserInput: fmt.Sprint(i), AgentResponse: "a", OriginalConversationAt: at}, "")
		id = r.Tasks[0].TaskID
	}
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w"); err != nil {
		t.Fatal(err)
	}
	got, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", h.task(t, id).SourceID)
	if err != nil || len(got.Turns) != len(times) {
		t.Fatalf("read sorted turns: %v", err)
	}
	for i, j := range []int{1, 2, 0, 3} {
		if got.Turns[i].UserInput != fmt.Sprint(j) || got.Turns[i].OriginalConversationAt != times[j] {
			t.Fatalf("turn %d: %+v", i, got.Turns[i])
		}
	}
}

func TestMemoryAggregationIdleDeadlineAndRecovery(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")

	first := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "one", AgentResponse: "1"}, "k1")
	id := first.Tasks[0].TaskID
	deadline0 := h.task(t, id).NextRetryAt

	// Duplicate request does not renew idle deadline.
	h.now = h.now.Add(2 * time.Minute)
	retry := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "one", AgentResponse: "1"}, "k1")
	if retry.Tasks[0].TaskID != id || !h.task(t, id).NextRetryAt.Equal(*deadline0) {
		t.Fatal("duplicate request renewed idle deadline or task")
	}

	// New content renews idle deadline from last acceptance.
	h.now = h.now.Add(1 * time.Minute)
	h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "two", AgentResponse: "2"}, "")
	renewed := h.task(t, id)
	if want := h.now.Add(5 * time.Minute); !renewed.NextRetryAt.Equal(want) {
		t.Fatalf("deadline = %v, want %v", renewed.NextRetryAt, want)
	}

	// Old wake-up cannot claim before deadline.
	disp, err := h.svc.HandleSaveToMemoryTask(ctx, id, "early-worker")
	if err != nil || disp != MemoryTaskLeaveUnsettled || h.task(t, id).AttemptCount != 0 {
		t.Fatalf("early wake-up claimed batch: disp=%v err=%v", disp, err)
	}

	// Reconciler ignores unexpired collecting task.
	if err := h.svc.ReconcileMemoryTasks(ctx, 100); err != nil || len(h.pub.messages) != 0 {
		t.Fatalf("reconciler published unexpired collecting batch: %d %v", len(h.pub.messages), err)
	}

	// At deadline, before any scan, new submission opens B2 and cannot extend B1.
	h.now = h.now.Add(5 * time.Minute) // exactly deadline (T0 + 8m)
	after := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "three", AgentResponse: "3"}, "")
	if after.Tasks[0].TaskID == id {
		t.Fatal("expired batch accepted new turn")
	}
	b1 := h.task(t, id)
	if intFromJSONMap(b1.Input, "turn_count") != 2 || b1.NextRetryAt.After(h.now) {
		t.Fatalf("expired batch mutated: %+v", b1)
	}

	// Reconciler recovers due B1 after restart (fresh service instance) even when wake-up publish failed earlier.
	h.pub.err = errors.New("nats publish lost")
	h.pub.messages = nil
	freshSvc := NewMemoryMessageService(h.svc.memories)
	freshSvc.taskPublisher = h.pub
	freshSvc.saveMessages = h.svc.saveMessages
	freshSvc.tierResolver = (&fakeTierResolver{tier: common.TierDefault}).resolve
	if err := freshSvc.ReconcileMemoryTasks(ctx, 100); err == nil {
		// Publish failure is reported by reconciler (joined error) while it keeps scanning.
		t.Fatal("expected reconciler to surface publish failure")
	}
	h.pub.err = nil
	if err := freshSvc.ReconcileMemoryTasks(ctx, 100); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range h.pub.messages {
		if m.TaskID == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("reconciler did not find due collecting task: %+v", h.pub.messages)
	}
	if _, err := freshSvc.HandleSaveToMemoryTask(ctx, id, "new-process"); err != nil {
		t.Fatal(err)
	}
	if got := mustGetAggTask(t, h.db, id).State; got != entity.MemoryTaskStateCompleted {
		t.Fatalf("restarted worker did not finish B1: %s", got)
	}
}

func TestMemoryAggregationIdempotencyAndCache(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")

	msg := MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "q", AgentResponse: "a"}
	id := h.submit(t, ctx, []string{"mem-1"}, msg, "k").Tasks[0].TaskID
	deadline := h.task(t, id).NextRetryAt
	h.now = h.now.Add(time.Minute)
	for _, cache := range []memoryIdempotencyCache{nil, h.cache} {
		h.svc.idempotencyCache = cache
		retry := h.submit(t, ctx, []string{"mem-1"}, msg, "k")
		task := h.task(t, id)
		if retry.Tasks[0].TaskID != id || intFromJSONMap(task.Input, "turn_count") != 1 || !task.NextRetryAt.Equal(*deadline) {
			t.Fatalf("replay changed batch: %+v", task)
		}
		changed := msg
		changed.UserInput = "different"
		if r := h.submit(t, ctx, []string{"mem-1"}, changed, "k"); !r.Conflict || len(r.Failed) != 1 {
			t.Fatalf("missing conflict: %+v", r)
		}
	}
	for _, tc := range [][3]string{{"user-1", "tenant-2", "k"}, {"user-2", "tenant-1", "k"}, {"user-1", "tenant-1", "other"}} {
		other := msg
		other.UserInput = strings.Join(tc[:], "/")
		if r := h.submit(t, h.ctx(tc[0], tc[1]), []string{"mem-1"}, other, tc[2]); r.Conflict || len(r.Tasks) != 1 {
			t.Fatalf("key scope %v: %+v", tc, r)
		}
	}
	if len(h.cache) != 4 {
		t.Fatalf("cache keys: %d", len(h.cache))
	}
	retryID := id
	msg.SessionID = "no-key"
	for range 2 {
		id = h.submit(t, ctx, []string{"mem-1"}, msg, "").Tasks[0].TaskID
	}
	if len(h.cache) != 4 || intFromJSONMap(h.task(t, id).Input, "turn_count") != 2 {
		t.Fatal("unkeyed requests must both append without caching")
	}
	msg.SessionID = "s"
	h.now = h.now.Add(6 * time.Minute)
	clear(h.cache)
	if h.submit(t, ctx, []string{"mem-1"}, msg, "k").Tasks[0].TaskID == retryID {
		t.Fatal("expired batch reopened after cache loss")
	}
}

func TestMemoryAggregationFreezeLeaseRetryAndHandoff(t *testing.T) {
	t.Run("plan save failure writes nothing and retry keeps fixed source", func(t *testing.T) {
		cfg := config.DefaultMemoryIngestConfig()
		cfg.FlushTurns = 2
		h := setupAggHarness(t, cfg, dao.MemoryTypeFacts|dao.MemoryTypeRaw)
		ctx := h.ctx("user-1", "tenant-1")
		r1 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "q1", AgentResponse: "a1"}, "")
		r2 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "q2", AgentResponse: "a2"}, "")
		id := r1.Tasks[0].TaskID
		if r2.Tasks[0].TaskID != id || len(h.pub.messages) != 1 {
			t.Fatal("2-turn close mismatch")
		}
		origSource := h.task(t, id).SourceID

		if err := h.db.Exec("CREATE TRIGGER reject_plan BEFORE UPDATE ON memory_task WHEN OLD.state='collecting' AND NEW.state='preparing' BEGIN SELECT RAISE(ABORT,'no plan'); END").Error; err != nil {
			t.Fatal(err)
		}
		if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w1"); err == nil {
			t.Fatal("expected plan-save failure")
		}
		failed := h.task(t, id)
		if failed.State != entity.MemoryTaskStateCollecting || failed.AttemptCount != 1 || failed.NextRetryAt == nil || !failed.NextRetryAt.After(h.now) {
			t.Fatalf("failed plan task state = %+v", failed)
		}
		if h.store.insertCalls != 0 || len(h.store.sources) != 0 {
			t.Fatal("engine write happened before plan persisted")
		}

		// Attempted collecting row cannot be appended even if input were changed.
		okAppend, err := h.svc.memoryTaskDAO.AppendRawBatch(h.db, failed, h.now, h.now.Add(time.Minute))
		if err != nil || okAppend {
			t.Fatalf("attempted task appended: ok=%v err=%v", okAppend, err)
		}

		if err := h.db.Exec("DROP TRIGGER reject_plan").Error; err != nil {
			t.Fatal(err)
		}
		h.now = h.now.Add(10 * time.Minute) // past retry backoff
		if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w2"); err != nil {
			t.Fatal(err)
		}
		done := h.task(t, id)
		if done.State != entity.MemoryTaskStateCompleted || done.SourceID != origSource || done.Input["turns"] != nil {
			t.Fatalf("retried task = %+v", done)
		}
		if h.store.sources[fmt.Sprintf("mem-1_%d", origSource)] == nil {
			t.Fatal("fixed parent document id missing after retry")
		}
		extract := h.task(t, memoryExtractionTaskID(id))
		if extract.State != entity.MemoryTaskStatePending {
			t.Fatalf("facts task not independently pending: %+v", extract)
		}
		// Consolidation can proceed once facts finishes (collecting tasks never wedge consolidation).
		useEmptyMemoryExtraction(t)
		if _, err := h.svc.HandleSaveToMemoryTask(ctx, extract.TaskID, "facts"); err != nil {
			t.Fatal(err)
		}
		st, err := h.svc.memories.GetMemoryStatus(ctx, "mem-1")
		if err != nil || st["tasks"].(map[string]any)["outstanding"] != int64(0) {
			t.Fatalf("outstanding after raw+facts = %+v err=%v", st, err)
		}
	})

	t.Run("lease lost before freeze refuses plan save", func(t *testing.T) {
		cfg := config.DefaultMemoryIngestConfig()
		h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
		ctx := h.ctx("user-1", "tenant-1")
		id := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "q", AgentResponse: "a"}, "").Tasks[0].TaskID
		h.now = h.now.Add(6 * time.Minute)
		claim, ok, err := h.svc.memoryTaskDAO.Claim(ctx, h.db, id, "owner1", h.now, time.Minute, 10)
		if err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		// Expire owner1's lease; owner1 can no longer persist plan.
		if err := h.db.Model(&entity.MemoryTask{}).Where("task_id = ?", id).Update("lease_expires_at", h.now.Add(-time.Second)).Error; err != nil {
			t.Fatal(err)
		}
		if err := h.svc.freezeRawBatch(ctx, claim.MemoryTask, "owner1"); err == nil {
			t.Fatal("expired lease froze batch")
		}
		if h.task(t, id).State != entity.MemoryTaskStateCollecting || h.store.insertCalls != 0 {
			t.Fatal("failed lease guard mutated state or wrote engine")
		}
	})
}

func TestMemoryAggregationDirectWrite(t *testing.T) {
	for _, direct := range []bool{true, false} {
		t.Run(fmt.Sprintf("aggregated=%t", direct), func(t *testing.T) {
			cfg := config.DefaultMemoryIngestConfig()
			h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
			ctx := h.ctx("user-1", "tenant-1")
			coll := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: "c1", AgentResponse: "a"}, "ck")
			before := h.task(t, coll.Tasks[0].TaskID)
			h.pub.messages = nil

			if !direct {
				h.svc.memories.config.Ingest.FlushTurns = 1
			}
			msg := MemoryMessage{AgentID: "a", SessionID: "s", Aggregated: direct, Turns: []MemoryTurn{
				{UserInput: "t2", AgentResponse: "2", CreatedAt: "2026-12-30 11:00:00"},
				{UserInput: "t1", AgentResponse: "1", CreatedAt: "2026-12-30 09:00:00"},
			}}
			res := h.submit(t, ctx, []string{"mem-1"}, msg, "direct-k")
			if len(res.Tasks) != 1 || res.Tasks[0].State != entity.MemoryTaskStatePreparing {
				t.Fatalf("aggregated=true submission = %+v", res.Tasks)
			}
			did := res.Tasks[0].TaskID
			if did == coll.Tasks[0].TaskID || len(h.pub.messages) != 1 {
				t.Fatalf("direct write did not get own task/wakeup: %+v pubs=%d", res.Tasks, len(h.pub.messages))
			}
			write, err := decodeMemoryRawWrite(h.task(t, did))
			if err != nil || write.Message.Turns[0].UserInput != "t2" || write.Message.Turns[1].UserInput != "t1" {
				t.Fatalf("direct write reordered input: %+v %v", write, err)
			}
			after := h.task(t, coll.Tasks[0].TaskID)
			if intFromJSONMap(after.Input, "turn_count") != 1 || !after.NextRetryAt.Equal(*before.NextRetryAt) {
				t.Fatal("pre-aggregated direct write disturbed collecting batch")
			}
			// Replay same key & body returns same deterministic task; different body conflicts.
			replay := h.submit(t, ctx, []string{"mem-1"}, msg, "direct-k")
			if replay.Tasks[0].TaskID != did {
				t.Fatal("direct deterministic idempotency lost")
			}
			msg.Turns[0].UserInput = "changed"
			changed := h.submit(t, ctx, []string{"mem-1"}, msg, "direct-k")
			if !changed.Conflict {
				t.Fatal("direct changed body did not conflict")
			}
			if _, err := h.svc.HandleSaveToMemoryTask(ctx, did, "w"); err != nil {
				t.Fatal(err)
			}
			done := h.task(t, did)
			if done.State != entity.MemoryTaskStateCompleted || len(done.Input) != 1 || done.Input["request_hash"] == nil {
				t.Fatalf("direct completed input must retain only request_hash: %+v", done.Input)
			}
			msg.Turns[0].UserInput = "t2"
			afterDone := h.submit(t, ctx, []string{"mem-1"}, msg, "direct-k")
			if afterDone.Tasks[0].TaskID != did || afterDone.Tasks[0].State != entity.MemoryTaskStateCompleted {
				t.Fatalf("completed direct replay failed: %+v", afterDone.Tasks)
			}
		})
	}
}

func TestMemoryAggregationPartialWriteRetryFixedIDs(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 2
	cfg.WriteTranscript = true
	cfg.TranscriptWindowChars = 80
	h := setupAggHarness(t, cfg, dao.MemoryTypeFacts|dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")
	long := strings.Repeat("这是一段需要切分多个 transcript 分块的长文本🙂", 6)
	id := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: long + "一", AgentResponse: long}, "").Tasks[0].TaskID
	h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: long + "二", AgentResponse: long}, "")
	before := h.task(t, id)
	if before.SourceID <= 0 || intFromJSONMap(before.Input, "turn_count") != 2 {
		t.Fatalf("unexpected pre-freeze batch: %+v", before)
	}
	// Run one worker to persist plan, or inject partial failure on its first engine write.
	h.store.partialFailOne = true
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w1"); err == nil {
		t.Fatal("expected partial write failure")
	}
	mid := h.task(t, id)
	if mid.State != entity.MemoryTaskStatePreparing {
		t.Fatalf("plan should be persisted in preparing after partial write: %s", mid.State)
	}
	midWrite, err := decodeMemoryRawWrite(mid)
	if err != nil {
		t.Fatal(err)
	}
	plannedDocs, err := h.svc.plannedRawDocuments("mem-1", midWrite)
	if err != nil || len(plannedDocs) < 2 {
		t.Fatalf("expected multi-doc plan: %d %v", len(plannedDocs), err)
	}
	if len(h.store.sources) == 0 {
		t.Fatal("expected partial rows to have reached engine")
	}
	// A frozen preparing batch cannot accept more turns.
	okAppend, err := h.svc.memoryTaskDAO.AppendRawBatch(h.db, mid, h.now, h.now.Add(time.Minute))
	if err != nil || okAppend {
		t.Fatalf("preparing batch accepted append: %v %v", okAppend, err)
	}

	h.now = h.now.Add(10 * time.Minute)
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, id, "w2"); err != nil {
		t.Fatal(err)
	}
	done := h.task(t, id)
	if done.State != entity.MemoryTaskStateCompleted || done.SourceID != before.SourceID || done.Input["turns"] != nil || done.Input["source_plan"] != nil {
		t.Fatalf("completed aggregated task = %+v", done)
	}
	for _, doc := range plannedDocs {
		if h.store.sources[memoryStringParam(doc.Row["id"])] == nil {
			t.Fatalf("planned fixed document id %v missing after retry", doc.Row["id"])
		}
	}
	if len(h.store.sources) != len(plannedDocs) {
		t.Fatalf("engine rows = %d, planned fixed docs = %d (unexpected extra or duplicate docs)", len(h.store.sources), len(plannedDocs))
	}
	restored, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", done.SourceID)
	if err != nil || len(restored.Turns) != 2 || restored.Turns[0].UserInput != long+"一" || restored.Turns[1].UserInput != long+"二" {
		t.Fatalf("restored turns after partial retry = %d, %v", len(restored.Turns), err)
	}
	// Independent facts extraction task exists and is pending.
	if ext := h.task(t, memoryExtractionTaskID(id)); ext.State != entity.MemoryTaskStatePending || ext.SourceID != done.SourceID {
		t.Fatalf("facts extract task not independently handed off: %+v", ext)
	}
}

func TestMemoryAggregationExecutionRoundTrip(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 3
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")

	exec0 := []MemoryExecutionSection{{Kind: "read", Text: "甲🙂", Status: "success"}, {Kind: "read", Text: "乙", Status: "success"}, {Kind: "edit", Text: "改1", Status: "failed"}, {Kind: "read", Text: "丙", Status: "interrupted"}}
	exec2 := []MemoryExecutionSection{{Kind: "bash", Text: "go test ./..."}}
	// Turn 0 latest time so stable sort puts turn 1 first, then turn 0, then turn 2.
	r1 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", Turns: []MemoryTurn{
		{UserInput: "turn0-q", AgentResponse: "turn0-a", OriginalConversationAt: "2026-12-30T10:02:00+08:00", Execution: exec0},
	}}, "")
	r2 := h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", Turns: []MemoryTurn{
		{UserInput: "turn1-q-noexec", AgentResponse: "turn1-a", OriginalConversationAt: "2026-12-30T10:01:00+08:00"},
	}}, "")
	if r1.Tasks[0].TaskID != r2.Tasks[0].TaskID || len(h.pub.messages) != 0 {
		t.Fatal("expected unclosed 2-turn collecting batch")
	}
	// Third request closes batch and includes another execution turn with later time.
	h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", Turns: []MemoryTurn{
		{UserInput: "turn2-q", AgentResponse: "turn2-a", OriginalConversationAt: "2026-12-30T10:03:00+08:00", Execution: exec2},
	}}, "")

	// Inject one transient engine failure after plan freeze to verify retry restores Execution.
	h.store.failWrites = 1
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, r1.Tasks[0].TaskID, "w1"); err == nil {
		t.Fatal("expected first write attempt to fail")
	}
	mid := h.task(t, r1.Tasks[0].TaskID)
	if mid.State != entity.MemoryTaskStatePreparing {
		t.Fatalf("expected preparing after frozen plan: %s", mid.State)
	}
	h.now = h.now.Add(time.Minute)
	if _, err := h.svc.HandleSaveToMemoryTask(ctx, r1.Tasks[0].TaskID, "w2"); err != nil {
		t.Fatal(err)
	}

	done := h.task(t, r1.Tasks[0].TaskID)
	row := h.store.sources[fmt.Sprintf("mem-1_%d", done.SourceID)]
	content := memoryStringParam(row["content"])
	meta := memoryRawMetaString(row["meta"])
	var envelope struct {
		Turns [][]json.RawMessage `json:"turns"`
	}
	if err := json.Unmarshal([]byte(meta), &envelope); err != nil || len(envelope.Turns) != 3 {
		t.Fatalf("meta turns: %v %s", err, meta)
	}
	// Sorted order: turn1 (no exec, 5 cols), turn0 (exec, 6 cols), turn2 (exec, 6 cols).
	if len(envelope.Turns[0]) != 5 || len(envelope.Turns[1]) != 6 || len(envelope.Turns[2]) != 6 {
		t.Fatalf("meta column counts = [%d %d %d], want [5 6 6]", len(envelope.Turns[0]), len(envelope.Turns[1]), len(envelope.Turns[2]))
	}
	restored, err := h.svc.memories.readRawMemoryMessage(ctx, "tenant-1", "mem-1", done.SourceID)
	if err != nil || len(restored.Turns) != 3 {
		t.Fatalf("read raw: %v", err)
	}
	wantExec := [][]MemoryExecutionSection{nil, exec0, {{Kind: "bash", Text: "go test ./...", Status: "unknown"}}}
	for i := range wantExec {
		if !slices.Equal(restored.Turns[i].Execution, wantExec[i]) {
			t.Fatalf("turn %d execution = %+v, want %+v", i, restored.Turns[i].Execution, wantExec[i])
		}
	}
	if renderMemoryRawContent(restored.Turns).Content != content {
		t.Fatal("round-trip render differs from stored raw content")
	}
}

func TestMemoryAnswerSnippetWithExecutionBlocksUsesDialogueOffsets(t *testing.T) {
	turns := []MemoryTurn{
		{UserInput: "第一问", AgentResponse: "第一答", CreatedAt: "2026-03-01 10:00:00", Execution: []MemoryExecutionSection{
			{Kind: "read", Text: "EXEC_SECRET_LEAK_MARKER " + strings.Repeat("执", 150), Status: "failed"},
			{Kind: "read", Text: "EXEC_SECRET_LEAK_MARKER " + strings.Repeat("执", 150), Status: "failed"},
			{Kind: "read", Text: "EXEC_SECRET_LEAK_MARKER 第三段不同长度", Status: "interrupted"},
		}},
		{UserInput: "第二问独特标记🙂", AgentResponse: "第二答独特结果", CreatedAt: "2026-03-01 10:01:00"},
		{UserInput: "第三问", AgentResponse: "第三答", CreatedAt: "2026-03-01 10:02:00"},
	}
	rendered := renderMemoryRawContent(turns)
	ref := time.Date(2026, 3, 1, 10, 2, 0, 0, time.Local)
	meta, err := encodeMemoryRawMeta(rendered.Turns, ref, "")
	if err != nil {
		t.Fatal(err)
	}
	row := buildRawMessageFromRendered(1001, "mem", MemoryMessage{AgentID: "agent", UserID: "user", SessionID: "s", Turns: turns}, rendered, meta, "2026-03-01 10:02:00")

	engine := memoryAnswerChunkEngine{getChunk: func(_ context.Context, _, id string, _ []string) (interface{}, error) {
		if id == "mem_1001" {
			return row, nil
		}
		return nil, nil
	}}
	validity, err := parseMemoryValidityFilter(map[string]interface{}{"as_of": "2026-03-05 00:00:00"})
	if err != nil {
		t.Fatal(err)
	}
	svc := NewMemoryService(nil, engine)
	lookup := svc.memoryAnswerSnippetLookup(t.Context(), &entity.Memory{ID: "mem", TenantID: "tenant"}, map[string]interface{}{"user_id": "user"}, validity)

	factsConversation := renderTranscript(turns)
	units := component.BuildMemoryTranscriptUnits(factsConversation, toComponentTranscriptTurns(turns))
	windows := component.SplitConversationWindows(factsConversation, units, component.MemoryWindowOptions{WindowTurns: 1})
	sources := component.BuildMemoryWindowSources("task", factsConversation, units, windows)
	if len(sources) != len(turns) {
		t.Fatalf("sources = %d, want %d", len(sources), len(turns))
	}
	for i, source := range sources {
		want := memoryAnswerSliceSnippet(factsConversation, source.StartByte, source.EndByte)
		got := lookup(MemoryAnswerReference{SourceID: "1001", Sources: []memoryFactSource{{RawMessageID: "1001", StartByte: source.StartByte, EndByte: source.EndByte}}})
		if got != want || strings.Contains(got, "EXEC_SECRET_LEAK_MARKER") {
			t.Fatalf("turn %d snippet = %q, want %q", i, got, want)
		}
	}
	// Negative control: slicing raw content directly at turn 1 offsets cuts into turn 0's execution text.
	turn1Src := sources[1]
	naive := memoryAnswerSliceSnippet(rendered.Content, turn1Src.StartByte, turn1Src.EndByte)
	wantTurn1 := memoryAnswerSliceSnippet(factsConversation, turn1Src.StartByte, turn1Src.EndByte)
	if naive == wantTurn1 {
		t.Fatalf("negative control failed: raw slice %q unexpectedly matched %q", naive, wantTurn1)
	}
}

func TestMemoryAggregationDirectHashMatchesBaseline(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")
	// Baseline four-field turn struct without Execution (byte-identical JSON for non-execution turns).
	type baselineTurn struct {
		UserInput              string
		AgentResponse          string
		CreatedAt              string
		OriginalConversationAt string
	}
	msg := MemoryMessage{AgentID: "a", SessionID: "s", UserID: "u", Aggregated: true, UserInput: "问题🙂", AgentResponse: "答复"}
	baselineFields := []any{msg.UserID, msg.AgentID, msg.SessionID, []baselineTurn{{UserInput: msg.UserInput, AgentResponse: msg.AgentResponse}}}
	payload, err := json.Marshal(baselineFields)
	if err != nil {
		t.Fatal(err)
	}
	wantHash := fmt.Sprintf("%x", sha256.Sum256(payload))
	res := h.submit(t, ctx, []string{"mem-1"}, msg, "baseline-key")
	id := res.Tasks[0].TaskID
	wantID := fmt.Sprintf("%x", sha256.Sum256([]byte("memory-write-v1|tenant-1|user-1|baseline-key|mem-1")))[:32]
	if id != wantID || h.task(t, id).Input["request_hash"] != wantHash {
		t.Fatalf("direct id/hash changed from baseline: id=%s want %s hash=%v want %s", id, wantID, h.task(t, id).Input["request_hash"], wantHash)
	}
}

func TestMemoryExecutionStatusOnlyConflictAndDefaults(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(fmt.Sprintf("aggregated=%t", direct), func(t *testing.T) {
			h := setupAggHarness(t, config.DefaultMemoryIngestConfig(), dao.MemoryTypeRaw)
			submit := func(status string) *QueueSaveResult {
				turn := MemoryTurn{UserInput: "q", AgentResponse: "a", Execution: []MemoryExecutionSection{{Kind: "read", Text: "ls", Status: status}}}
				return h.submit(t, h.ctx("user-1", "tenant-1"), []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", Aggregated: direct, Turns: []MemoryTurn{turn}}, "key")
			}
			id := submit("").Tasks[0].TaskID
			if retry := submit("unknown"); retry.Conflict || retry.Tasks[0].TaskID != id {
				t.Fatal("omitted status should equal unknown")
			}
			if r := submit("failed"); !r.Conflict || len(r.Tasks) != 0 || len(r.Failed) != 1 {
				t.Fatalf("missing status conflict: %+v", r)
			}
			if len(decodeMemoryTurnsFromInput(h.task(t, id).Input["turns"])) != 1 {
				t.Fatal("retry changed stored turns")
			}
		})
	}
}

func TestMemoryAggregationIncrementalCharCountExactness(t *testing.T) {
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 100
	h := setupAggHarness(t, cfg, dao.MemoryTypeRaw)
	ctx := h.ctx("user-1", "tenant-1")
	batches := []MemoryMessage{
		{AgentID: "a", SessionID: "inc-s", UserID: "u", Turns: []MemoryTurn{
			{UserInput: "首问🙂", AgentResponse: "答\r\n换行", OriginalConversationAt: "2026-12-30T09:00:00-05:00",
				Execution: []MemoryExecutionSection{{Kind: "read", Text: "文件A🙂"}, {Kind: "read", Text: "文件B"}, {Kind: "bash", Text: "ls -la"}}},
		}},
		{AgentID: "a", SessionID: "inc-s", UserID: "u", Turns: []MemoryTurn{
			{UserInput: "次问无显式时间", AgentResponse: ""},
			{UserInput: "带\n换行与Unicodeé", AgentResponse: "🙂🙂🙂", CreatedAt: "2026-12-30 22:30:00", OriginalConversationAt: "2026-12-30T22:30:00+08:00"},
		}},
		{AgentID: "a", SessionID: "inc-s", UserID: "u", UserInput: "单轮短追加", AgentResponse: "ok"},
	}
	var all []MemoryTurn
	for _, msg := range batches {
		for _, turn := range msg.turns() {
			turn.CreatedAt = h.now.Format(memoryTimeLayout)
			all = append(all, turn)
		}
	}
	h.svc.memories.config.Ingest.FlushChars = utf8.RuneCountInString(renderMemoryRawContent(all).Content)
	var batchID string
	for i, msg := range batches {
		res := h.submit(t, ctx, []string{"mem-1"}, msg, fmt.Sprintf("inc-k%d", i))
		if i == 0 {
			batchID = res.Tasks[0].TaskID
		} else if res.Tasks[0].TaskID != batchID {
			t.Fatalf("batch %d opened new task instead of appending", i)
		}
		task := h.task(t, batchID)
		turns := decodeMemoryTurnsFromInput(task.Input[memoryRawInputTurns])
		closed := i == len(batches)-1
		if task.NextRetryAt.After(h.now) == closed || len(h.pub.messages) > 1 || (len(h.pub.messages) == 1) != closed {
			t.Fatalf("unexpected seal at append %d", i)
		}
		fullRunes := utf8.RuneCountInString(renderMemoryRawContent(turns).Content)
		if got := intFromJSONMap(task.Input, memoryRawInputCharCount); got != fullRunes || intFromJSONMap(task.Input, memoryRawInputTurnCount) != len(turns) {
			t.Fatalf("after append %d: incremental char_count=%d full render=%d turns=%d", i, got, fullRunes, len(turns))
		}
	}
}
