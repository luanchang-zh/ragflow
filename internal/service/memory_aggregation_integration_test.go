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

//go:build integration

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine/kvrocks"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	"ragflow/internal/ingestion/component"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
	"ragflow/internal/testutil"
)

func runRowLockAggregationConcurrency(t *testing.T, db *gorm.DB) {
	t.Helper()
	cfg := config.DefaultMemoryIngestConfig()
	cfg.FlushTurns = 200 // keep threshold close out of this mutual-exclusion test
	cfg.FlushChars = 10_000_000
	if err := db.AutoMigrate(&entity.Memory{}, &entity.User{}, &entity.Task{}, &entity.MemoryTask{}, &entity.MemoryConsolidation{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.Memory{
		ID: "m-lock", Name: "lock", UserID: "user-1", TenantID: "tenant-1", MemoryType: dao.MemoryTypeRaw,
		StorageType: "table", EmbdID: "emb", LLMID: "llm", Permissions: "me", ForgettingPolicy: "FIFO",
	}).Error; err != nil {
		t.Fatal(err)
	}
	ctx := permission.WithIdentity(context.Background(), "user-1", "tenant-1")
	ms := NewMemoryService(db, newAggTestDocEngine(), WithMemoryConfig(config.MemoryConfig{Ingest: cfg}))
	worker := NewMemoryMessageService(ms)
	submit := func(msg MemoryMessage, key string) (*QueueSaveResult, string, error) {
		return ms.AddMessage(ctx, []string{"m-lock"}, msg, key)
	}

	checkConcurrentAggregation(t, db, ms, ctx, "m-lock")
	// Race Claim against appends right at the deadline: every append that reports 202 on the batch must persist.
	raceRes, _, err := submit(MemoryMessage{AgentID: "rc", SessionID: "rcs", UserID: "end-user", UserInput: "seed", AgentResponse: "s"}, "")
	if err != nil {
		t.Fatal(err)
	}
	raceID := raceRes.Tasks[0].TaskID
	deadlineAt := time.Now().Add(30 * time.Millisecond)
	if err := db.Model(&entity.MemoryTask{}).Where("task_id = ?", raceID).Update("next_retry_at", deadlineAt).Error; err != nil {
		t.Fatal(err)
	}
	claimed := make(chan error, 1)
	go func() {
		time.Sleep(time.Until(deadlineAt))
		_, _, err := worker.memoryTaskDAO.Claim(ctx, db, raceID, "racer", time.Now(), time.Minute, 10)
		claimed <- err
	}()
	results := runConcurrentSubmits(t, 12, func(i int) (*QueueSaveResult, string, error) {
		return submit(MemoryMessage{AgentID: "rc", SessionID: "rcs", UserID: "end-user", UserInput: fmt.Sprintf("race-turn-%d", i), AgentResponse: "r"}, "")
	})
	if err := <-claimed; err != nil {
		t.Fatal(err)
	}
	var acceptedTurns []string
	for i, r := range results {
		if r.Tasks[0].TaskID == raceID {
			acceptedTurns = append(acceptedTurns, fmt.Sprintf("race-turn-%d", i))
		}
	}
	finalRace := mustGetAggTask(t, db, raceID)
	raceTurns := decodeMemoryTurnsFromInput(finalRace.Input["turns"])
	persisted := map[string]bool{}
	for _, turn := range raceTurns {
		persisted[turn.UserInput] = true
	}
	for _, body := range acceptedTurns {
		if !persisted[body] {
			t.Fatalf("turn %q returned 202 on %s but is absent from persisted turns %+v", body, raceID, persisted)
		}
	}
	if len(acceptedTurns) == 0 {
		t.Fatal("deadline/claim race accepted zero pre-close appends; invariant would be vacuous")
	}
	t.Logf("row-lock deadline/renewal race summary: final attempt_count=%d (0 means concurrent appends renewed idle deadline past old claim), accepted appends on batch=%d, all verified present in persisted input", finalRace.AttemptCount, len(acceptedTurns))
}

func TestMemoryAggregationRowLockMySQL(t *testing.T) {
	runRowLockAggregationConcurrency(t, aggDisposableMySQL(t))
}

// TestMemoryAggregationRowLockVastbase runs against a real Vastbase B-mode metadata
// database (production lib/pq dialector, unmodified schema) when provided. Stock
// PostgreSQL is not a production metadata backend and fails baseline schema DDL
// (longtext / reserved `user` join); it is not asserted as passing here.
func TestMemoryAggregationRowLockVastbase(t *testing.T) {
	dsn := os.Getenv("RAGFLOW_TEST_VASTBASE_DSN")
	if dsn == "" {
		t.Skip("requires RAGFLOW_TEST_VASTBASE_DSN for a Vastbase B-mode metadata database")
	}
	db, err := gorm.Open(postgres.New(postgres.Config{DriverName: "postgres", DSN: dsn}), &gorm.Config{Logger: testutil.NewDBLogger(), TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	runRowLockAggregationConcurrency(t, db)
}

func aggTestKvrocks(t *testing.T) *kvrocks.Client {
	t.Helper()
	addr := os.Getenv("RAGFLOW_TEST_KVROCKS_ADDR")
	if addr == "" {
		t.Skip("requires RAGFLOW_TEST_KVROCKS_ADDR (host:port)")
	}
	host, portStr, ok := strings.Cut(addr, ":")
	if !ok {
		t.Fatalf("invalid host:port %q", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := kvrocks.Dial(t.Context(), config.KvrocksConfig{Host: host, Port: port, Password: os.Getenv("RAGFLOW_TEST_KVROCKS_PASSWORD")})
	if err != nil {
		t.Fatalf("dial Kvrocks %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = kv.GetClient().Close() })
	return kv
}

func TestMemoryAggregationKvrocksCacheReal(t *testing.T) {
	kv := aggTestKvrocks(t)
	h := setupAggHarness(t, config.DefaultMemoryIngestConfig(), dao.MemoryTypeRaw)
	h.svc.idempotencyCache, h.svc.kvrocksClient = kv, kv
	ctx := h.ctx("user-1", "tenant-1")
	key := newUUIDString()
	cacheKey := memoryIdemCachePrefix + memoryRequestID("tenant-1", "user-1", key, "mem-1")
	t.Cleanup(func() { kv.GetClient().Del(context.Background(), cacheKey) })
	submit := func(input string) *QueueSaveResult {
		return h.submit(t, ctx, []string{"mem-1"}, MemoryMessage{AgentID: "a", SessionID: "s", UserInput: input, AgentResponse: "a"}, key)
	}
	id := submit("q").Tasks[0].TaskID
	val, err := kv.Get(ctx, cacheKey)
	var entry map[string]string
	if err != nil || json.Unmarshal([]byte(val), &entry) != nil || len(entry) != 2 || entry["task_id"] != id || entry["request_hash"] == "" {
		t.Fatalf("unexpected cache entry %q: %v", val, err)
	}
	if ttl := kv.GetClient().TTL(ctx, cacheKey).Val(); ttl < 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("cache TTL %v", ttl)
	}
	// An unavailable cache still permits replay within the open batch.
	unavailable := aggTestKvrocks(t)
	_ = unavailable.GetClient().Close()
	h.svc.idempotencyCache = unavailable
	if retry := submit("q"); retry.Tasks[0].TaskID != id || intFromJSONMap(h.task(t, id).Input, "turn_count") != 1 {
		t.Fatal("cache outage duplicated an open turn")
	}
	// Once the deadline passes only the cache can identify this batch.
	h.now = h.now.Add(6 * time.Minute)
	h.svc.idempotencyCache = kv
	if submit("q").Tasks[0].TaskID != id || !submit("different").Conflict {
		t.Fatal("cross-batch replay or conflict failed")
	}
}

func TestMemoryAggregationRealEngineVisibility(t *testing.T) {
	for _, kind := range []string{"es", "infinity"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			store := memoryTestEngine(t, ctx, kind)
			// Real MySQL task metadata DB so task locks + real doc engine + real Kvrocks all participate.
			var db *gorm.DB
			if os.Getenv("RAGFLOW_TEST_MYSQL_DSN") != "" {
				db = aggDisposableMySQL(t)
			} else {
				var err error
				db, err = gorm.Open(sqlite.Open("file:agg_eng_"+strings.ToLower(newUUIDString())+"?mode=memory&cache=shared"), &gorm.Config{Logger: testutil.NewDBLogger()})
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, table := range []any{&entity.Memory{}, &entity.User{}, &entity.UserTenant{}, &entity.TenantModelProvider{}, &entity.TenantModelInstance{}, &entity.TenantModel{}, &entity.Task{}, &entity.MemoryTask{}, &entity.MemoryConsolidation{}} {
				if err := db.AutoMigrate(table); err != nil {
					t.Fatal(err)
				}
			}
			tenant := fmt.Sprintf("aggtenant%d", time.Now().UnixNano())
			joined := entity.TenantMembershipStatusJoined
			if err := db.Create(&entity.UserTenant{
				ID: newUUIDString(), UserID: tenant, TenantID: tenant, Role: "owner", Status: &joined,
			}).Error; err != nil {
				t.Fatal(err)
			}
			origGlobalDB := dao.DB
			dao.DB = db
			t.Cleanup(func() { dao.DB = origGlobalDB })
			kv := aggTestKvrocks(t)

			memID := "aggmem"
			if err := db.Create(&entity.Memory{
				ID: memID, Name: memID, UserID: tenant, TenantID: tenant, MemoryType: dao.MemoryTypeRaw,
				StorageType: "table", EmbdID: "recovery-embedding", LLMID: "llm", Permissions: "me", ForgettingPolicy: "FIFO",
			}).Error; err != nil {
				t.Fatal(err)
			}
			seedMemoryEmbedding(t, db, tenant)
			cfg := config.DefaultMemoryIngestConfig()
			cfg.FlushTurns = 5
			cfg.MaxBatchTurns = 4 // aggregated 5-turn batch exceeds single-request turn cap (4)
			cfg.WriteTranscript = true
			cfg.TranscriptWindowChars = 500

			index := MemoryIndexName(tenant)
			if err := store.CreateChunkStore(ctx, index, memID, 8, "", ""); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				_ = store.DropChunkStore(cctx, index, memID)
			})

			ms := NewMemoryService(db, store, WithMemoryConfig(config.MemoryConfig{Ingest: cfg}), WithMemoryKvrocks(kv))
			worker := NewMemoryMessageService(ms)
			pub := &recordingTaskPublisher{}
			worker.taskPublisher = pub
			worker.tierResolver = func(context.Context, string) (common.Tier, error) { return common.TierDefault, nil }

			auth := permission.WithIdentity(ctx, tenant, tenant)
			var taskID string
			turns := make([]MemoryTurn, 5)
			turns[0] = MemoryTurn{
				UserInput: "第一问", AgentResponse: "第一答",
				OriginalConversationAt: "2026-12-30T10:00:00+08:00",
				Execution:              []MemoryExecutionSection{{Kind: "read", Text: "AGG_EXEC_SECRET_DO_NOT_LEAK " + strings.Repeat("证", 100), Status: "success"}, {Kind: "read", Text: "AGG_EXEC_SECRET_DO_NOT_LEAK " + strings.Repeat("证", 100), Status: "success"}},
			}
			for i := 1; i < 5; i++ {
				turns[i] = MemoryTurn{UserInput: fmt.Sprintf("第%d问独特内容🙂", i+1), AgentResponse: fmt.Sprintf("第%d答确认结果", i+1), OriginalConversationAt: fmt.Sprintf("2026-12-30T10:0%d:00+08:00", i)}
			}

			for i, turn := range turns {
				res, _, err := ms.AddMessage(auth, []string{memID}, MemoryMessage{UserID: tenant, AgentID: "a", SessionID: "real-s", Turns: []MemoryTurn{turn}}, "")
				if err != nil || len(res.Tasks) != 1 || i > 0 && res.Tasks[0].TaskID != taskID {
					t.Fatalf("turn %d: %+v %v", i, res, err)
				}
				taskID = res.Tasks[0].TaskID
			}
			acceptedAt := time.Now()
			rawTypeFilter := map[string]interface{}{"message_type": []string{"raw"}, "memory_id": []string{memID}}
			pre, err := store.Search(ctx, &enginetypes.SearchRequest{IndexNames: []string{index}, Filter: rawTypeFilter, MatchExprs: []interface{}{}, Limit: 10})
			if err != nil || pre.Total != 0 {
				t.Fatalf("unsealed/collecting batch searchable before worker: %+v %v", pre, err)
			}
			if _, err := worker.HandleSaveToMemoryTask(ctx, taskID, "engine-w"); err != nil {
				t.Fatal(err)
			}

			deadline := time.Now().Add(20 * time.Second)
			visibleAt := time.Time{}

			for {
				count, err := ms.countMemoryRowsByType(ctx, &entity.Memory{ID: memID, TenantID: tenant}, "raw")
				if err == nil && count == 1 {
					visibleAt = time.Now()
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("aggregated raw did not become searchable on real engine within 20s: count=%d err=%v state=%s", count, err, mustGetAggTask(t, db, taskID).State)
				}
				time.Sleep(100 * time.Millisecond)
			}
			done := mustGetAggTask(t, db, taskID)
			restored, err := ms.readRawMemoryMessage(ctx, tenant, memID, done.SourceID)
			if err != nil || len(restored.Turns) != 5 {
				t.Fatalf("readRawMemoryMessage from real engine: turns=%d err=%v", len(restored.Turns), err)
			}
			if !strings.Contains(renderMemoryRawContent(restored.Turns).Content, "AGG_EXEC_SECRET_DO_NOT_LEAK") || !slices.Equal(restored.Turns[0].Execution, turns[0].Execution) {
				t.Fatalf("execution sections not preserved in real engine raw row: %+v", restored.Turns[0])
			}
			if done.Input["turns"] != nil || done.Input["request_hash"] != nil {
				t.Fatalf("aggregated completed task did not release input: %v", done.Input)
			}

			// /answer snippet lookup against real engine GetChunk for turns after execution block.
			factsConv := renderTranscript(restored.Turns)
			units := component.BuildMemoryTranscriptUnits(factsConv, toComponentTranscriptTurns(restored.Turns))
			windows := component.SplitConversationWindows(factsConv, units, component.MemoryWindowOptions{WindowTurns: 1})
			sources := component.BuildMemoryWindowSources(done.TaskID, factsConv, units, windows)
			validity, err := parseMemoryValidityFilter(map[string]interface{}{"as_of": "2027-12-30 00:00:00"})
			if err != nil {
				t.Fatal(err)
			}
			lookup := ms.memoryAnswerSnippetLookup(ctx, &entity.Memory{ID: memID, TenantID: tenant}, map[string]interface{}{}, validity)
			rawIDStr := fmt.Sprint(done.SourceID)
			for i, src := range sources {
				got := lookup(MemoryAnswerReference{SourceID: rawIDStr, Sources: []memoryFactSource{{RawMessageID: rawIDStr, StartByte: src.StartByte, EndByte: src.EndByte}}})
				want := memoryAnswerSliceSnippet(factsConv, src.StartByte, src.EndByte)
				if got == "" || got != want || strings.Contains(got, "AGG_EXEC_SECRET_DO_NOT_LEAK") {
					t.Fatalf("real engine /answer snippet turn %d = %q, want %q", i, got, want)
				}
			}

			// Idle-deadline recovery via Reconciler on real Kvrocks/counter + real engine:
			// Use real wall clock so ReconcileMemoryTasks uses memoryNow consistently.
			idleRes, _, err := ms.AddMessage(auth, []string{memID}, MemoryMessage{UserID: tenant, AgentID: "a", SessionID: "idle-s", UserInput: "只有一轮的空闲批次", AgentResponse: "等待到期"}, "idle-key")
			if err != nil {
				t.Fatal(err)
			}
			idleID := idleRes.Tasks[0].TaskID
			// Not due yet: HandleSaveToMemoryTask must leave it collecting.
			if disp, err := worker.HandleSaveToMemoryTask(ctx, idleID, "too-early"); err != nil || disp != MemoryTaskLeaveUnsettled {
				t.Fatalf("unexpired idle batch claimed: %v %v", disp, err)
			}
			// Simulate elapsed idle time for scheduler functions (next_retry_at stored in DB is advanced via SQL to now-1s).
			if err := db.Model(&entity.MemoryTask{}).Where("task_id = ?", idleID).Update("next_retry_at", time.Now().Add(-time.Second)).Error; err != nil {
				t.Fatal(err)
			}
			pubsBefore := len(pub.messages)
			if err := worker.ReconcileMemoryTasks(ctx, 100); err != nil {
				t.Fatal(err)
			}
			if len(pub.messages) != pubsBefore+1 || pub.messages[len(pub.messages)-1].TaskID != idleID {
				t.Fatalf("reconciler did not wake due idle batch: %+v", pub.messages)
			}
			idleStart := time.Now()
			if _, err := worker.HandleSaveToMemoryTask(ctx, idleID, "idle-w"); err != nil {
				t.Fatal(err)
			}
			t.Logf("real-engine (%s) metrics: 5-turn merged batch (exceeding single-request cap %d turns) write=1 parent raw + transcript chunks; acceptance-to-searchable latency=%v; reconciler-woken idle batch worker+write latency=%v",
				kind, cfg.MaxBatchTurns, visibleAt.Sub(acceptedAt).Round(time.Millisecond), time.Since(idleStart).Round(time.Millisecond))
		})
	}
}
