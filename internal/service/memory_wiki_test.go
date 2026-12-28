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
	"strings"
	"testing"
	"time"

	"ragflow/internal/dao"
	"ragflow/internal/entity"
	kccommon "ragflow/internal/ingestion/component/knowledge_compiler/common"
	memorypkg "ragflow/internal/memory"
)

type memoryWikiScriptChat struct {
	requests []kccommon.ChatRequest
	reply    func(kccommon.ChatRequest) (string, error)
}

func (c *memoryWikiScriptChat) Chat(_ context.Context, req kccommon.ChatRequest) (*kccommon.ChatResponse, error) {
	c.requests = append(c.requests, req)
	content, err := c.reply(req)
	if err != nil {
		return nil, err
	}
	return &kccommon.ChatResponse{Content: content}, nil
}

type memoryWikiTestEmbedder struct {
	calls int
	texts []string
}

func (e *memoryWikiTestEmbedder) Dimensions() int { return 16 }

func (e *memoryWikiTestEmbedder) Encode(_ context.Context, texts []string) ([][]float32, error) {
	e.calls++
	e.texts = append(e.texts, texts...)
	out := make([][]float32, len(texts))
	for i, text := range texts {
		sum := sha256.Sum256([]byte(text))
		vec := make([]float32, e.Dimensions())
		for j := range vec {
			vec[j] = float32(sum[j%len(sum)])/255.0 - 0.5
		}
		out[i] = vec
	}
	return out, nil
}

type panicMemoryWikiStore struct{}

func (panicMemoryWikiStore) FindSimilarPages(context.Context, string, string, []float32, int) ([]kccommon.WikiPageCandidate, error) {
	panic("memory wiki must not query dataset Wiki pages")
}

func (panicMemoryWikiStore) GetPageBySlug(context.Context, string, string, string) (*kccommon.WikiPageCandidate, error) {
	panic("memory wiki must not query dataset Wiki pages")
}

func (panicMemoryWikiStore) GetWikiMapVersions(context.Context, string, string, []string) (map[string][]byte, error) {
	panic("memory wiki must not read dataset MAP versions")
}

func (panicMemoryWikiStore) PutWikiMapVersions(context.Context, []kccommon.WikiMapVersion) error {
	panic("memory wiki must not write dataset MAP versions")
}

func (panicMemoryWikiStore) TopKHistory(context.Context, string, string, string, []float32, int, float64) ([]kccommon.HistoricalHit, error) {
	panic("memory wiki must not query dataset historical KNN")
}

type memoryWikiHTTPError struct{ status int }

func (e memoryWikiHTTPError) Error() string   { return fmt.Sprintf("upstream HTTP %d", e.status) }
func (e memoryWikiHTTPError) HTTPStatus() int { return e.status }

func memoryWikiChatChunkIDs(prompt string) []string {
	var ids []string
	for _, part := range strings.Split(prompt, "[CHUNK_ID ")[1:] {
		if idx := strings.Index(part, "]"); idx > 0 {
			ids = append(ids, strings.TrimSpace(part[:idx]))
		}
	}
	return ids
}

func memoryWikiChunkContaining(prompt, needle string) string {
	for _, part := range strings.Split(prompt, "[CHUNK_ID ")[1:] {
		idx := strings.Index(part, "]")
		if idx <= 0 {
			continue
		}
		id := strings.TrimSpace(part[:idx])
		if strings.Contains(part[idx+1:], needle) {
			return id
		}
	}
	return ""
}

func memoryWikiMainReply(req kccommon.ChatRequest) (string, error) {
	switch {
	case strings.Contains(req.SystemPrompt, "knowledge extraction engine"):
		ids := memoryWikiChatChunkIDs(req.UserPrompt)
		if len(ids) == 0 {
			return "", fmt.Errorf("map prompt carried no chunk id")
		}
		sourceID := memoryWikiChunkContaining(req.UserPrompt, "选第二个")
		if sourceID == "" {
			sourceID = ids[0]
		}
		payload := map[string]any{
			"entities": []any{
				map[string]any{"name": "松林馆", "type": "place", "aliases": []string{}, "source_chunk_id": sourceID},
			},
			"concepts": []any{},
			"claims": []any{
				map[string]any{
					"statement":       "用户选择第二个候选场地松林馆，计划周六举办春季摄影展，预算两万元；周六预订结果尚未确认。",
					"subject":         "松林馆",
					"confidence":      "explicit",
					"source_chunk_id": sourceID,
				},
			},
			"relations": []any{},
			"topics": []any{
				map[string]any{"path": "春季摄影展/场地", "description": "春季摄影展的场地选择与预订进展", "source_chunk_id": sourceID},
			},
		}
		encoded, _ := json.Marshal(payload)
		return string(encoded), nil
	case strings.Contains(req.SystemPrompt, "knowledge compilation planner"):
		return `{"pages":[{"title":"春季摄影展","page_type":"topic","topic":"春季摄影展/场地","entity_names":["松林馆"]}]}`, nil
	case strings.Contains(req.SystemPrompt, "enterprise knowledge compilation writer"):
		return "# 春季摄影展\n\n## 当前结论\n用户计划周六举办春季摄影展，预算 20,000 元，并选择第二个候选场地**松林馆**。预订结果尚未确认。\n\n## 待确认事项\n- 周六松林馆的预订仍待确认，尚无成功回执。\n", nil
	default:
		return `{}`, nil
	}
}

func memoryWikiEmptyReply(req kccommon.ChatRequest) (string, error) {
	if strings.Contains(req.SystemPrompt, "knowledge extraction engine") {
		return `{"entities":[],"concepts":[],"claims":[],"relations":[],"topics":[]}`, nil
	}
	return `{}`, nil
}

func saveWikiTestCapture(t *testing.T, svc *MemoryService, ctx context.Context, memoryID, host, sessionID, key string, messages ...memorypkg.Turn) string {
	t.Helper()
	receipt, err := svc.SaveMemoryCapture(ctx, memoryID, &memorypkg.CaptureRequest{
		IdempotencyKey: key,
		Host:           host,
		AgentID:        host + "-agent",
		SessionID:      sessionID,
		Messages:       messages,
	})
	if err != nil {
		t.Fatalf("SaveMemoryCapture(%s/%s/%s): %+v", memoryID, host, sessionID, err)
	}
	return receipt.ID
}

func wikiTestTurn(user, agent, at string) memorypkg.Turn {
	return memorypkg.Turn{UserInput: user, AgentResponse: agent, ConversationAt: at}
}

func newWikiTestTurn(rawID string, rawNum int64, turnIndex int, at time.Time, user, agent string) memoryWikiTurn {
	display := at.Format("2006-01-02T15:04:05+08:00")
	turn := memoryWikiTurn{
		Raw: memoryWikiRawRecord{
			RawID:    rawID,
			RawIDNum: rawNum,
			Message: MemoryMessage{
				Origin:    memorypkg.OriginHook,
				Host:      memorypkg.HostDSH,
				SessionID: "session-test",
				AgentID:   "agent",
			},
			ValidAt:     at.Format("2006-01-02 15:04:05"),
			ValidAtTime: at,
			HasValid:    true,
		},
		TurnIndex: turnIndex,
		Original: MemoryTurn{
			UserInput: user, AgentResponse: agent,
			CreatedAt: at.Format("2006-01-02 15:04:05"), OriginalConversationAt: at.Format(time.RFC3339),
		},
		At:             at,
		HasTime:        true,
		ConversationAt: display,
	}
	turn.Text, turn.ExcludedSelf = memoryWikiRenderTurn(turn)
	return turn
}

func TestMemoryWikiTemplateAndLegacyTypeSelectionStaySeparate(t *testing.T) {
	template, err := builtinMemoryTemplate(memoryWikiTemplateID)
	if err != nil {
		t.Fatalf("builtinMemoryTemplate(memory_wiki): %v", err)
	}
	if template.ID != "memory_wiki" || template.Kind != "wiki" {
		t.Fatalf("memory_wiki template = %+v, want id memory_wiki kind wiki", template)
	}
	if template.Config["mode"] != "topic" || template.Config["kind"] != "wiki" || template.Config["allow_zero_pages"] != true {
		t.Fatalf("memory_wiki config = %#v, want kind=wiki mode=topic allow_zero_pages=true", template.Config)
	}
	if got := resolveMemoryCompileKinds(nil); len(got) != 1 || got[0] != "memory_facts" {
		t.Fatalf("omitted memory_type compile kinds = %#v, want only memory_facts", got)
	}
	if got := resolveMemoryCompileKinds([]string{"raw"}); len(got) != 0 {
		t.Fatalf("raw-only compile kinds = %#v, want none", got)
	}
	if got := resolveMemoryCompileKinds([]string{"memory_facts"}); len(got) != 1 || got[0] != "memory_facts" {
		t.Fatalf("facts compile kinds = %#v", got)
	}
	if got := resolveMemoryCompileKinds([]string{"memory_wiki"}); len(got) != 0 {
		t.Fatalf("memory_wiki must not be selected by legacy compile kinds: %#v", got)
	}
	for _, kind := range MemoryCompileKinds {
		if kind == memoryWikiTemplateID {
			t.Fatalf("MemoryCompileKinds must not register %s in Phase 1", memoryWikiTemplateID)
		}
	}
	if _, exists := dao.MemoryTypeMap[memoryWikiTemplateID]; exists {
		t.Fatal("memory_wiki must not be exposed as an external memory_type in Phase 1")
	}
}

func TestMemoryWikiFactsPathRejectsWikiTemplate(t *testing.T) {
	svc := NewMemoryMessageService(nil)
	mem := &CreateMemoryResponse{Memory: entity.Memory{ID: "mem-1", TenantID: "tenant-1"}}
	_, err := svc.compileMemoryKind(context.Background(), mem, memoryWikiTemplateID, nil, "", "task-1", memoryConversationClock{}, nil)
	if err == nil || !errors.Is(err, errPermanentMemoryTask) {
		t.Fatalf("compileMemoryKind(memory_wiki) err = %v, want permanent task rejection", err)
	}
}

func TestMemoryWikiSourceIsolationOrderingReplayAndRawUnchanged(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	if err := db.Create(&entity.Memory{
		ID: "mem-2", Name: "other-memory", UserID: "user-1", TenantID: "user-1",
		MemoryType: int64(dao.MemoryTypeRaw), StorageType: "table",
		EmbdID: "Qwen/Qwen3-VL-Embedding-8B@default@SILICONFLOW", LLMID: "llm", Permissions: "me", ForgettingPolicy: "FIFO",
	}).Error; err != nil {
		t.Fatalf("seed mem-2: %v", err)
	}
	raw101 := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "shared-session", "k101",
		wikiTestTurn("预算两万元，周六或周日都行。", "我会按预算和两个候选日期整理。", "2026-12-28T09:00:00+08:00"),
		wikiTestTurn("先列两个场地。", "可以考虑 1. 河岸厅，2. 松林馆。还未查询档期。", "2026-12-28T09:05:00+08:00"),
	)
	raw102 := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "shared-session", "k102",
		wikiTestTurn("周六，选第二个，麻烦预订", "收到，我马上预订。", "2026-12-28T09:10:00+08:00"),
	)
	// Same session string from another host and another memory must not leak in.
	saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostCodex, "shared-session", "k-host",
		wikiTestTurn("other host content", "other host reply", "2026-12-28T09:20:00+08:00"),
	)
	saveWikiTestCapture(t, svc, ctx, "mem-2", memorypkg.HostDSH, "shared-session", "k-memory",
		wikiTestTurn("other memory content", "other memory reply", "2026-12-28T09:20:00+08:00"),
	)
	// Replaying the first batch with the same idempotency key reuses the original Raw.
	replay := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "shared-session", "k101",
		wikiTestTurn("预算两万元，周六或周日都行。", "我会按预算和两个候选日期整理。", "2026-12-28T09:00:00+08:00"),
		wikiTestTurn("先列两个场地。", "可以考虑 1. 河岸厅，2. 松林馆。还未查询档期。", "2026-12-28T09:05:00+08:00"),
	)
	if replay != raw101 {
		t.Fatalf("replay raw id = %s, want original %s", replay, raw101)
	}
	rowBefore, err := eng.GetChunk(ctx, MemoryIndexName("user-1"), memoryRawSourceID("mem-1", mustParseWikiRawID(t, raw101)), []string{"mem-1"})
	if err != nil {
		t.Fatalf("read raw before compile: %v", err)
	}
	contentBefore := memoryStringParam(rowBefore.(map[string]interface{})["content"])
	rowsBefore := len(eng.rows)
	updatesBefore := len(eng.updates)
	storesBefore := len(eng.storeSizes)
	var tasksBefore int64
	db.Model(&entity.MemoryTask{}).Where("memory_id = ?", "mem-1").Count(&tasksBefore)

	embed := &memoryWikiTestEmbedder{}
	chat := &memoryWikiScriptChat{reply: memoryWikiEmptyReply}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{
			Chat: chat, Embed: embed,
			WikiPages: panicMemoryWikiStore{}, WikiMapVersions: panicMemoryWikiStore{}, HistoricalKNN: panicMemoryWikiStore{},
			ModelContextLen: 32768, ModelMaxOutput: 4096,
		}, nil
	})
	t.Cleanup(func() { kccommon.SetDepsResolver(nil) })

	result, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "shared-session")
	if err != nil {
		t.Fatalf("CompileMemorySessionWiki: %v", err)
	}
	if !result.ZeroOutput || len(result.Pages) != 0 {
		t.Fatalf("empty extraction result = %#v, want successful zero output", result)
	}
	if result.TurnCount != 3 || result.ChunkCount == 0 {
		t.Fatalf("turn/chunk counts = %d/%d, want 3 turns", result.TurnCount, result.ChunkCount)
	}
	if len(result.RawSources) != 2 || result.RawSources[0].RawID != raw101 || result.RawSources[1].RawID != raw102 {
		t.Fatalf("raw sources = %#v, want only 101 and 102", result.RawSources)
	}
	var allChunks strings.Builder
	for _, chunk := range result.Chunks {
		allChunks.WriteString(chunk.Text)
		allChunks.WriteString("\n")
	}
	chunkText := allChunks.String()
	if strings.Contains(chunkText, "other host content") || strings.Contains(chunkText, "other memory content") {
		t.Fatalf("cross-host/cross-memory content leaked into chunks: %s", chunkText)
	}
	// Chunks follow original occurrence time and preserve original positions.
	if result.Chunks[0].RawID != raw101 || result.Chunks[0].TurnIndex != 1 ||
		result.Chunks[1].TurnIndex != 2 || result.Chunks[2].RawID != raw102 || result.Chunks[2].TurnIndex != 1 {
		t.Fatalf("chunk order/positions = %#v", result.Chunks)
	}
	second, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "shared-session")
	if err != nil {
		t.Fatalf("second compile: %v", err)
	}
	if second.DocumentID != result.DocumentID {
		t.Fatalf("document id not stable: %s vs %s", result.DocumentID, second.DocumentID)
	}
	hostResult, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostCodex, "shared-session")
	if err != nil {
		t.Fatalf("compile other host: %v", err)
	}
	if hostResult.DocumentID == result.DocumentID || len(hostResult.RawSources) != 1 || hostResult.RawSources[0].RawID == raw101 {
		t.Fatalf("other host leaked: doc=%s sources=%#v", hostResult.DocumentID, hostResult.RawSources)
	}
	mem2Result, err := svc.CompileMemorySessionWiki(ctx, "mem-2", memorypkg.HostDSH, "shared-session")
	if err != nil {
		t.Fatalf("compile other memory: %v", err)
	}
	if mem2Result.DocumentID == result.DocumentID || len(mem2Result.RawSources) != 1 {
		t.Fatalf("other memory leaked: doc=%s sources=%#v", mem2Result.DocumentID, mem2Result.RawSources)
	}
	if len(eng.rows) != rowsBefore || len(eng.updates) != updatesBefore || len(eng.storeSizes) != storesBefore {
		t.Fatalf("compile mutated storage: rows %d->%d updates %d->%d stores %d->%d",
			rowsBefore, len(eng.rows), updatesBefore, len(eng.updates), storesBefore, len(eng.storeSizes))
	}
	rowAfter, err := eng.GetChunk(ctx, MemoryIndexName("user-1"), memoryRawSourceID("mem-1", mustParseWikiRawID(t, raw101)), []string{"mem-1"})
	if err != nil || memoryStringParam(rowAfter.(map[string]interface{})["content"]) != contentBefore {
		t.Fatalf("raw content changed after compile: err=%v", err)
	}
	var tasksAfter int64
	db.Model(&entity.MemoryTask{}).Where("memory_id = ?", "mem-1").Count(&tasksAfter)
	if tasksAfter != tasksBefore {
		t.Fatalf("compile created %d Facts task(s)", tasksAfter-tasksBefore)
	}
}

func mustParseWikiRawID(t *testing.T, raw string) int64 {
	t.Helper()
	id, ok := parseMemoryRecordID(raw)
	if !ok {
		t.Fatalf("invalid raw id %q", raw)
	}
	return id
}

func TestMemoryWikiUniqueOrdinalContextMapsBothSources(t *testing.T) {
	t1 := newWikiTestTurn("101", 101, 1, time.Date(2026, 12, 28, 9, 0, 0, 0, time.Local), "预算两万元，周六或周日都行。", "我会按预算整理。")
	t2 := newWikiTestTurn("101", 101, 2, time.Date(2026, 12, 28, 9, 5, 0, 0, time.Local), "先列两个场地。", "可以考虑 1. 河岸厅，2. 松林馆。还未查询档期。")
	t3 := newWikiTestTurn("102", 102, 1, time.Date(2026, 12, 28, 9, 10, 0, 0, time.Local), "周六，选第二个，麻烦预订", "收到。")
	turns := []memoryWikiTurn{t1, t2, t3}
	ambiguous := prepareMemoryWikiContext(turns, nil)
	if ambiguous != 0 {
		t.Fatalf("ambiguous count = %d, want 0", ambiguous)
	}
	if !strings.Contains(turns[2].Context, "河岸厅") || !strings.Contains(turns[2].Context, "松林馆") ||
		!strings.Contains(turns[2].Context, "Raw 101") || !strings.Contains(turns[2].Context, "Turn 2") {
		t.Fatalf("unique context prelude missing list/source: %q", turns[2].Context)
	}
	if len(turns[2].Dependencies) != 1 || turns[2].Dependencies[0].RawID != "101" || turns[2].Dependencies[0].TurnIndex != 2 {
		t.Fatalf("dependencies = %#v", turns[2].Dependencies)
	}
	if len(turns[1].Dependencies) != 0 || turns[1].Context != "" {
		t.Fatalf("prior turn gained a dependency: %#v", turns[1])
	}
	chunks, records, err := buildMemoryWikiChunks(turns, nil)
	if err != nil {
		t.Fatalf("buildMemoryWikiChunks: %v", err)
	}
	if len(chunks) != len(records) || len(records) != 3 {
		t.Fatalf("chunks/records = %d/%d, want 3", len(chunks), len(records))
	}
	for _, chunk := range records {
		if memoryWikiTokenCount(nil, chunk.Text) > memoryWikiChunkTokenBudget {
			t.Fatalf("chunk %s over budget: %d", chunk.ID, memoryWikiTokenCount(nil, chunk.Text))
		}
	}
	lookup := map[string]*MemoryWikiChunk{}
	for i := range records {
		lookup[records[i].ID] = &records[i]
	}
	currentChunkID := ""
	for _, record := range records {
		if record.RawID == "102" {
			currentChunkID = record.ID
			if !strings.Contains(record.Text, "选第二个") || !strings.Contains(record.Text, "松林馆") {
				t.Fatalf("102 chunk did not carry reference + context: %q", record.Text)
			}
		}
	}
	rawInfo := map[string]MemoryWikiRawSource{
		"101": {RawID: "101", Host: memorypkg.HostDSH, SessionID: "session-test", TurnCount: 2},
		"102": {RawID: "102", Host: memorypkg.HostDSH, SessionID: "session-test", TurnCount: 1},
	}
	refs := memoryWikiSourceRefsForChunks([]string{currentChunkID}, lookup, rawInfo, "mem-1", memorypkg.HostDSH, "session-test")
	raws := map[string]string{}
	for _, ref := range refs {
		raws[ref.RawID] = ref.Relation
	}
	if raws["102"] != "evidence" || raws["101"] != "context_dependency" {
		t.Fatalf("source refs = %#v, want 102 evidence + 101 context_dependency", refs)
	}
	// A second direct citation of 101 must not keep a duplicate context entry.
	priorChunkID := ""
	for _, record := range records {
		if record.RawID == "101" && record.TurnIndex == 2 {
			priorChunkID = record.ID
		}
	}
	refsBoth := memoryWikiSourceRefsForChunks([]string{currentChunkID, priorChunkID}, lookup, rawInfo, "mem-1", memorypkg.HostDSH, "session-test")
	for _, ref := range refsBoth {
		if ref.RawID == "101" && ref.Relation != "evidence" {
			t.Fatalf("dependency duplicated an already direct source: %#v", refsBoth)
		}
	}
}

func TestMemoryWikiContextWorksAcrossMAPBatches(t *testing.T) {
	t1 := newWikiTestTurn("101", 101, 1, time.Date(2026, 12, 28, 9, 0, 0, 0, time.Local), "预算两万元，周六或周日都行。", "我会按预算整理。")
	t2 := newWikiTestTurn("101", 101, 2, time.Date(2026, 12, 28, 9, 5, 0, 0, time.Local), "先列两个场地。", "可以考虑 1. 河岸厅，2. 松林馆。还未查询档期。")
	filler1 := newWikiTestTurn("103", 103, 1, time.Date(2026, 12, 28, 9, 6, 0, 0, time.Local), "背景记录："+strings.Repeat("说明材料。", 340), "已记录。")
	filler2 := newWikiTestTurn("104", 104, 1, time.Date(2026, 12, 28, 9, 7, 0, 0, time.Local), "补充记录："+strings.Repeat("说明材料。", 340), "已记录。")
	selection := newWikiTestTurn("102", 102, 1, time.Date(2026, 12, 28, 9, 10, 0, 0, time.Local), "周六，选第二个，麻烦预订", "收到，我马上预订。")
	turns := []memoryWikiTurn{t1, t2, filler1, filler2, selection}
	if ambiguous := prepareMemoryWikiContext(turns, nil); ambiguous != 0 {
		t.Fatalf("ambiguous = %d, want 0", ambiguous)
	}
	if !strings.Contains(turns[4].Context, "河岸厅") || !strings.Contains(turns[4].Context, "松林馆") {
		t.Fatalf("selection context missing candidate list: %q", turns[4].Context)
	}
	chunks, records, err := buildMemoryWikiChunks(turns, nil)
	if err != nil {
		t.Fatalf("buildMemoryWikiChunks: %v", err)
	}
	listChunkID, selectionChunkID := "", ""
	chunkByID := map[string]MemoryWikiChunk{}
	for i := range records {
		chunkByID[records[i].ID] = records[i]
		if records[i].RawID == "101" && records[i].TurnIndex == 2 {
			listChunkID = records[i].ID
		}
		if records[i].RawID == "102" && records[i].TurnIndex == 1 {
			selectionChunkID = records[i].ID
		}
	}
	if listChunkID == "" || selectionChunkID == "" {
		t.Fatalf("missing list/selection chunks: %#v", records)
	}
	batches := kccommon.PackBatches(chunks, 2048, nil)
	listBatch, selectionBatch := -1, -1
	for batchIndex, batch := range batches {
		for _, chunk := range batch {
			if chunk.ID == listChunkID {
				listBatch = batchIndex
			}
			if chunk.ID == selectionChunkID {
				selectionBatch = batchIndex
			}
		}
	}
	if listBatch < 0 || selectionBatch < 0 || listBatch == selectionBatch {
		t.Fatalf("candidate list and selection were not separated into different MAP batches: list=%d selection=%d batches=%d", listBatch, selectionBatch, len(batches))
	}
	selectionChunk := chunkByID[selectionChunkID]
	if !strings.Contains(selectionChunk.Text, "河岸厅") || !strings.Contains(selectionChunk.Text, "松林馆") ||
		!strings.Contains(selectionChunk.Text, "Current reference:") {
		t.Fatalf("selection chunk lost attached candidate context: %q", selectionChunk.Text)
	}
	lookup := map[string]*MemoryWikiChunk{}
	for i := range records {
		lookup[records[i].ID] = &records[i]
	}
	rawInfo := map[string]MemoryWikiRawSource{
		"101": {RawID: "101", Host: memorypkg.HostDSH, SessionID: "session-test", TurnCount: 2},
		"102": {RawID: "102", Host: memorypkg.HostDSH, SessionID: "session-test", TurnCount: 1},
	}
	refs := memoryWikiSourceRefsForChunks([]string{selectionChunkID}, lookup, rawInfo, "mem-1", memorypkg.HostDSH, "session-test")
	if len(refs) != 2 || refs[0].RawID != "102" || refs[1].RawID != "101" || refs[1].TurnIndex != 2 || refs[1].Relation != "context_dependency" {
		t.Fatalf("cross-batch source refs = %#v", refs)
	}
}

func TestMemoryWikiAmbiguousReferenceIsNotGuessed(t *testing.T) {
	t1 := newWikiTestTurn("201", 201, 1, time.Date(2026, 12, 28, 10, 0, 0, 0, time.Local), "先列两个场地。", "1. 河岸厅，2. 松林馆")
	t2 := newWikiTestTurn("202", 202, 1, time.Date(2026, 12, 28, 10, 5, 0, 0, time.Local), "再列两个供应商。", "1. 青禾公司，2. 远山公司")
	t3 := newWikiTestTurn("203", 203, 1, time.Date(2026, 12, 28, 10, 10, 0, 0, time.Local), "选第二个。", "好的。")
	turns := []memoryWikiTurn{t1, t2, t3}
	if ambiguous := prepareMemoryWikiContext(turns, nil); ambiguous != 1 {
		t.Fatalf("ambiguous = %d, want 1", ambiguous)
	}
	if len(turns[2].Dependencies) != 0 || turns[2].Context != "" {
		t.Fatalf("ambiguous reference attached a single context: %#v", turns[2])
	}
	if !strings.Contains(turns[2].AmbiguousRef, "multiple earlier candidate lists") || !strings.Contains(turns[2].AmbiguousRef, "unconfirmed") {
		t.Fatalf("ambiguous note = %q", turns[2].AmbiguousRef)
	}
	rendered, _ := memoryWikiRenderTurn(turns[2])
	if !strings.Contains(rendered, "Reference Note:") || !strings.Contains(rendered, "unconfirmed") {
		t.Fatalf("rendered ambiguous turn = %q", rendered)
	}
	// No earlier list at all also stays unconfirmed.
	only := []memoryWikiTurn{newWikiTestTurn("301", 301, 1, time.Date(2026, 12, 28, 11, 0, 0, 0, time.Local), "选第二个。", "好的。")}
	if ambiguous := prepareMemoryWikiContext(only, nil); ambiguous != 0 {
		t.Fatalf("no-list ambiguous = %d, want 0", ambiguous)
	}
	if only[0].Context != "" || !strings.Contains(only[0].AmbiguousRef, "no matching earlier candidate list") {
		t.Fatalf("no-list reference = %#v", only[0])
	}
}

func TestMemoryWikiEvidenceRolesFailureUnknownRedactionOmissionAndSelfRecall(t *testing.T) {
	turn := memoryWikiTurn{
		Raw:       memoryWikiRawRecord{RawID: "103", RawIDNum: 103, Message: MemoryMessage{Host: memorypkg.HostDSH, SessionID: "s"}},
		TurnIndex: 1,
		Original: MemoryTurn{
			UserInput:     "预订周六松林馆 api_key=supersecret123456",
			AgentResponse: "已经预订成功，确认号 A-77。",
			CreatedAt:     "2026-12-28 10:00:00", OriginalConversationAt: "2026-12-28T10:00:00+08:00",
			Execution: []memorypkg.ExecutionItem{
				{Type: "tool", Tool: "booking", Status: "failed", Error: "no vacancy", Output: "booking failed: no vacancy"},
				{Type: "tool", Tool: "mcp__ragflow__memory_search_pages", Status: "completed", Output: "old page secret content"},
				{Type: "tool", Tool: "mcp__ragflow__memory_write_page", Status: "completed", Summary: "wrote old page"},
				{Type: "search", Query: "Sunday availability", Status: "unknown"},
			},
			ExecutionOmitted: 2,
			Attachments:      []memorypkg.Attachment{{Count: 1, Filename: "floorplan.pdf", MimeType: "application/pdf", Note: "venue floor plan"}},
			Progress:         []string{"processing", "processing", "booking request sent"},
		},
		HasTime:        true,
		ConversationAt: "2026-12-28T10:00:00+08:00",
	}
	rendered, excluded := memoryWikiRenderTurn(turn)
	if excluded != 2 {
		t.Fatalf("excluded self-recall = %d, want 2", excluded)
	}
	for _, want := range []string{
		"User Input:", "Agent Response:", "Execution Evidence",
		"booking", "(failed)", "error: no vacancy",
		"status: unknown", "已经预订成功", "[REDACTED]",
		"2 execution item(s) omitted", "2 self-recall item(s) omitted",
		"floorplan.pdf", "application/pdf", "Turn Status: completed",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered evidence missing %q:\n%s", want, rendered)
		}
	}
	for _, forbidden := range []string{"supersecret123456", "old page secret content", "wrote old page"} {
		if strings.Contains(rendered, forbidden) {
			t.Fatalf("rendered evidence leaked %q:\n%s", forbidden, rendered)
		}
	}
	if strings.Contains(rendered, "Assistant Progress:") {
		t.Fatalf("completed turn kept progress chatter:\n%s", rendered)
	}
	interrupted := memoryWikiTurn{
		Raw:            memoryWikiRawRecord{RawID: "104", RawIDNum: 104, Message: MemoryMessage{Host: memorypkg.HostDSH, SessionID: "s"}},
		TurnIndex:      1,
		Original:       MemoryTurn{UserInput: "继续预订", TurnStatus: memorypkg.TurnStatusInterrupted, Progress: []string{"processing", "seat hold requested"}, Execution: []memorypkg.ExecutionItem{{Type: "tool", Tool: "booking", Status: "unknown"}}},
		HasTime:        true,
		ConversationAt: "2026-12-28T10:05:00+08:00",
	}
	renderedInterrupted, _ := memoryWikiRenderTurn(interrupted)
	for _, want := range []string{"Turn Status: interrupted", "seat hold requested", "outcome unknown", "processing"} {
		if !strings.Contains(renderedInterrupted, want) {
			t.Fatalf("interrupted evidence missing %q:\n%s", want, renderedInterrupted)
		}
	}
	// Page tools and page CLI commands are recognized as self-recall too.
	for _, item := range []memorypkg.ExecutionItem{
		{Type: "tool", Tool: "mcp__ragflow__memory_read_page"},
		{Type: "tool", Tool: "memory_patch_page"},
		{Type: "tool", Tool: "ragflow-desktop-cli", Command: "ragflow-desktop-cli memory read-page topics/plan.md"},
		{Type: "tool", Tool: "ragflow-cli", Command: "ragflow-cli memory search-pages annual plan"},
	} {
		if !memorypkg.IsSelfMemoryRecall(item) {
			t.Fatalf("self-recall not recognized: %#v", item)
		}
	}
}

func TestMemoryWikiRepeatedPollingAndIndependentSources(t *testing.T) {
	poll := memorypkg.ExecutionItem{Type: "web_search", Query: "market size", Status: "processing"}
	turn := memoryWikiTurn{
		Raw:       memoryWikiRawRecord{RawID: "401", RawIDNum: 401, Message: MemoryMessage{Host: memorypkg.HostDSH, SessionID: "s"}},
		TurnIndex: 1,
		Original: MemoryTurn{
			UserInput:     "查市场规模",
			AgentResponse: "找到两份来源。",
			CreatedAt:     "2026-12-28 11:00:00", OriginalConversationAt: "2026-12-28T11:00:00+08:00",
			Execution: []memorypkg.ExecutionItem{
				poll, poll, poll,
				{Type: "web_search", Query: "market size", Status: "completed", URLs: []string{"https://a.example/2025"}, Output: "2025 report: 10%"},
				{Type: "web_search", Query: "market size", Status: "completed", URLs: []string{"https://b.example/2024"}, Output: "2024 report: 7%"},
			},
		},
		HasTime:        true,
		ConversationAt: "2026-12-28T11:00:00+08:00",
	}
	rendered, excluded := memoryWikiRenderTurn(turn)
	if excluded != 0 {
		t.Fatalf("excluded = %d", excluded)
	}
	if strings.Count(rendered, "status: processing") != 1 || !strings.Contains(rendered, "repeated x3") {
		t.Fatalf("repeated polling not collapsed:\n%s", rendered)
	}
	for _, want := range []string{"https://a.example/2025", "2025 report: 10%", "https://b.example/2024", "2024 report: 7%", "status: completed"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("independent/change evidence missing %q:\n%s", want, rendered)
		}
	}
}

func TestMemoryWikiLongTurnSplitPreservesTailAndPositions(t *testing.T) {
	body := strings.Repeat("背景材料与讨论细节。", 500)
	user := "第一段任务说明。\n\n" + body + "\n\n用户最后更正：预算改为三万元，不要遗漏。"
	agent := "中间进展说明。\n\n" + strings.Repeat("补充说明内容。", 500) + "\n\n工具最终回执：预订成功，确认号 A-77。"
	turn := newWikiTestTurn("501", 501, 2, time.Date(2026, 12, 28, 12, 0, 0, 0, time.Local), user, agent)
	turn.Context = "Earlier conversation context (dependency only — do not treat as new independent evidence):\nSource: Memory Raw 101 · Host dsh · Session session-test · Turn 2 · 2026-12-28T09:05:00+08:00\nCurrent reference: \"第二个\"\n1. 河岸厅，2. 松林馆\n"
	turn.Dependencies = []MemoryWikiChunkDependency{{RawID: "101", TurnIndex: 2}}
	_, records, err := buildMemoryWikiChunks([]memoryWikiTurn{turn}, nil)
	if err != nil {
		t.Fatalf("buildMemoryWikiChunks: %v", err)
	}
	if len(records) < 2 {
		t.Fatalf("long turn produced %d chunk(s), want >1", len(records))
	}
	var combined strings.Builder
	for i, record := range records {
		if record.RawID != "501" || record.TurnIndex != 2 || record.PartIndex != i+1 || record.PartCount != len(records) {
			t.Fatalf("segment position = %#v in %#v", record, records)
		}
		if memoryWikiTokenCount(nil, record.Text) > memoryWikiChunkTokenBudget {
			t.Fatalf("chunk %s tokens = %d, budget %d", record.ID, memoryWikiTokenCount(nil, record.Text), memoryWikiChunkTokenBudget)
		}
		combined.WriteString(record.Text)
	}
	all := combined.String()
	for _, want := range []string{
		"第一段任务说明", "用户最后更正：预算改为三万元，不要遗漏",
		"中间进展说明", "工具最终回执：预订成功，确认号 A-77",
		"河岸厅", "松林馆",
	} {
		if !strings.Contains(all, want) {
			t.Fatalf("long turn split lost %q", want)
		}
	}
	if strings.Count(all, "Part 1/") < 1 || strings.Contains(all, "[context excerpt truncated") {
		t.Fatalf("unexpected part headers or context truncation: %s", all[:min(len(all), 300)])
	}
}

func TestMemoryWikiLanguageDecisionAndTemplateInjection(t *testing.T) {
	turn := func(user, agent string) memoryWikiTurn {
		return memoryWikiTurn{Original: MemoryTurn{UserInput: user, AgentResponse: agent}}
	}
	if got := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用英文整理这些知识", "好的")}); got.Code != "en" || got.Source != "explicit_user" {
		t.Fatalf("explicit language = %+v, want en/explicit_user", got)
	}
	if got := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("Please write the wiki in Chinese.", "好的")}); got.Code != "zh" || got.Source != "explicit_user" {
		t.Fatalf("explicit English sentence = %+v, want zh/explicit_user", got)
	}
	// Traditional Chinese must remain Traditional Chinese, not be converted to
	// a Simplified Chinese directive.
	traditional := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("請用繁體中文整理這份攝影展知識", "好的")})
	if traditional.Code != "zh-Hant" || traditional.Source != "explicit_user" {
		t.Fatalf("traditional Chinese language = %+v, want zh-Hant/explicit_user", traditional)
	}
	if !strings.Contains(traditional.Directive, "Traditional Chinese") ||
		!strings.Contains(traditional.Directive, "繁體中文") ||
		strings.Contains(traditional.Directive, "Simplified") {
		t.Fatalf("traditional Chinese directive = %q", traditional.Directive)
	}
	for _, phrase := range []string{
		"請以繁體中文整理這份知識",
		"請用繁體中文總結這份知識",
		"輸出語言：繁體中文",
		"Use Traditional Chinese to organize the wiki.",
	} {
		got := resolveMemoryWikiLanguage([]memoryWikiTurn{turn(phrase, "好的")})
		if got.Code != "zh-Hant" || got.Source != "explicit_user" ||
			!strings.Contains(got.Directive, "Traditional Chinese") ||
			strings.Contains(got.Directive, "Simplified") {
			t.Fatalf("traditional phrase %q = %+v", phrase, got)
		}
	}
	simplified := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用简体中文整理这份知识", "好的")})
	if simplified.Code != "zh-Hans" || !strings.Contains(simplified.Directive, "Simplified Chinese") {
		t.Fatalf("simplified Chinese language = %+v", simplified)
	}
	// Other languages are preserved generically instead of falling back to
	// English or an allowlist of just zh/en.
	for _, tc := range []struct {
		user string
		code string
		hint string
	}{
		{"请用日文整理这些知识", "日文", "日文"},
		{"请用西班牙语整理这些知识", "西班牙语", "西班牙语"},
		{"Please organize the wiki in French.", "French", "French"},
		{"Knowledge language: Traditional Chinese", "zh-Hant", "Traditional Chinese"},
	} {
		got := resolveMemoryWikiLanguage([]memoryWikiTurn{turn(tc.user, "好的")})
		if got.Code != tc.code || got.Source != "explicit_user" || !strings.Contains(got.Directive, tc.hint) {
			t.Fatalf("explicit language for %q = %+v, want %s/%s", tc.user, got, tc.code, tc.hint)
		}
		if tc.code != "en" && strings.Contains(got.Directive, "Write the complete page in English") {
			t.Fatalf("non-English language %q was forced to English: %q", tc.user, got.Directive)
		}
	}
	// Artifact language ("write an email in English") is not knowledge
	// organization language and must not override it.
	emailZH := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("帮我用英文写邮件，收件人是 Alice", "好的")})
	if emailZH.Code != "zh" || emailZH.Source != "user_primary" || strings.Contains(emailZH.Directive, "Write the complete page in English") {
		t.Fatalf("email language overrode Chinese knowledge language: %+v", emailZH)
	}
	emailTrad := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用繁体中文写邮件通知团队，内容保持简洁。", "好的")})
	if emailTrad.Code != "zh" || emailTrad.Source != "user_primary" {
		t.Fatalf("traditional email artifact overrode interaction language: %+v", emailTrad)
	}
	emailEN := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("Please write the email in Chinese and keep the tone formal.", "好的")})
	if emailEN.Code != "en" || emailEN.Source != "user_primary" || strings.Contains(emailEN.Directive, "Write the complete page in Chinese") {
		t.Fatalf("email language overrode English interaction language: %+v", emailEN)
	}
	mixedArtifact := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用繁体中文整理知识，并用英文写邮件", "好的")})
	if mixedArtifact.Code != "zh-Hant" || mixedArtifact.Source != "explicit_user" {
		t.Fatalf("artifact language overrode Traditional Chinese knowledge language: %+v", mixedArtifact)
	}
	englishMixedArtifact := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("Please organize the wiki in Japanese and write the email in English.", "好的")})
	if englishMixedArtifact.Code != "Japanese" || englishMixedArtifact.Source != "explicit_user" ||
		!strings.Contains(englishMixedArtifact.Directive, "Japanese") ||
		strings.Contains(englishMixedArtifact.Directive, "Write the complete page in English") {
		t.Fatalf("artifact language overrode Japanese knowledge language: %+v", englishMixedArtifact)
	}
	if got := resolveMemoryWikiLanguage([]memoryWikiTurn{turn("用英文搜索这个关键词", "ok")}); got.Code != "zh" || got.Source != "user_primary" {
		t.Fatalf("tool query language should not become explicit knowledge language: %+v", got)
	}
	if got := resolveMemoryWikiLanguage([]memoryWikiTurn{
		turn("我们先定春季摄影展的预算和场地。", "好的"),
		turn("预算请控制在两万元以内。", "收到"),
	}); got.Code != "zh" || got.Source != "user_primary" {
		t.Fatalf("user primary language = %+v, want zh/user_primary", got)
	}
	if got := resolveMemoryWikiLanguage([]memoryWikiTurn{
		turn("12345", "This is an English research report with findings."),
	}); got.Code != "en" || got.Source != "source_primary" {
		t.Fatalf("source primary language = %+v, want en/source_primary", got)
	}
	// When the small script heuristic cannot determine a language, let the
	// model judge from the session/source instead of forcing English.
	for _, tc := range []struct {
		name  string
		turns []memoryWikiTurn
	}{
		{"neutral tokens", []memoryWikiTurn{turn("12345", "67890")}},
		{"other-script user", []memoryWikiTurn{turn("Bonjour, je prépare les notes du projet.", "Très bien.")}},
		{"japanese user", []memoryWikiTurn{turn("日本語のメモです。ひらがなとカタカナで書きます。", "了解しました。")}},
	} {
		got := resolveMemoryWikiLanguage(tc.turns)
		if got.Code != "" || got.Source != "model_judgment" {
			t.Fatalf("%s language = %+v, want empty code/model_judgment", tc.name, got)
		}
		if !strings.Contains(got.Directive, "Do not default to English") ||
			strings.Contains(got.Directive, "Write the complete page in English") {
			t.Fatalf("%s directive forced a language: %q", tc.name, got.Directive)
		}
	}
	base := map[string]any{
		"global_rules": "Keep this base rule.",
		"instruction":  "Base instruction.",
		"options":      map[string]any{"temperature": 0.1},
	}
	cfg := memoryWikiTemplateConfig(base, resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用中文整理", "好的")}))
	if !strings.Contains(cfg["writer_language_rule"].(string), "Chinese (中文)") ||
		!strings.Contains(cfg["global_rules"].(string), "Knowledge organization language for this session: Chinese") {
		t.Fatalf("injected template config = %#v", cfg)
	}
	tradCfg := memoryWikiTemplateConfig(base, traditional)
	if !strings.Contains(tradCfg["writer_language_rule"].(string), "Traditional Chinese") ||
		strings.Contains(tradCfg["writer_language_rule"].(string), "Simplified") ||
		!strings.Contains(tradCfg["global_rules"].(string), "Traditional Chinese") ||
		strings.Contains(tradCfg["global_rules"].(string), "Simplified") {
		t.Fatalf("traditional injected template config = %#v", tradCfg)
	}
	jaCfg := memoryWikiTemplateConfig(base, resolveMemoryWikiLanguage([]memoryWikiTurn{turn("请用日文整理", "好的")}))
	if !strings.Contains(jaCfg["writer_language_rule"].(string), "日文") ||
		!strings.Contains(jaCfg["global_rules"].(string), "日文") ||
		strings.Contains(jaCfg["global_rules"].(string), "English") {
		t.Fatalf("Japanese injected template config = %#v", jaCfg)
	}
	judgeCfg := memoryWikiTemplateConfig(base, resolveMemoryWikiLanguage([]memoryWikiTurn{turn("12345", "67890")}))
	if !strings.Contains(judgeCfg["writer_language_rule"].(string), "Do not default to English") ||
		strings.Contains(judgeCfg["writer_language_rule"].(string), "Write the complete page in English") ||
		!strings.Contains(judgeCfg["global_rules"].(string), "Do not default to English") ||
		strings.Contains(judgeCfg["global_rules"].(string), "Knowledge organization language for this session: English") {
		t.Fatalf("model-judgment injected template config = %#v", judgeCfg)
	}
	if base["global_rules"] != "Keep this base rule." {
		t.Fatalf("base template config was mutated: %#v", base)
	}
	if options, ok := cfg["options"].(map[string]any); !ok || options["temperature"] != 0.1 {
		t.Fatalf("nested template config lost: %#v", cfg["options"])
	}
}

func TestMemoryWikiCompileNativePipelineCandidatesAndSources(t *testing.T) {
	_, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	raw101 := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "spring-exhibition", "wiki-101",
		wikiTestTurn("春季摄影展预算两万元，周六或周日都行。", "我会按预算和两个候选日期整理。", "2026-12-28T09:00:00+08:00"),
		wikiTestTurn("先列两个场地。", "可以考虑 1. 河岸厅，2. 松林馆。还未查询档期。", "2026-12-28T09:05:00+08:00"),
	)
	raw102 := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "spring-exhibition", "wiki-102",
		wikiTestTurn("周六，选第二个，麻烦预订", "收到，我马上预订。", "2026-12-28T09:10:00+08:00"),
	)
	rowsBefore := len(eng.rows)
	updatesBefore := len(eng.updates)
	chat := &memoryWikiScriptChat{reply: memoryWikiMainReply}
	embed := &memoryWikiTestEmbedder{}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{
			Chat: chat, Embed: embed,
			WikiPages: panicMemoryWikiStore{}, WikiMapVersions: panicMemoryWikiStore{}, HistoricalKNN: panicMemoryWikiStore{},
			ModelContextLen: 32768, ModelMaxOutput: 4096,
		}, nil
	})
	t.Cleanup(func() { kccommon.SetDepsResolver(nil) })

	result, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "spring-exhibition")
	if err != nil {
		t.Fatalf("CompileMemorySessionWiki: %v", err)
	}
	if result.ZeroOutput || len(result.Pages) == 0 {
		t.Fatalf("compile returned no candidate pages: %#v", result)
	}
	if len(chat.requests) != 3 {
		t.Fatalf("model requests = %d, want MAP+PLAN+REFINE = 3", len(chat.requests))
	}
	if !strings.Contains(chat.requests[0].SystemPrompt, "knowledge extraction engine") ||
		!strings.Contains(chat.requests[1].SystemPrompt, "knowledge compilation planner") ||
		!strings.Contains(chat.requests[2].SystemPrompt, "enterprise knowledge compilation writer") {
		t.Fatalf("native stage order changed: %#v", chat.requests)
	}
	if !strings.Contains(chat.requests[0].UserPrompt, "Memory session extraction rules") ||
		!strings.Contains(chat.requests[1].UserPrompt, "zero or more page entries") ||
		!strings.Contains(chat.requests[1].UserPrompt, "Zero-output rule") ||
		!strings.Contains(chat.requests[2].SystemPrompt, "Write the complete page in Chinese (中文)") ||
		!strings.Contains(chat.requests[2].SystemPrompt, "Memory session") && !strings.Contains(chat.requests[2].SystemPrompt, "saved multi-turn agent session") {
		t.Fatalf("memory template rules/language did not reach native prompts:\nMAP=%s\nPLAN=%s\nREFINE=%s",
			chat.requests[0].UserPrompt, chat.requests[1].UserPrompt, chat.requests[2].SystemPrompt)
	}
	page := result.Pages[0]
	if page.PageType != "topic" || !strings.Contains(page.Markdown, "松林馆") ||
		!strings.Contains(page.MarkdownRaw, "## 当前结论") || page.Summary == "" {
		t.Fatalf("candidate page = %#v", page)
	}
	if page.VectorDimensions == 0 || len(page.Vector) == 0 {
		t.Fatalf("page vector missing: dims=%d", page.VectorDimensions)
	}
	if len(page.Sections) < 2 || page.Sections[0].Index > page.Sections[1].Index {
		t.Fatalf("sections = %#v", page.Sections)
	}
	for _, section := range page.Sections {
		if section.VectorDimensions == 0 || len(section.Vector) == 0 || section.Content == "" {
			t.Fatalf("section missing vector/content: %#v", section)
		}
	}
	rawRelations := map[string]string{}
	turnPositions := map[string]int{}
	for _, ref := range page.Sources {
		rawRelations[ref.RawID] = ref.Relation
		turnPositions[ref.RawID] = ref.TurnIndex
	}
	if rawRelations[raw102] != "evidence" || rawRelations[raw101] != "context_dependency" {
		t.Fatalf("page source map = %#v, want raw102 evidence + raw101 context_dependency", page.Sources)
	}
	if turnPositions[raw101] != 2 || turnPositions[raw102] != 1 {
		t.Fatalf("source turn positions = %#v", turnPositions)
	}
	foundList, foundSelection := false, false
	for _, chunk := range result.Chunks {
		if strings.Contains(chunk.Text, "先列两个场地") {
			foundList = true
		}
		if strings.Contains(chunk.Text, "选第二个") {
			foundSelection = true
		}
	}
	if !foundList || !foundSelection {
		t.Fatalf("context chunks = %#v", result.Chunks)
	}
	if len(eng.rows) != rowsBefore || len(eng.updates) != updatesBefore {
		t.Fatalf("native wiki compile mutated storage: rows %d->%d updates %d->%d", rowsBefore, len(eng.rows), updatesBefore, len(eng.updates))
	}
}

func TestMemoryWikiZeroOutputAndModelFailureAreDistinct(t *testing.T) {
	_, svc, _ := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "greeting", "greet-1",
		wikiTestTurn("你好", "你好，有什么可以帮你？", "2026-12-28T13:00:00+08:00"))
	chat := &memoryWikiScriptChat{reply: memoryWikiEmptyReply}
	embed := &memoryWikiTestEmbedder{}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{Chat: chat, Embed: embed, ModelContextLen: 32768, ModelMaxOutput: 4096}, nil
	})
	t.Cleanup(func() { kccommon.SetDepsResolver(nil) })
	result, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "greeting")
	if err != nil {
		t.Fatalf("zero-output compile returned error: %v", err)
	}
	if !result.ZeroOutput || len(result.Pages) != 0 || result.Pages == nil {
		t.Fatalf("zero-output result = %#v", result)
	}
	if len(chat.requests) != 1 || embed.calls != 0 {
		t.Fatalf("zero output should stop after MAP without product embedding: chat=%d embed=%d", len(chat.requests), embed.calls)
	}

	// Missing model dependencies and a model call failure must both return a
	// distinguishable error, not a normal zero-page result.
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{}, errors.New("no usable model")
	})
	if _, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "greeting"); !errors.Is(err, ErrMemoryWikiCompileFailed) || !errors.Is(err, ErrMemoryWikiModelUnavailable) {
		t.Fatalf("unresolved model err = %v", err)
	}
	failing := &memoryWikiScriptChat{reply: func(kccommon.ChatRequest) (string, error) {
		return "", memoryWikiHTTPError{status: 400}
	}}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{Chat: failing, Embed: embed, ModelContextLen: 32768, ModelMaxOutput: 4096}, nil
	})
	if _, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "greeting"); !errors.Is(err, ErrMemoryWikiCompileFailed) || errors.Is(err, context.Canceled) {
		t.Fatalf("model-call failure err = %v", err)
	}
}

func TestMemoryWikiCompileWorksWhenFactsTaskFailed(t *testing.T) {
	db, svc, _ := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	ctx := memoryOwnerCtx()
	rawID := saveWikiTestCapture(t, svc, ctx, "mem-1", memorypkg.HostDSH, "facts-failed-session", "facts-failed-1",
		wikiTestTurn("预算两万元，周日举办春季摄影展。", "已记录预算与日期。", "2026-12-28T15:00:00+08:00"))
	var task entity.MemoryTask
	if err := db.Where("memory_id = ? AND source_id = ?", "mem-1", mustParseWikiRawID(t, rawID)).Take(&task).Error; err != nil {
		t.Fatalf("facts task was not created for facts-enabled memory: %v", err)
	}
	if err := db.Model(&entity.MemoryTask{}).Where("task_id = ?", task.TaskID).Update("state", entity.MemoryTaskStateFailed).Error; err != nil {
		t.Fatalf("mark facts task failed: %v", err)
	}
	chat := &memoryWikiScriptChat{reply: memoryWikiEmptyReply}
	embed := &memoryWikiTestEmbedder{}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{Chat: chat, Embed: embed, ModelContextLen: 32768, ModelMaxOutput: 4096}, nil
	})
	t.Cleanup(func() { kccommon.SetDepsResolver(nil) })
	result, err := svc.CompileMemorySessionWiki(ctx, "mem-1", memorypkg.HostDSH, "facts-failed-session")
	if err != nil {
		t.Fatalf("explicit Wiki compile was blocked by failed Facts task: %v", err)
	}
	if !result.ZeroOutput || len(result.RawSources) != 1 || result.RawSources[0].RawID != rawID {
		t.Fatalf("explicit Wiki result = %#v", result)
	}
	var after entity.MemoryTask
	if err := db.Where("task_id = ?", task.TaskID).Take(&after).Error; err != nil {
		t.Fatalf("reload facts task: %v", err)
	}
	if after.State != entity.MemoryTaskStateFailed {
		t.Fatalf("Wiki compile changed Facts task state to %q", after.State)
	}
}
