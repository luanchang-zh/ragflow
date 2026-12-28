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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	"ragflow/internal/entity/models"
	kccommon "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/testutil"
	memorypkg "ragflow/internal/memory"
	"ragflow/internal/permission"
)

// memoryTestDocEngine is a minimal in-memory engine covering the capture and
// read paths. It stores rows by id and applies simple filters so unit tests do
// not need external services.
type memoryTestDocEngine struct {
	fakeChatDocEngine
	mu            sync.Mutex
	engineType    string
	rows          map[string]map[string]interface{}
	storeSizes    []int
	failStoreSize bool
	searchErr     error
	updates       []map[string]interface{}
	createdStores []string
	captureSearch *enginetypes.SearchRequest
}

func newMemoryTestDocEngine(engineType string) *memoryTestDocEngine {
	return &memoryTestDocEngine{engineType: engineType, rows: map[string]map[string]interface{}{}}
}

func (e *memoryTestDocEngine) GetType() string { return e.engineType }

func (e *memoryTestDocEngine) CreateChunkStore(_ context.Context, baseName, _ string, vectorSize int, _, _ string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failStoreSize && vectorSize <= 0 {
		return context.DeadlineExceeded
	}
	e.storeSizes = append(e.storeSizes, vectorSize)
	e.createdStores = append(e.createdStores, baseName)
	return nil
}

func (e *memoryTestDocEngine) InsertChunks(_ context.Context, chunks []map[string]interface{}, _, _ string, _ string) ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, chunk := range chunks {
		copyRow := cloneMemoryTestRow(chunk)
		id, _ := copyRow["id"].(string)
		if id == "" {
			if mid, ok := copyRow["message_id"].(int64); ok {
				id = "x_" + string(rune('0'+mid%10))
			}
		}
		e.rows[id] = copyRow
	}
	return nil, nil
}

func (e *memoryTestDocEngine) GetChunk(_ context.Context, _ string, chunkID string, _ []string) (interface{}, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	row := e.rows[chunkID]
	if row == nil {
		return nil, enginetypes.ErrDocumentNotFound
	}
	return cloneMemoryTestRow(row), nil
}

func (e *memoryTestDocEngine) UpdateChunks(_ context.Context, condition map[string]interface{}, newValue map[string]interface{}, _, _ string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.updates = append(e.updates, newValue)
	if id, ok := condition["id"].(string); ok {
		row := e.rows[id]
		if row == nil {
			return enginetypes.ErrDocumentNotFound
		}
		for k, v := range newValue {
			row[k] = v
		}
	}
	return nil
}

func (e *memoryTestDocEngine) Search(_ context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, keyed := req.Filter[memoryCaptureKeyField]; keyed {
		e.captureSearch = req
	}
	if e.searchErr != nil {
		return nil, e.searchErr
	}
	var rows []map[string]interface{}
	for _, row := range e.rows {
		if !matchMemoryTestFilter(row, req.Filter) {
			continue
		}
		rows = append(rows, cloneMemoryTestRow(row))
	}
	if len(req.MatchExprs) > 0 {
		if textExpr, ok := req.MatchExprs[0].(*enginetypes.MatchTextExpr); ok {
			needle := ""
			if textExpr.ExtraOptions != nil {
				needle = strings.ToLower(memoryStringParam(textExpr.ExtraOptions["original_query"]))
			}
			var filtered []map[string]interface{}
			for _, row := range rows {
				content := strings.ToLower(memoryStringParam(row["content"]))
				if needle == "" || strings.Contains(content, needle) {
					filtered = append(filtered, row)
				}
			}
			rows = filtered
		}
	}
	sortMemoryRecordRowsByTimeAndIDDesc(rows)
	total := len(rows)
	rows = rows[min(req.Offset, total):]
	if req.Limit > 0 && len(rows) > req.Limit {
		rows = rows[:req.Limit]
	}
	return &enginetypes.SearchResult{Chunks: rows, Total: int64(total)}, nil
}

func matchMemoryTestFilter(row map[string]interface{}, filter map[string]interface{}) bool {
	if filter == nil {
		return true
	}
	for key, want := range filter {
		switch key {
		case "must_not":
			if strings.TrimSpace(memoryStringParam(row["forget_at"])) != "" {
				return false
			}
		case "memory_id", "message_type", "host", "agent_id", "session_id", "user_id", "capture_key", "payload_hash":
			switch values := want.(type) {
			case string:
				if memoryStringParam(row[key]) != values {
					return false
				}
			case []string:
				got := memoryStringParam(row[key])
				found := false
				for _, v := range values {
					if v == got {
						found = true
					}
				}
				if !found {
					return false
				}
			case []interface{}:
				got := memoryStringParam(row[key])
				found := false
				for _, raw := range values {
					if memoryStringParam(raw) == got {
						found = true
					}
				}
				if !found {
					return false
				}
			}
		case "status":
			if !memoryRecordVisible(row) {
				return false
			}
		}
	}
	return true
}

func TestMemoryCaptureServerRedactionAttributionAndSearchFilters(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	base := func(key, host, agentID, sessionID, text string) *memorypkg.CaptureRequest {
		return &memorypkg.CaptureRequest{
			IdempotencyKey: key, Host: host, AgentID: agentID, SessionID: sessionID,
			Messages: []memorypkg.Turn{{
				UserInput:      text + " https://bucket.example/object?X-Amz-Signature=abcdef data:text/plain;base64,QUJDRA==",
				AgentResponse:  "answer password=supersecretvalue",
				ConversationAt: "2026-12-24T10:00:00Z",
				Progress:       []string{"progress sk-supersecretkey1234567890"},
				Execution: []memorypkg.ExecutionItem{{
					Type: "test", Command: "go test", Status: "completed",
					Output: "https://bucket.example/object?X-Amz-Signature=abcdef data:text/plain;base64,QUJDRA==",
				}},
				Attachments: []memorypkg.Attachment{{Count: 1, Filename: "shot.png", Note: "api_key=supersecretnote"}},
			}},
		}
	}
	mismatch := base("batch:mismatch", "codex", "codex", "s1", "hello")
	mismatch.UserID = "someone-else"
	if _, err := svc.SaveMemoryCapture(ctx, "mem-1", mismatch); err == nil || err.Code != memorypkg.ErrAccessDenied {
		t.Fatalf("mismatched attribution error = %+v", err)
	}
	if _, err := svc.SaveMemoryCapture(ctx, "mem-1", base("batch:r1", "codex", "codex-agent", "s-codex", "codex raw")); err != nil {
		t.Fatalf("capture codex: %+v", err)
	}
	if _, err := svc.SaveMemoryCapture(ctx, "mem-1", base("batch:r2", "workbuddy", "wb-agent", "s-wb", "workbuddy raw")); err != nil {
		t.Fatalf("capture workbuddy: %+v", err)
	}
	for id, row := range eng.rows {
		serialized, _ := json.Marshal(row)
		for _, secret := range []string{"supersecretvalue", "supersecretkey1234567890", "supersecretnote", "X-Amz-Signature=abcdef", "data:text/plain;base64"} {
			if strings.Contains(string(serialized), secret) {
				t.Fatalf("row %s leaked %q: %s", id, secret, serialized)
			}
		}
		if !strings.Contains(string(serialized), memorypkg.RedactedPlaceholder) {
			t.Fatalf("row %s missing redaction marker: %s", id, serialized)
		}
	}
	search := func(req memorypkg.SearchRequest) []string {
		req.Types = []string{memorypkg.MessageTypeRaw}
		res, err := svc.SearchMemoryRecords(ctx, "mem-1", &req)
		if err != nil {
			t.Fatalf("search %+v: %+v", req, err)
		}
		var out []string
		for _, item := range res.Results {
			out = append(out, item.ID)
		}
		return out
	}
	if got := search(memorypkg.SearchRequest{Host: "codex", Limit: 10}); len(got) != 1 {
		t.Fatalf("host filter results = %v", got)
	}
	if got := search(memorypkg.SearchRequest{AgentID: "wb-agent", Limit: 10}); len(got) != 1 {
		t.Fatalf("agent filter results = %v", got)
	}
	if got := search(memorypkg.SearchRequest{SessionID: "s-codex", Limit: 10}); len(got) != 1 {
		t.Fatalf("session filter results = %v", got)
	}
	if got := search(memorypkg.SearchRequest{SessionID: "missing", Limit: 10}); len(got) != 0 {
		t.Fatalf("missing session filter results = %v", got)
	}
	_ = db
}

func cloneMemoryTestRow(row map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(row))
	for k, v := range row {
		out[k] = v
	}
	return out
}

func setupMemoryCaptureTest(t *testing.T, memoryType int64, engineType string) (*gorm.DB, *MemoryService, *memoryTestDocEngine) {
	t.Helper()
	db := setupConsolidationTestDB(t)
	cleanupDB := testutil.ReplaceDBForTest(t, db)
	t.Cleanup(cleanupDB)
	if err := db.Create(&entity.TenantModelProvider{ID: "prov-agent", UserID: "user-1", TenantID: "user-1", ProviderName: "SILICONFLOW"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.TenantModelInstance{ID: "inst-agent", InstanceName: "default", ProviderID: "prov-agent", APIKey: "test", Status: "active"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&entity.TenantModel{ID: "model-agent", ModelName: "Qwen/Qwen3-VL-Embedding-8B", ProviderID: "prov-agent", InstanceID: "inst-agent", ModelType: int(entity.ModelTypeEmbedding), Status: "active"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&entity.Memory{}).Where("id = ?", "mem-1").Updates(map[string]any{
		"memory_type": memoryType,
		"embd_id":     "Qwen/Qwen3-VL-Embedding-8B@default@SILICONFLOW",
		"llm_id":      "llm",
		"user_id":     "user-1",
		"tenant_id":   "user-1",
	}).Error; err != nil {
		t.Fatal(err)
	}
	eng := newMemoryTestDocEngine(engineType)
	svc := NewMemoryService(db, eng)
	return db, svc, eng
}

func memoryOwnerCtx() context.Context {
	return permission.WithIdentity(context.Background(), "user-1", "user-1")
}

func TestMemoryCapturePersistsRawWithoutModelAndIsIdempotent(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	req := &memorypkg.CaptureRequest{
		IdempotencyKey: "batch:test-1",
		Host:           memorypkg.HostCodex,
		AgentID:        "codex",
		SessionID:      "session-1",
		Messages: []memorypkg.Turn{{
			UserInput: "run tests", ConversationAt: "2026-12-24T10:00:00+08:00",
			AgentResponse: "tests pass",
			Execution: []memorypkg.ExecutionItem{
				{Type: "test", Command: "go test ./...", Status: "completed"},
				{Type: "read", Path: "a.go"},
			},
			Attachments: []memorypkg.Attachment{{Count: 1, Filename: "diagram.png", MimeType: "image/png"}},
		}},
	}
	receipt, err := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if err != nil {
		t.Fatalf("SaveMemoryCapture: %+v", err)
	}
	if receipt.Type != "raw" || receipt.Status != "saved" || receipt.Deduplicated {
		t.Fatalf("receipt = %+v", receipt)
	}
	docID := "mem-1_" + receipt.ID
	row := eng.rows[docID]
	if row == nil {
		t.Fatal("raw document not stored")
	}
	content := memoryStringParam(row["content"])
	for _, want := range []string{"User Input: run tests", "Agent Response: tests pass", "[test] completed: go test ./...", "[read] a.go", "User Attachments: count=1, diagram.png, image/png"} {
		if !strings.Contains(content, want) {
			t.Fatalf("raw content missing %q:\n%s", want, content)
		}
	}
	if memoryStringParam(row["origin"]) != "hook" || memoryStringParam(row["raw_input_json"]) == "" ||
		memoryStringParam(row["capture_key"]) == "" || memoryStringParam(row["payload_hash"]) == "" {
		t.Fatalf("raw metadata missing: %+v", row)
	}
	rawID, _ := memorypkg.ParseRecordID(receipt.ID)
	var tasks []entity.MemoryTask
	if err := db.Where("memory_id = ?", "mem-1").Find(&tasks).Error; err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].Kind != entity.MemoryTaskKindVectorize || tasks[0].State != entity.MemoryTaskStatePending ||
		tasks[0].SourceID != rawID || tasks[0].Input["raw_source"] != true {
		t.Fatalf("raw-only capture tasks = %+v", tasks)
	}
	if len(eng.storeSizes) == 0 || eng.storeSizes[0] <= 0 {
		t.Fatalf("create store sizes = %v", eng.storeSizes)
	}

	// Same key and payload returns the same raw id and deduplicates.
	again, err := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if err != nil || again.ID != receipt.ID || !again.Deduplicated {
		t.Fatalf("replay = %+v, err %+v", again, err)
	}
	var replayTaskCount int64
	db.Model(&entity.MemoryTask{}).Where("memory_id = ?", "mem-1").Count(&replayTaskCount)
	if replayTaskCount != 1 {
		t.Fatalf("replay duplicated tasks: %d", replayTaskCount)
	}
	// Same key different payload is a conflict.
	conflict := *req
	conflict.Messages = append([]memorypkg.Turn(nil), req.Messages...)
	conflict.Messages[0].AgentResponse = "different"
	if _, err := svc.SaveMemoryCapture(ctx, "mem-1", &conflict); err == nil || err.Code != memorypkg.ErrIdempotency {
		t.Fatalf("conflict err = %+v", err)
	}
	// New key saves a new raw id.
	other := *req
	other.IdempotencyKey = "batch:test-2"
	receipt2, err := svc.SaveMemoryCapture(ctx, "mem-1", &other)
	if err != nil || receipt2.ID == receipt.ID {
		t.Fatalf("second receipt = %+v, err %+v", receipt2, err)
	}
	// A keyed query failure is retryable and must not be treated as a miss or
	// insert a duplicate Raw document.
	eng.searchErr = context.DeadlineExceeded
	beforeFailureRows := len(eng.rows)
	failedReq := *req
	failedReq.IdempotencyKey = "batch:test-query-failure"
	if _, queryErr := svc.SaveMemoryCapture(ctx, "mem-1", &failedReq); queryErr == nil || !queryErr.Retryable {
		t.Fatalf("query failure err = %+v", queryErr)
	}
	if len(eng.rows) != beforeFailureRows {
		t.Fatal("query failure was treated as a miss and wrote a duplicate Raw")
	}
	eng.searchErr = nil

	// Agent raw search works offline and browse returns newest first.
	resp, sErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Types: []string{memorypkg.MessageTypeRaw}, Query: "tests", Limit: 10, PreviewChars: 20})
	if sErr != nil || len(resp.Results) != 2 || resp.Results[0].ID == "" || !resp.Results[0].Truncated {
		t.Fatalf("raw search = %+v, err %+v", resp, sErr)
	}
	browse, sErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Query: "", Limit: 10, PreviewChars: 1000})
	if sErr != nil || len(browse.Results) != 2 || browse.Results[0].Truncated || (browse.Results[0].ID != receipt.ID && browse.Results[0].ID != receipt2.ID) {
		t.Fatalf("raw browse = %+v, err %+v", browse, sErr)
	}
	// Default scope for a Raw-only memory is raw.
	def, sErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Query: "", Limit: 10})
	if sErr != nil || def.Results[0].Type != "raw" {
		t.Fatalf("raw default = %+v, err %+v", def, sErr)
	}
	// Explicit facts scope is disabled.
	if _, sErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Types: []string{memorypkg.MessageTypeFacts, memorypkg.MessageTypeObservation}}); sErr == nil || sErr.Code != memorypkg.ErrPipelineDisabled {
		t.Fatalf("facts scope err = %+v", sErr)
	}
	// Detail reads use the stored Raw document.
	rec, gErr := svc.GetMemoryRecord(ctx, "mem-1", receipt.ID)
	if gErr != nil || rec.Type != "raw" || !strings.Contains(rec.Content, "run tests") {
		t.Fatalf("get = %+v, err %+v", rec, gErr)
	}
}

func TestMemoryCaptureFactsTaskDocumentVisibilityAndFailClosed(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	ctx := memoryOwnerCtx()
	req := &memorypkg.CaptureRequest{
		IdempotencyKey: "batch:facts", Host: memorypkg.HostDSH, AgentID: "dsh", SessionID: "s-1",
		Messages: []memorypkg.Turn{{
			UserInput: "deploy", ConversationAt: "2026-12-24T11:00:00Z", AgentResponse: "done",
			TurnStatus: memorypkg.TurnStatusInterrupted,
			Execution:  []memorypkg.ExecutionItem{{Type: "test", Command: "go test", Status: "failed", Error: "boom"}},
		}},
	}
	receipt, err := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if err != nil {
		t.Fatalf("SaveMemoryCapture: %+v", err)
	}
	var tasks []entity.MemoryTask
	if err := db.Where("memory_id = ?", "mem-1").Find(&tasks).Error; err != nil {
		t.Fatal(err)
	}
	var extractTask, vectorTask *entity.MemoryTask
	for i := range tasks {
		switch tasks[i].Kind {
		case entity.MemoryTaskKindExtract:
			extractTask = &tasks[i]
		case entity.MemoryTaskKindVectorize:
			vectorTask = &tasks[i]
		}
	}
	if extractTask == nil || vectorTask == nil {
		t.Fatalf("capture tasks = %+v, want independent extract and vectorize", tasks)
	}
	if extractTask.State != entity.MemoryTaskStatePending || extractTask.Input["raw_source"] != true || extractTask.Input["host"] != req.Host ||
		extractTask.Input["origin"] != memorypkg.OriginHook || extractTask.Input["user_id"] != "user-1" ||
		extractTask.Input["agent_id"] != "dsh" || extractTask.Input["session_id"] != "s-1" {
		t.Fatalf("extract task = %+v input=%+v", extractTask, extractTask.Input)
	}

	for _, job := range tasks {
		for _, key := range []string{"turns", "user_input", "agent_response"} {
			if _, exists := job.Input[key]; exists {
				t.Errorf("%s job copied %s from Raw", job.Kind, key)
			}
		}
	}
	rawID, _ := memorypkg.ParseRecordID(receipt.ID)
	rawDocID := memoryRawSourceID("mem-1", rawID)
	var stored storedRawCapture
	if decodeErr := json.Unmarshal([]byte(memoryStringParam(eng.rows[rawDocID]["raw_input_json"])), &stored); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if stored.Origin != memorypkg.OriginHook || stored.Host != req.Host || len(stored.Turns) != 1 || len(stored.Turns[0].Execution) != 1 || stored.Turns[0].TurnStatus != memorypkg.TurnStatusInterrupted {
		t.Fatal("Raw lost the interrupted turn's attribution or evidence")
	}
	// Ordinary status disable/restore and forget update the Raw document itself.
	if ok, err := svc.UpdateMessageStatus(ctx, "mem-1", rawID, false); !ok || err != nil {
		t.Fatalf("disable: ok=%t err=%v", ok, err)
	}
	if memoryRecordVisible(eng.rows[rawDocID]) {
		t.Fatal("disabled Raw document remained visible")
	}
	if _, err := svc.GetMemoryRecord(ctx, "mem-1", receipt.ID); err == nil || err.Code != memorypkg.ErrNotFound {
		t.Fatalf("disabled get err = %+v", err)
	}
	if ok, err := svc.UpdateMessageStatus(ctx, "mem-1", rawID, true); !ok || err != nil {
		t.Fatalf("restore: ok=%t err=%v", ok, err)
	}
	if !memoryRecordVisible(eng.rows[rawDocID]) {
		t.Fatal("restored Raw document stayed hidden")
	}
	if err := svc.ForgetMessage(ctx, "mem-1", rawID); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if _, err := svc.GetMemoryRecord(ctx, "mem-1", receipt.ID); err == nil || err.Code != memorypkg.ErrNotFound {
		t.Fatalf("forgotten get err = %+v", err)
	}
	if strings.TrimSpace(memoryStringParam(eng.rows[rawDocID]["forget_at"])) == "" {
		t.Fatal("forget_at was not written to the Raw document")
	}
	// Both old extraction and vectorization tasks fail closed without a model
	// call and without deleting the retained Raw body.
	msgSvc := NewMemoryMessageService(svc)
	_, runErr := msgSvc.HandleSaveToMemoryTask(ctx, extractTask.TaskID, "worker")
	if runErr == nil || !strings.Contains(runErr.Error(), "hidden") && !strings.Contains(runErr.Error(), "forgotten") && !strings.Contains(runErr.Error(), "Raw source") {
		t.Fatalf("withdrawn task run err = %v", runErr)
	}
	var failed entity.MemoryTask
	if err := db.Where("task_id = ?", extractTask.TaskID).Take(&failed).Error; err != nil {
		t.Fatal(err)
	}
	if failed.State != entity.MemoryTaskStateFailed {
		t.Fatalf("extract task state after withdrawn source = %s (%s)", failed.State, failed.LastError)
	}
	if _, runErr := msgSvc.HandleSaveToMemoryTask(ctx, vectorTask.TaskID, "worker-vector"); runErr == nil {
		t.Fatal("vectorize task succeeded on a forgotten Raw")
	}
	var failedVector entity.MemoryTask
	if err := db.Where("task_id = ?", vectorTask.TaskID).Take(&failedVector).Error; err != nil {
		t.Fatal(err)
	}
	if failedVector.State != entity.MemoryTaskStateFailed {
		t.Fatalf("vectorize task state after withdrawn source = %s (%s)", failedVector.State, failedVector.LastError)
	}
	if len(eng.updates) == 0 {
		t.Fatal("expected message status updates from disable/restore")
	}
}

func TestMemoryCaptureInfinityRetryUsesMemoryTable(t *testing.T) {
	_, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "infinity")
	req := &memorypkg.CaptureRequest{IdempotencyKey: "batch:retry", Host: "codex", AgentID: "a", SessionID: "s", Messages: []memorypkg.Turn{{UserInput: "x", AgentResponse: "y", ConversationAt: "2026-12-24T10:00:00Z"}}}
	first, err := svc.SaveMemoryCapture(memoryOwnerCtx(), "mem-1", req)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := svc.SaveMemoryCapture(memoryOwnerCtx(), "mem-1", req)
	if err != nil || !retry.Deduplicated || retry.ID != first.ID {
		t.Fatalf("retry = %+v, err = %v", retry, err)
	}
	search := eng.captureSearch
	if search == nil || !slices.Equal(search.IndexNames, []string{MemoryIndexName("user-1") + "_mem-1"}) {
		t.Fatalf("unexpected capture search: %+v", search)
	}
	for _, field := range []string{"message_id", "memory_id", "message_type", "status", "forget_at", "capture_key", "payload_hash"} {
		if !slices.Contains(search.SelectFields, field) {
			t.Errorf("capture lookup missing %q", field)
		}
	}
}

func TestMemoryCaptureRejectsEngineWithoutAsyncRawAndChecksAccess(t *testing.T) {
	_, svc, _ := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "infinity")
	req := &memorypkg.CaptureRequest{IdempotencyKey: "k1", Host: "codex", AgentID: "a", SessionID: "s", Messages: []memorypkg.Turn{{UserInput: "x", AgentResponse: "y", ConversationAt: "2026-12-24T10:00:00Z"}}}
	// Infinity is supported; a foreign identity is denied.
	foreign := permission.WithIdentity(context.Background(), "user-2", "tenant-1")
	if _, err := svc.SaveMemoryCapture(foreign, "mem-1", req); err == nil || err.Code == "" {
		t.Fatalf("foreign access err = %+v", err)
	}
	svc2 := NewMemoryService(svc.db, newMemoryTestDocEngine("fake"))
	if _, err := svc2.SaveMemoryCapture(memoryOwnerCtx(), "mem-1", req); err == nil || err.Code != memorypkg.ErrUnavailable {
		t.Fatalf("unsupported engine err = %+v", err)
	}
}

func TestAgentRawVectorSizeOfflineResolution(t *testing.T) {
	_, svc, _ := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	var mem entity.Memory
	if err := svc.db.Where("id = ?", "mem-1").Take(&mem).Error; err != nil {
		t.Fatal(err)
	}
	size, err := svc.resolveRawVectorSize(memoryOwnerCtx(), &mem)
	if err != nil || size <= 0 {
		t.Fatalf("vector size = %d, err %v", size, err)
	}
	if _, err := rawVectorSize(&models.ModelInfo{}); err == nil {
		t.Fatal("empty catalog accepted")
	}
}

func TestMemoryCaptureFactsExtractionFromRawSource(t *testing.T) {
	t.Setenv("ALLOW_ANY_HOST", "1")
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	embedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input []string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		data := make([]map[string]any, 0, len(req.Input))
		for i := range req.Input {
			data = append(data, map[string]any{"object": "embedding", "index": i, "embedding": make([]float64, 4096)})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "embed", "object": "list", "model": "Qwen/Qwen3-VL-Embedding-8B", "data": data,
			"usage": map[string]any{"prompt_tokens": 1, "total_tokens": 1},
		})
	}))
	defer embedServer.Close()
	if err := db.Model(&entity.TenantModelInstance{}).Where("id = ?", "inst-agent").
		Update("extra", `{"base_url":"`+embedServer.URL+`/v1"}`).Error; err != nil {
		t.Fatal(err)
	}
	chat := &memoryCompileTestChat{reply: `{"items":[{"name":"The team decided to move the launch to Kyoto in April 2026.","description":"We decided to move the launch to Kyoto in April.","fact_type":"world","fact_kind":"event","occurred_start":"2026-04-01","occurred_end":"2026-04-30","entities":["team","Kyoto","launch"]}]}`}
	kccommon.SetDepsResolver(func(context.Context, string, string, string) (kccommon.Deps, error) {
		return kccommon.Deps{Chat: chat, Embed: memoryCompileTestEmbedder{}}, nil
	})
	t.Cleanup(func() { kccommon.SetDepsResolver(nil) })
	ctx := memoryOwnerCtx()
	req := &memorypkg.CaptureRequest{
		IdempotencyKey: "batch:extract", Host: "codex", AgentID: "codex", SessionID: "s-extract",
		Messages: []memorypkg.Turn{{
			UserInput:      "We decided to move the launch to Kyoto in April. Temporarily read secret.go.",
			ConversationAt: "2026-12-24T10:00:00+08:00", AgentResponse: "Recorded.",
			Execution:   []memorypkg.ExecutionItem{{Type: "read", Path: "secret.go"}, {Type: "test", Command: "go test ./...", Status: "completed"}},
			Attachments: []memorypkg.Attachment{{Filename: "plan.png", MimeType: "image/png", Count: 1}},
		}},
	}
	receipt, err := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if err != nil {
		t.Fatalf("SaveMemoryCapture: %+v", err)
	}
	var task entity.MemoryTask
	if err := db.Where("memory_id = ? AND kind = ?", "mem-1", entity.MemoryTaskKindExtract).Take(&task).Error; err != nil {
		t.Fatal(err)
	}
	var vectorTask entity.MemoryTask
	if err := db.Where("memory_id = ? AND kind = ?", "mem-1", entity.MemoryTaskKindVectorize).Take(&vectorTask).Error; err != nil {
		t.Fatal(err)
	}
	msgSvc := NewMemoryMessageService(svc)
	msgSvc.taskPublisher = &recordingTaskPublisher{}
	// Running vectorize alone must not complete/extract Facts or touch the
	// independent extract task.
	if disposition, runErr := msgSvc.HandleSaveToMemoryTask(ctx, vectorTask.TaskID, "worker-vector"); runErr != nil || disposition != MemoryTaskAcknowledge {
		t.Fatalf("vectorize task disposition=%v err=%v", disposition, runErr)
	}
	if err := db.Where("task_id = ?", task.TaskID).Take(&task).Error; err != nil {
		t.Fatal(err)
	}
	if task.State != entity.MemoryTaskStatePending || task.AttemptCount != 0 {
		t.Fatalf("vectorize changed extract task = %+v", task)
	}
	for _, row := range eng.rows {
		if memoryStringParam(row["message_type"]) == "memory_facts" {
			t.Fatalf("vectorize triggered Facts extraction: %+v", row)
		}
	}
	disposition, runErr := msgSvc.HandleSaveToMemoryTask(ctx, task.TaskID, "worker-extract")
	if runErr != nil || disposition != MemoryTaskAcknowledge {
		t.Fatalf("HandleSaveToMemoryTask disposition=%v err=%v", disposition, runErr)
	}
	var finished entity.MemoryTask
	if err := db.Where("task_id = ?", task.TaskID).Take(&finished).Error; err != nil {
		t.Fatal(err)
	}
	if finished.State != entity.MemoryTaskStateCompleted {
		t.Fatalf("task state = %s (%s)", finished.State, finished.LastError)
	}
	if len(chat.requests) == 0 {
		t.Fatal("Facts extraction never called the chat model")
	}
	foundFact := false
	for _, row := range eng.rows {
		if memoryStringParam(row["message_type"]) == "memory_facts" && strings.Contains(memoryStringParam(row["content"]), "Kyoto") {
			foundFact = true
			if memoryStringParam(row["source_id"]) == "" {
				t.Fatalf("fact row missing source id: %+v", row)
			}
		}
	}
	if !foundFact {
		t.Fatalf("no fact row stored from raw source; rows=%+v", eng.rows)
	}
	// Raw-only facts pipeline stays empty; default search on facts-enabled memory
	// returns the extracted fact.
	res, agentErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Query: "", Limit: 10, PreviewChars: 200})
	if agentErr != nil {
		t.Fatalf("facts default search: %+v", agentErr)
	}
	foundType := false
	for _, item := range res.Results {
		if item.Type == memorypkg.RecordTypeFact || item.Type == memorypkg.RecordTypeObservation {
			foundType = true
		}
	}
	if !foundType {
		t.Fatalf("facts default search returned no fact rows: %+v (receipt=%s)", res, receipt.ID)
	}
}

func TestMemoryCaptureVectorizeTaskSuccessRetryAndExhaustion(t *testing.T) {
	t.Setenv("ALLOW_ANY_HOST", "1")
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	failEmbed := false
	embedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failEmbed {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		var req struct {
			Input []string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		data := make([]map[string]any, 0, len(req.Input))
		for i := range req.Input {
			vec := make([]float64, 4096)
			vec[0] = 0.5
			data = append(data, map[string]any{"object": "embedding", "index": i, "embedding": vec})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "embed", "object": "list", "model": "Qwen/Qwen3-VL-Embedding-8B", "data": data,
			"usage": map[string]any{"prompt_tokens": 1, "total_tokens": 1},
		})
	}))
	defer embedServer.Close()
	if err := db.Model(&entity.TenantModelInstance{}).Where("id = ?", "inst-agent").
		Update("extra", `{"base_url":"`+embedServer.URL+`/v1"}`).Error; err != nil {
		t.Fatal(err)
	}
	ctx := memoryOwnerCtx()
	mkReq := func(key, text string) *memorypkg.CaptureRequest {
		return &memorypkg.CaptureRequest{
			IdempotencyKey: key, Host: "codex", AgentID: "codex", SessionID: "s-vector",
			Messages: []memorypkg.Turn{{UserInput: text, AgentResponse: "ok", ConversationAt: "2026-12-24T10:00:00Z"}},
		}
	}
	first, err := svc.SaveMemoryCapture(ctx, "mem-1", mkReq("batch:vec-1", "first vector turn Kyoto"))
	if err != nil {
		t.Fatalf("capture first: %+v", err)
	}
	firstID, _ := memorypkg.ParseRecordID(first.ID)
	firstDocID := memoryRawSourceID("mem-1", firstID)
	firstRow := cloneMemoryTestRow(eng.rows[firstDocID])
	var vectorTask entity.MemoryTask
	if err := db.Where("memory_id = ? AND kind = ?", "mem-1", entity.MemoryTaskKindVectorize).Take(&vectorTask).Error; err != nil {
		t.Fatalf("vectorize task missing: %v", err)
	}
	msgSvc := NewMemoryMessageService(svc)
	msgSvc.taskPublisher = &recordingTaskPublisher{}
	disposition, runErr := msgSvc.HandleSaveToMemoryTask(ctx, vectorTask.TaskID, "worker-vector")
	if runErr != nil || disposition != MemoryTaskAcknowledge {
		t.Fatalf("vectorize task disposition=%v err=%v", disposition, runErr)
	}
	var done entity.MemoryTask
	if err := db.Where("task_id = ?", vectorTask.TaskID).Take(&done).Error; err != nil || done.State != entity.MemoryTaskStateCompleted {
		t.Fatalf("vectorize task after success = %+v err=%v", done, err)
	}
	if memoryStringParam(eng.rows[firstDocID]["content"]) != memoryStringParam(firstRow["content"]) {
		t.Fatal("vectorize replaced the Raw content")
	}
	foundVector := false
	for _, update := range eng.updates {
		if vec, ok := update[common.VectorColumnName(4096)].([]float64); ok && len(vec) == 4096 {
			foundVector = true
		}
	}
	if !foundVector {
		t.Fatal("vector column was not written onto the same Raw document")
	}
	var taskCount int64
	db.Model(&entity.MemoryTask{}).Where("memory_id = ?", "mem-1").Count(&taskCount)
	if taskCount != 1 {
		t.Fatalf("raw-only capture tasks = %d, want one vectorize task", taskCount)
	}
	if again, againErr := svc.SaveMemoryCapture(ctx, "mem-1", mkReq("batch:vec-1", "first vector turn Kyoto")); againErr != nil || !again.Deduplicated || again.ID != first.ID {
		t.Fatalf("replay = %+v err=%+v", again, againErr)
	}
	db.Model(&entity.MemoryTask{}).Where("memory_id = ?", "mem-1").Count(&taskCount)
	if taskCount != 1 {
		t.Fatalf("replay duplicated vectorize task: %d", taskCount)
	}

	// A failing embedding endpoint keeps the Raw readable, schedules a bounded
	// retry on the vectorize task, and exhausts into a terminal failure without
	// rewriting or deleting the Raw body.
	failEmbed = true
	second, err := svc.SaveMemoryCapture(ctx, "mem-1", mkReq("batch:vec-2", "second vector turn"))
	if err != nil {
		t.Fatalf("capture second: %+v", err)
	}
	secondID, _ := memorypkg.ParseRecordID(second.ID)
	secondDocID := memoryRawSourceID("mem-1", secondID)
	var secondTask entity.MemoryTask
	if err := db.Where("memory_id = ? AND source_id = ? AND kind = ?", "mem-1", secondID, entity.MemoryTaskKindVectorize).Take(&secondTask).Error; err != nil {
		t.Fatal(err)
	}
	disposition, runErr = msgSvc.HandleSaveToMemoryTask(ctx, secondTask.TaskID, "worker-vector-fail")
	if runErr == nil || disposition != MemoryTaskAcknowledge {
		t.Fatalf("failing vectorize disposition=%v err=%v", disposition, runErr)
	}
	var retryTask entity.MemoryTask
	if err := db.Where("task_id = ?", secondTask.TaskID).Take(&retryTask).Error; err != nil {
		t.Fatal(err)
	}
	if retryTask.State != entity.MemoryTaskStatePending || retryTask.AttemptCount != 1 || retryTask.NextRetryAt == nil || retryTask.LastError == "" {
		t.Fatalf("retry task = %+v", retryTask)
	}
	rec, getErr := svc.GetMemoryRecord(ctx, "mem-1", second.ID)
	if getErr != nil || !strings.Contains(rec.Content, "second vector turn") {
		t.Fatalf("raw unreadable while vector retry pending: %+v %+v", rec, getErr)
	}
	if err := db.Model(&entity.MemoryTask{}).Where("task_id = ?", secondTask.TaskID).
		Updates(map[string]any{"attempt_count": 9, "next_retry_at": nil}).Error; err != nil {
		t.Fatal(err)
	}
	disposition, runErr = msgSvc.HandleSaveToMemoryTask(ctx, secondTask.TaskID, "worker-vector-final")
	if runErr == nil || disposition != MemoryTaskAcknowledge {
		t.Fatalf("exhausted vectorize disposition=%v err=%v", disposition, runErr)
	}
	var failedVector entity.MemoryTask
	if err := db.Where("task_id = ?", secondTask.TaskID).Take(&failedVector).Error; err != nil || failedVector.State != entity.MemoryTaskStateFailed {
		t.Fatalf("failed vectorize task = %+v err=%v", failedVector, err)
	}
	if got := memoryStringParam(eng.rows[secondDocID]["content"]); !strings.Contains(got, "second vector turn") {
		t.Fatalf("Raw body lost after vector failure: %q", got)
	}
	beforeReplay := len(eng.rows)
	if replay, replayErr := svc.SaveMemoryCapture(ctx, "mem-1", mkReq("batch:vec-2", "second vector turn")); replayErr != nil || !replay.Deduplicated || replay.ID != second.ID {
		t.Fatalf("replay after exhaustion = %+v err=%+v", replay, replayErr)
	}
	if len(eng.rows) != beforeReplay {
		t.Fatal("replay after vector exhaustion re-created Raw")
	}
}

func TestMemoryCaptureReplayRepairsMissingTasksAndKeyScopes(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	ctx := memoryOwnerCtx()
	var secondMemory entity.Memory
	if err := db.Where("id = ?", "mem-1").Take(&secondMemory).Error; err != nil {
		t.Fatal(err)
	}
	secondMemory.ID = "mem-2"
	secondMemory.Name = "second"
	if err := db.Create(&secondMemory).Error; err != nil {
		t.Fatal(err)
	}
	req := &memorypkg.CaptureRequest{
		IdempotencyKey: "batch:repair", Host: "codex", AgentID: "codex", SessionID: "s-repair",
		Messages: []memorypkg.Turn{{UserInput: "repair tasks", AgentResponse: "ok", ConversationAt: "2026-12-24T10:00:00Z"}},
	}
	first, err := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if err != nil {
		t.Fatalf("SaveMemoryCapture: %+v", err)
	}
	if err := db.Where("memory_id = ?", "mem-1").Delete(&entity.MemoryTask{}).Error; err != nil {
		t.Fatal(err)
	}
	beforeRows := len(eng.rows)
	replayed, replayErr := svc.SaveMemoryCapture(ctx, "mem-1", req)
	if replayErr != nil || !replayed.Deduplicated || replayed.ID != first.ID {
		t.Fatalf("replay repair = %+v err=%+v", replayed, replayErr)
	}
	if len(eng.rows) != beforeRows {
		t.Fatalf("replay repair changed Raw rows: %d -> %d", beforeRows, len(eng.rows))
	}
	var tasks []entity.MemoryTask
	if err := db.Where("memory_id = ? AND source_id = ?", "mem-1", mustParseRawID(t, first.ID)).Order("kind").Find(&tasks).Error; err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 || tasks[0].Kind != entity.MemoryTaskKindExtract || tasks[1].Kind != entity.MemoryTaskKindVectorize {
		t.Fatalf("repaired tasks = %+v", tasks)
	}
	// Same external key in another memory is scoped by target memory and yields
	// an independent Raw document with its own capture_key.
	second, err := svc.SaveMemoryCapture(ctx, "mem-2", req)
	if err != nil || second.ID == first.ID || second.Deduplicated {
		t.Fatalf("second memory capture = %+v err=%+v", second, err)
	}
	firstDoc, secondDoc := eng.rows[memoryRawSourceID("mem-1", mustParseRawID(t, first.ID))], eng.rows[memoryRawSourceID("mem-2", mustParseRawID(t, second.ID))]
	if memoryStringParam(firstDoc["capture_key"]) == "" || memoryStringParam(firstDoc["capture_key"]) == memoryStringParam(secondDoc["capture_key"]) {
		t.Fatalf("capture keys not scoped by memory: %q vs %q", firstDoc["capture_key"], secondDoc["capture_key"])
	}
	// Replaying onto a disabled Raw is refused without resurrecting or adding a
	// duplicate document.
	if ok, err := svc.UpdateMessageStatus(ctx, "mem-1", mustParseRawID(t, first.ID), false); !ok || err != nil {
		t.Fatalf("disable: ok=%t err=%v", ok, err)
	}
	rowsBefore := len(eng.rows)
	if _, err := svc.SaveMemoryCapture(ctx, "mem-1", req); err == nil || err.Code != memorypkg.ErrNotFound {
		t.Fatalf("disabled replay err = %+v", err)
	}
	if len(eng.rows) != rowsBefore {
		t.Fatal("disabled replay re-created Raw")
	}
}

func mustParseRawID(t *testing.T, raw string) int64 {
	t.Helper()
	id, ok := memorypkg.ParseRecordID(raw)
	if !ok {
		t.Fatalf("invalid raw id %q", raw)
	}
	return id
}

func TestMemoryRetrieveHostOfflineRawVisibilityAndFactsDisabled(t *testing.T) {
	_, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	mk := func(key, host, text string) *memorypkg.CaptureRequest {
		return &memorypkg.CaptureRequest{
			IdempotencyKey: key, Host: host, AgentID: host, SessionID: "s-" + host,
			Messages: []memorypkg.Turn{{UserInput: text, AgentResponse: "ok", ConversationAt: "2026-12-24T10:00:00Z"}},
		}
	}
	codex, capErr := svc.SaveMemoryCapture(ctx, "mem-1", mk("batch:scope-codex", memorypkg.HostCodex, "codex alpha"))
	if capErr != nil {
		t.Fatalf("capture codex: %+v", capErr)
	}
	workbuddy, capErr := svc.SaveMemoryCapture(ctx, "mem-1", mk("batch:scope-wb", memorypkg.HostWorkBuddy, "workbuddy beta"))
	if capErr != nil {
		t.Fatalf("capture workbuddy: %+v", capErr)
	}
	bmd25 := "bm25"
	rows, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{
		Query: "alpha", Types: []string{memorypkg.MessageTypeRaw}, Host: memorypkg.HostCodex, Limit: 10,
		Overrides: MemoryRetrieveOverrides{Arms: &bmd25},
	})
	if err != nil || code != common.CodeSuccess || len(rows) != 1 || memoryRecordIDString(rows[0], 0) != codex.ID {
		t.Fatalf("offline raw keyword host filter rows=%v code=%v err=%v", rows, code, err)
	}
	recent, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{
		Types: []string{memorypkg.MessageTypeRaw}, Host: memorypkg.HostWorkBuddy, Limit: 10,
	})
	if err != nil || code != common.CodeSuccess || len(recent) != 1 || memoryRecordIDString(recent[0], 0) != workbuddy.ID {
		t.Fatalf("empty-query recent host filter rows=%v code=%v err=%v", recent, code, err)
	}
	// Normal document status/forget fields hide withdrawn Raw rows.
	codexID, _ := memorypkg.ParseRecordID(codex.ID)
	if ok, err := svc.UpdateMessageStatus(ctx, "mem-1", codexID, false); !ok || err != nil {
		t.Fatalf("disable raw: ok=%t err=%v", ok, err)
	}
	allRecent, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{
		Types: []string{memorypkg.MessageTypeRaw}, Limit: 10,
	})
	if err != nil || code != common.CodeSuccess || len(allRecent) != 1 {
		t.Fatalf("disabled raw remained searchable: rows=%v code=%v err=%v", allRecent, code, err)
	}
	if _, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{
		Types: []string{memorypkg.MessageTypeRaw}, Limit: 10,
	}); err != nil || code != common.CodeSuccess {
		t.Fatalf("retrieve after disable code=%v err=%v", code, err)
	}
	if _, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{
		Types: []string{memorypkg.MessageTypeFacts, memorypkg.MessageTypeObservation}, Limit: 10,
	}); err == nil || code != common.CodeConflict || !strings.Contains(err.Error(), "Facts pipeline is disabled") {
		t.Fatalf("facts-disabled retrieve code=%v err=%v", code, err)
	}
	if _, getErr := svc.GetMemoryRecord(ctx, "mem-1", codex.ID); getErr == nil || getErr.Code != memorypkg.ErrNotFound {
		t.Fatalf("disabled raw record get err = %+v", getErr)
	}
	// GetMessageContent keeps ordinary content behavior and never exposes
	// raw_input_json, even for a row carrying forget_at.
	ordinaryID := int64(999)
	eng.rows[memoryRawSourceID("mem-1", ordinaryID)] = map[string]any{
		"message_id": ordinaryID, "message_type": "raw", "content": "ordinary content",
		"forget_at": "2026-12-24 10:00:00", "status": true, "raw_input_json": `{"secret":"hidden"}`,
	}
	content, getErr := svc.GetMessageContent(ctx, "mem-1", ordinaryID)
	if getErr != nil || memoryStringParam(content["content"]) != "ordinary content" {
		t.Fatalf("ordinary content read = %v, err %v", content, getErr)
	}
	if _, leaked := content["raw_input_json"]; leaked {
		t.Fatalf("content response leaked raw_input_json: %v", content)
	}
	workID, _ := memorypkg.ParseRecordID(workbuddy.ID)
	content, getErr = svc.GetMessageContent(ctx, "mem-1", workID)
	if getErr != nil || memoryStringParam(content["content"]) == "" {
		t.Fatalf("visible hook content read = %v, err %v", content, getErr)
	}
	for _, field := range []string{"raw_input_json", "capture_key", "payload_hash"} {
		if _, leaked := content[field]; leaked {
			t.Errorf("hook content response leaked %s", field)
		}
	}
}

func TestMemoryRetrieveVisibleRawPages(t *testing.T) {
	_, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw), "elasticsearch")
	ctx := memoryOwnerCtx()
	for id := int64(1); id <= 4; id++ {
		key := memoryRawSourceID("mem-1", id)
		eng.rows[key] = map[string]any{"message_id": id, "message_type": "raw", "memory_id": "mem-1", "status": true, "content": "meeting " + key, "valid_at": "2026-12-24 10:00:00"}
		if id == 3 {
			eng.rows[key]["status"] = false
		}
		if id == 4 {
			eng.rows[key]["forget_at"] = "2026-12-24 10:00:00"
		}
	}
	bm25 := "bm25"
	for _, query := range []string{"", "meeting"} {
		for offset, want := range []string{"2", "1", ""} {
			rows, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{Types: []string{"raw"}, Query: query, Limit: 1, Offset: offset, Overrides: MemoryRetrieveOverrides{Arms: &bm25}})
			if err != nil || code != common.CodeSuccess {
				t.Fatalf("query %q offset %d: %v (%v)", query, offset, err, code)
			}
			if want == "" && len(rows) == 0 {
				continue
			}
			if len(rows) != 1 || memoryRecordIDString(rows[0], 0) != want {
				t.Fatalf("query %q offset %d: expected %q, got %v", query, offset, want, rows)
			}
		}
	}
	result, searchErr := svc.SearchMemoryRecords(ctx, "mem-1", &memorypkg.SearchRequest{Types: []string{"raw"}, Limit: 1})
	if searchErr != nil || len(result.Results) != 1 || result.Results[0].ID != "2" {
		t.Fatalf("recent Raw page: %+v, %v", result, searchErr)
	}
	for _, types := range [][]string{{"raw", "memory_facts", "observation"}, {"observation", "memory_facts", "raw"}} {
		rows, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{Types: types, Limit: 10})
		if err != nil || code != common.CodeSuccess || len(rows) != 2 {
			t.Fatalf("mixed %v: %v code=%v err=%v", types, rows, code, err)
		}
	}
	if _, code, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{Types: []string{"observation", "memory_facts"}}); err == nil || code != common.CodeConflict {
		t.Fatalf("disabled Facts pair: %v %v", code, err)
	}
}

func TestMemoryObservationSourcesOnRetrieveAndRead(t *testing.T) {
	_, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	ctx := memoryOwnerCtx()
	eng.rows["mem-1_20"] = map[string]any{"memory_id": "mem-1", "message_id": 20, "message_type": "observation", "status": true, "content": "meeting", "meta": `{"source_ids":[11,12]}`}
	for _, id := range []int64{11, 12} {
		eng.rows[memoryRawSourceID("mem-1", id)] = map[string]any{"memory_id": "mem-1", "message_id": id, "message_type": "memory_facts", "status": true, "source_id": id - 10, "content": "decision"}
	}
	eng.rows["mem-1_1"] = map[string]any{"memory_id": "mem-1", "message_id": 1, "message_type": "raw", "status": true, "content": "visible raw"}
	eng.rows["mem-1_2"] = map[string]any{"memory_id": "mem-1", "message_id": 2, "message_type": "raw", "status": true, "forget_at": "2026-12-24 10:00:00", "content": "forgotten raw"}
	check := func(row map[string]any) {
		t.Helper()
		data, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			Sources []memorypkg.ObservationSource `json:"sources"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		src := wire.Sources
		if len(src) != 2 || src[0].FactID != "11" || src[0].RawID != "1" || src[1].FactID != "12" || src[1].RawID != "" {
			t.Fatalf("unexpected observation: %s", data)
		}
	}
	arms := "bm25"
	for _, q := range []string{"", "meeting"} {
		rows, _, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{Types: []string{"memory_facts", "observation"}, Query: q, Limit: 10, Overrides: MemoryRetrieveOverrides{Arms: &arms}})
		if err != nil || len(rows) == 0 {
			t.Fatalf("query %q: %v %v", q, rows, err)
		}
		found := false
		for _, row := range rows {
			if row["message_type"] == "observation" {
				check(row)
				found = true
			}
		}
		if !found {
			t.Fatalf("missing observation in %v", rows)
		}
	}
	row, err := svc.GetMessageContent(ctx, "mem-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	check(row)
}

func TestMemoryRawVisibilityQueryCount(t *testing.T) {
	db, svc, eng := setupMemoryCaptureTest(t, int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts), "elasticsearch")
	ctx := memoryOwnerCtx()
	for id := int64(1); id <= 100; id++ {
		eng.rows[memoryRawSourceID("mem-1", id)] = map[string]any{"memory_id": "mem-1", "message_type": "raw", "message_id": id, "status": true, "content": "meeting"}
		eng.rows[memoryRawSourceID("mem-1", id+100)] = map[string]any{"memory_id": "mem-1", "message_type": "memory_facts", "message_id": id + 100, "status": true, "source_id": id}
		meta, err := json.Marshal(map[string]any{"source_ids": []int64{id + 100}})
		if err != nil {
			t.Fatal(err)
		}
		eng.rows[memoryRawSourceID("mem-1", id+200)] = map[string]any{"memory_id": "mem-1", "message_type": "observation", "message_id": id + 200, "status": true, "meta": string(meta)}
	}
	for _, kind := range []string{"raw", "observation"} {
		for _, limit := range []int{1, 100} {
			capture := &batchSQLCapture{}
			svc.db = db.Session(&gorm.Session{Logger: capture})
			rows, _, err := svc.Retrieve(ctx, "mem-1", MemoryRetrieveRequest{Types: []string{kind}, Limit: limit})
			if err != nil || len(rows) != limit {
				t.Fatalf("%s limit %d: got %d rows, err=%v", kind, limit, len(rows), err)
			}
			for _, stmt := range capture.sqls {
				if strings.Contains(stmt, "memory_raw_source") || strings.Contains(stmt, "memory_capture_operation") {
					t.Fatalf("legacy capture ledger query remained: %v", capture.sqls)
				}
			}
		}
	}
}
