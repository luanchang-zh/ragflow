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

package handler

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	"ragflow/internal/ingestion/testutil"
	"ragflow/internal/permission"
	"ragflow/internal/service"
)

type memorySourceHTTPStore struct {
	engine.DocEngine
	rows     map[string]map[string]any
	updates  int
	searches int
}

func (s *memorySourceHTTPStore) GetType() string { return "elasticsearch" }

func (s *memorySourceHTTPStore) GetChunk(_ context.Context, _ string, docID string, _ []string) (any, error) {
	row, ok := s.rows[docID]
	if !ok {
		return nil, enginetypes.ErrDocumentNotFound
	}
	cp := make(map[string]any, len(row))
	for k, v := range row {
		cp[k] = v
	}
	return cp, nil
}

func (s *memorySourceHTTPStore) Search(_ context.Context, _ *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
	s.searches++
	return &enginetypes.SearchResult{Total: 0}, nil
}

func (s *memorySourceHTTPStore) UpdateChunks(_ context.Context, condition map[string]any, values map[string]any, _, _ string) error {
	s.updates++
	if row, ok := s.rows[condition["id"].(string)]; ok {
		for k, v := range values {
			row[k] = v
		}
	}
	return nil
}

func doMemoryHTTP(t *testing.T, router *gin.Engine, method, target, body string, headers ...string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec, decodeBody(t, rec)
}

func setupMemorySourceHTTP(t *testing.T) (*gin.Engine, *gorm.DB, *memorySourceHTTPStore) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	db := testutil.SetupTestDB(t, &entity.User{}, &entity.UserTenant{}, &entity.Memory{}, &entity.Task{}, &entity.MemoryTask{}, &entity.MemoryConsolidation{})
	t.Cleanup(testutil.ReplaceDBForTest(t, db))
	status := entity.TenantMembershipStatusJoined
	for _, row := range []any{
		&entity.User{ID: "user-1", Nickname: "Owner"},
		&entity.User{ID: "user-2", Nickname: "Other"},
		&entity.UserTenant{ID: "ut-1", UserID: "user-1", TenantID: "user-1", Role: "owner", Status: &status},
		&entity.UserTenant{ID: "ut-2", UserID: "user-2", TenantID: "user-2", Role: "owner", Status: &status},
		&entity.Memory{ID: "mem-owned", Name: "Owned", UserID: "user-1", TenantID: "user-1", MemoryType: dao.MemoryTypeRaw | dao.MemoryTypeFacts, StorageType: "table", EmbdID: "e", LLMID: "l", Permissions: "me", ForgettingPolicy: "FIFO"},
		&entity.Memory{ID: "mem-other", Name: "Other", UserID: "user-2", TenantID: "user-2", MemoryType: dao.MemoryTypeRaw, StorageType: "table", EmbdID: "e", LLMID: "l", Permissions: "me", ForgettingPolicy: "FIFO"},
	} {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	store := &memorySourceHTTPStore{rows: map[string]map[string]any{
		"mem-owned_100": {"id": "mem-owned_100", "message_id": int64(100), "message_type": "raw", "status": 1},
		"mem-owned_201": {"id": "mem-owned_201", "message_id": int64(201), "message_type": "memory_facts", "source_id": int64(100), "status": 1},
	}}
	h := NewMemoryHandler(service.NewMemoryService(db, store))
	router := gin.New()
	router.Use(func(c *gin.Context) {
		userID, tenantID := c.GetHeader("X-Test-User"), c.GetHeader("X-Test-Tenant")
		if userID == "" {
			userID, tenantID = "user-1", "user-1"
		}
		c.Request = c.Request.WithContext(permission.WithIdentity(c.Request.Context(), userID, tenantID))
		c.Next()
	})
	router.POST("/api/v1/messages", h.AddMessage)
	router.PUT("/api/v1/messages/:memory_message", h.UpdateMessage)
	router.DELETE("/api/v1/messages/:memory_message", h.ForgetMessage)
	router.GET("/api/v1/memories/:memory_id/status", h.GetMemoryStatus)
	return router, db, store
}

func TestMemorySourceConflictHTTP(t *testing.T) {
	router, db, store := setupMemorySourceHTTP(t)
	if err := db.Create(&entity.MemoryTask{
		TaskID: "ext-1", MemoryID: "mem-owned", Kind: entity.MemoryTaskKindExtract,
		SourceID: 100, State: entity.MemoryTaskStateStored, Input: entity.JSONMap{},
	}).Error; err != nil {
		t.Fatal(err)
	}
	for _, req := range [][3]string{{http.MethodPut, "/api/v1/messages/mem-owned:100", `{"status":false}`}, {http.MethodDelete, "/api/v1/messages/mem-owned:100", ""}} {
		if rec, body := doMemoryHTTP(t, router, req[0], req[1], req[2]); rec.Code != http.StatusConflict || body["code"] != float64(common.CodeConflict) || body["message"] == "" {
			t.Fatalf("%s %s = (%d, %v)", req[0], req[1], rec.Code, body)
		}
	}
	if store.updates != 0 || store.rows["mem-owned_201"]["forget_at"] != nil {
		t.Fatal("409 conflict modified documents")
	}
	if rec, body := doMemoryHTTP(t, router, http.MethodPut, "/api/v1/messages/mem-owned:100", `{"status":true}`); rec.Code != http.StatusOK || body["code"] != float64(0) {
		t.Fatalf("re-enable = (%d, %v)", rec.Code, body)
	}
}

func TestMemoryStatusTaskIDHTTP(t *testing.T) {
	router, db, store := setupMemorySourceHTTP(t)
	const rawID = "69302f91c79f4c4bb950b888d02df325"
	sum := sha256.Sum256([]byte("memory-extract-v1|" + rawID))
	extractID := fmt.Sprintf("%x", sum)[:32]
	for _, task := range []*entity.MemoryTask{
		{TaskID: rawID, MemoryID: "mem-owned", Kind: entity.MemoryTaskKindRaw, SourceID: 4242, State: entity.MemoryTaskStateCompleted, Input: entity.JSONMap{}},
		{TaskID: extractID, MemoryID: "mem-owned", Kind: entity.MemoryTaskKindExtract, SourceID: 4242, State: entity.MemoryTaskStateStored, Input: entity.JSONMap{}},
		{TaskID: "other-mem-raw", MemoryID: "mem-other", Kind: entity.MemoryTaskKindRaw, SourceID: 7, State: entity.MemoryTaskStateCompleted, Input: entity.JSONMap{}},
	} {
		if err := db.Create(task).Error; err != nil {
			t.Fatal(err)
		}
	}

	// No task_id keeps the whole-memory response and document counts.
	if rec, body := doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status", ""); rec.Code != http.StatusOK || body["data"] == nil {
		t.Fatalf("whole status = (%d, %v)", rec.Code, body)
	} else if data := body["data"].(map[string]any); data["rows"] == nil || data["settled"] == nil {
		t.Fatalf("whole status shape changed: %v", data)
	}
	searchesBefore := store.searches

	rec, body := doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status?task_id="+rawID, "")
	if data := body["data"].(map[string]any); rec.Code != http.StatusOK || data["state"] != "processing" || data["raw"] != "completed" ||
		data["extract"] != "stored" || data["source_id"] != float64(4242) || !strings.Contains(rec.Body.String(), `"source_id":4242`) || store.searches != searchesBefore {
		t.Fatalf("task status = (%d, %s, searches=%d)", rec.Code, rec.Body.String(), store.searches)
	}

	// Failed responses carry only a safe error string.
	if err := db.Model(&entity.MemoryTask{}).Where("task_id = ?", extractID).
		Updates(map[string]any{"state": entity.MemoryTaskStateFailed, "last_error": "topsecret-token"}).Error; err != nil {
		t.Fatal(err)
	}
	rec, body = doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status?task_id="+rawID, "")
	if data := body["data"].(map[string]any); data["state"] != "failed" || data["error"] == nil || strings.Contains(rec.Body.String(), "topsecret-token") {
		t.Fatalf("failed task status leaked or missing error: %s", rec.Body.String())
	}

	// Missing, cross-memory, direct child task ID, and explicit blank all return HTTP 404.
	for _, id := range []string{"missing", extractID, "other-mem-raw", ""} {
		rec, body = doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status?task_id="+id, "")
		if rec.Code != http.StatusNotFound || body["code"] != float64(common.CodeNotFound) || body["data"] != nil {
			t.Fatalf("task_id=%q = (%d, %v)", id, rec.Code, body)
		}
	}

	// Same permission check with and without task_id.
	_, withTask := doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status?task_id="+rawID, "", "X-Test-User", "user-2", "X-Test-Tenant", "user-2")
	_, withoutTask := doMemoryHTTP(t, router, http.MethodGet, "/api/v1/memories/mem-owned/status", "", "X-Test-User", "user-2", "X-Test-Tenant", "user-2")
	if withTask["code"] == float64(common.CodeSuccess) || withTask["code"] != withoutTask["code"] || withTask["data"] != nil {
		t.Fatalf("permission mismatch: %v vs %v", withTask, withoutTask)
	}
}

func TestAddMessageAggregationHTTPContract(t *testing.T) {
	router, _, _ := setupMemorySourceHTTP(t)
	post := func(body string, code int) map[string]any {
		t.Helper()
		w, resp := doMemoryHTTP(t, router, http.MethodPost, "/api/v1/messages", body, "Idempotency-Key", "retry")
		if w.Code != code {
			t.Fatalf("HTTP %d, want %d: %v", w.Code, code, resp)
		}
		if code == http.StatusConflict {
			if resp["code"] != float64(common.CodeConflict) {
				t.Fatalf("conflict: %v", resp)
			}
			return nil
		}
		tasks := resp["data"].(map[string]any)["tasks"].([]any)
		if len(tasks) != 1 {
			t.Fatalf("tasks: %v", tasks)
		}
		return tasks[0].(map[string]any)
	}
	const body = `{"memory_id":"mem-owned","agent_id":"a","session_id":"s","user_input":"q","agent_response":"a"}`
	first := post(body, http.StatusAccepted)
	id := first["task_id"].(string)
	if first["state"] != "collecting" || post(body, http.StatusAccepted)["task_id"] != id {
		t.Fatalf("collecting retry: %v", first)
	}
	post(`{"memory_id":"mem-owned","agent_id":"a","session_id":"s","user_input":"changed","agent_response":"a"}`, http.StatusConflict)
	const path = "/api/v1/memories/mem-owned/status"
	_, resp := doMemoryHTTP(t, router, http.MethodGet, path, "")
	status := resp["data"].(map[string]any)
	if status["settled"] != false || status["tasks"].(map[string]any)["outstanding"] != float64(1) {
		t.Fatalf("status: %v", status)
	}
	_, resp = doMemoryHTTP(t, router, http.MethodGet, path+"?task_id="+id, "")
	task := resp["data"].(map[string]any)
	if task["raw"] != "collecting" || task["state"] != "processing" {
		t.Fatalf("task: %v", task)
	}
	w, direct := doMemoryHTTP(t, router, http.MethodPost, "/api/v1/messages", `{"memory_id":"mem-owned","agent_id":"a","session_id":"s","aggregated":true,"messages":[{"user_input":"x","agent_response":"y"}]}`)
	if w.Code != http.StatusAccepted || direct["data"].(map[string]any)["tasks"].([]any)[0].(map[string]any)["state"] != "preparing" {
		t.Fatalf("direct: %v", direct)
	}
	post(`{"memory_id":["mem-owned","missing"],"agent_id":"a","session_id":"s","user_input":"q","agent_response":"a"}`, http.StatusOK)
}

func TestAddMessageExecution(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(fmt.Sprintf("aggregated=%t", direct), func(t *testing.T) {
			router, db, _ := setupMemorySourceHTTP(t)
			const section = `{"kind":"read","text":"读🙂","status":"success"}`
			body := fmt.Sprintf(`{"memory_id":"mem-owned","agent_id":"a","session_id":"s","aggregated":%t,"messages":[
 {"user_input":"问","execution":[%s,%s,{"kind":"tool","text":"timeout"}]},
 {"agent_response":"答","execution":[{"kind":"edit","text":"x","status":"bad"}]}]}`, direct, section, section)
			post := func(input string, want int) {
				t.Helper()
				w, _ := doMemoryHTTP(t, router, http.MethodPost, "/api/v1/messages", input, "Idempotency-Key", "execution")
				if w.Code != want {
					t.Fatalf("HTTP %d, want %d: %s", w.Code, want, w.Body)
				}
			}
			post(body, http.StatusAccepted)
			post(strings.Replace(body, `"text":"timeout"`, `"text":"timeout","status":"unknown"`, 1), http.StatusAccepted)
			post(strings.Replace(body, "success", "failed", 1), http.StatusConflict)
			post(strings.Replace(body, "timeout", "changed", 1), http.StatusConflict)
			var task entity.MemoryTask
			if err := db.Take(&task).Error; err != nil {
				t.Fatal(err)
			}
			turns := task.Input["turns"].([]any)
			if len(turns) != 2 || turns[1].(map[string]any)["execution"] != nil {
				t.Fatalf("unexpected turns: %v", turns)
			}
			got, _ := json.Marshal(turns[0].(map[string]any)["execution"])
			want := `[{"kind":"read","status":"success","text":"读🙂"},{"kind":"read","status":"success","text":"读🙂"},{"kind":"tool","status":"unknown","text":"timeout"}]`
			if string(got) != want {
				t.Fatalf("stored execution: %s", got)
			}
		})
	}
}
