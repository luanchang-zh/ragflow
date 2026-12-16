package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"ragflow/internal/common"
	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	"ragflow/internal/mcp"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
	"ragflow/internal/service"
)

type handlerMemoryDocEngine struct {
	engine.DocEngine
	searchFn   func(ctx context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error)
	getChunkFn func(ctx context.Context, indexName, chunkID string, datasetIDs []string) (interface{}, error)
}

func (e *handlerMemoryDocEngine) GetType() string { return string(engine.EngineElasticsearch) }
func (e *handlerMemoryDocEngine) Search(ctx context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
	if e.searchFn != nil {
		return e.searchFn(ctx, req)
	}
	return &enginetypes.SearchResult{}, nil
}
func (e *handlerMemoryDocEngine) GetChunk(ctx context.Context, indexName, chunkID string, datasetIDs []string) (interface{}, error) {
	if e.getChunkFn != nil {
		return e.getChunkFn(ctx, indexName, chunkID, datasetIDs)
	}
	return nil, enginetypes.ErrDocumentNotFound
}

func setupHandlerMemoryTestService(t *testing.T, docEng engine.DocEngine) *service.MemoryService {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(&entity.Memory{}, &entity.UserTenant{}, &entity.Tenant{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	status := "1"
	if err := db.Create(&entity.UserTenant{
		ID: "ut-1", UserID: "user-1", TenantID: "user-1", Role: "owner", InvitedBy: "user-1", Status: &status,
	}).Error; err != nil {
		t.Fatalf("seed user_tenant: %v", err)
	}
	if err := db.Create(&entity.Memory{
		ID:          "m1",
		Name:        "Test Memory",
		TenantID:    "user-1",
		UserID:      "user-1",
		MemoryType:  1, // raw only (facts disabled)
		StorageType: "table",
		EmbdID:      "embd-1",
		LLMID:       "llm-1",
		Permissions: string(entity.TenantPermissionMe),
		MemorySize:  service.MemorySizeLimit,
	}).Error; err != nil {
		t.Fatalf("seed memory: %v", err)
	}
	return service.NewMemoryService(db, docEng)
}

func TestMemoryAgentHTTPHandlersAndPayloadLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	docEng := &handlerMemoryDocEngine{
		searchFn: func(_ context.Context, _ *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
			return &enginetypes.SearchResult{
				Total: 1,
				Chunks: []map[string]interface{}{
					{
						"message_id":   10001,
						"message_type": "raw",
						"memory_id":    "m1",
						"origin":       "hook",
						"content":      "User Input: hello\nAgent Response: world",
						"valid_at":     "2026-12-15T10:03:00+08:00",
						"invalid_at":   nil,
						"status":       true,
					},
				},
			}, nil
		},
		getChunkFn: func(_ context.Context, _, chunkID string, _ []string) (interface{}, error) {
			if chunkID == "m1_10001" {
				return map[string]interface{}{
					"message_id":   10001,
					"message_type": "raw",
					"memory_id":    "m1",
					"origin":       "hook",
					"content":      "User Input: hello\nAgent Response: world",
					"valid_at":     "2026-12-15T10:03:00+08:00",
					"invalid_at":   nil,
					"status":       true,
				}, nil
			}
			return nil, enginetypes.ErrDocumentNotFound
		},
	}

	memSvc := setupHandlerMemoryTestService(t, docEng)
	h := NewMemoryHandler(memSvc)

	r := gin.New()
	authInject := func(c *gin.Context) {
		ctx := permission.WithIdentity(c.Request.Context(), "user-1", "user-1")
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
	r.POST("/api/v1/memories/:memory_id/search", authInject, h.SearchAgentMemory)
	r.GET("/api/v1/messages/:memory_message/content", authInject, h.GetMessageContent)

	// 1. Raw search succeeds with code 0.
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/memories/m1/search", strings.NewReader(`{"scope":"raw"}`)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"origin":"hook"`) {
		t.Fatalf("raw search = %d %s", rec.Code, rec.Body.String())
	}

	// 2. Raw search with fact_options -> code 101 + INVALID_ARGUMENT.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/memories/m1/search", strings.NewReader(`{"scope":"raw","fact_options":{"similarity_threshold":0.2}}`)))
	var env map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if int(env["code"].(float64)) != int(common.CodeArgumentError) || !strings.Contains(rec.Body.String(), `"INVALID_ARGUMENT"`) {
		t.Fatalf("raw+fact_options = %s", rec.Body.String())
	}

	// 3. Default scope (facts) on facts-disabled memory -> code 409 + PIPELINE_DISABLED.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/memories/m1/search", strings.NewReader(`{}`)))
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if int(env["code"].(float64)) != int(common.CodeConflict) || !strings.Contains(rec.Body.String(), `"PIPELINE_DISABLED"`) {
		t.Fatalf("facts disabled = %s", rec.Body.String())
	}

	// 4. GET content?view=agent returns full record without truncated.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/messages/m1:10001/content?view=agent", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"type":"raw"`) || strings.Contains(rec.Body.String(), `"truncated"`) {
		t.Fatalf("view=agent get = %d %s", rec.Code, rec.Body.String())
	}

	// 5. Unknown view -> INVALID_ARGUMENT.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/messages/m1:10001/content?view=bogus", nil))
	if !strings.Contains(rec.Body.String(), `"INVALID_ARGUMENT"`) {
		t.Fatalf("unknown view = %s", rec.Body.String())
	}

	// 6. Legacy GET content without view parameter keeps original response shape.
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/messages/m1:10001/content", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"message_type":"raw"`) {
		t.Fatalf("legacy get content = %d %s", rec.Code, rec.Body.String())
	}

	// 7. Response exceeding byte cap returns PAYLOAD_TOO_LARGE (code 400) without truncating.
	h.agentMaxResponseBytes = 80
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/messages/m1:10001/content?view=agent", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if int(env["code"].(float64)) != int(common.CodeBadRequest) || !strings.Contains(rec.Body.String(), `"PAYLOAD_TOO_LARGE"`) {
		t.Fatalf("oversized response = %s, want code 400 PAYLOAD_TOO_LARGE", rec.Body.String())
	}
}

func TestMCPMemoryEndpointIsolationAndParityWithHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)

	docEng := &handlerMemoryDocEngine{
		getChunkFn: func(_ context.Context, _, chunkID string, _ []string) (interface{}, error) {
			if chunkID == "m1_10001" {
				return map[string]interface{}{
					"message_id":   10001,
					"message_type": "raw",
					"memory_id":    "m1",
					"origin":       "agent",
					"content":      "exact raw body",
					"valid_at":     "2026-12-15T10:05:00+08:00",
					"invalid_at":   nil,
					"status":       true,
				}, nil
			}
			return nil, enginetypes.ErrDocumentNotFound
		},
	}
	memSvc := setupHandlerMemoryTestService(t, docEng)

	datasetListCalls := 0
	chatListCalls := 0
	mcpHandler := &MCPServerHandler{
		listDatasetsFunc: func(context.Context, int, int, string, bool) ([]map[string]interface{}, int64, error) {
			datasetListCalls++
			return nil, 0, nil
		},
		listChatsFunc: func(context.Context, int, int, string, bool) ([]map[string]interface{}, int64, error) {
			chatListCalls++
			return nil, 0, nil
		},
		retrievalFunc: func(context.Context, mcp.RetrievalRequest) (string, error) {
			return `{"chunks":[]}`, nil
		},
	}
	mcpHandler.SetMemoryService(memSvc, config.MCPConfig{MemoryID: "m1"})

	r := gin.New()
	authInject := func(c *gin.Context) {
		ctx := permission.WithIdentity(c.Request.Context(), "user-1", "user-1")
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
	r.POST("/api/v1/mcp", authInject, mcpHandler.HandleMCP)
	r.POST("/api/v1/mcp/memory", authInject, mcpHandler.HandleMemoryMCP)

	// Memory MCP tools/list must NOT touch Dataset or Chat list callbacks.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp/memory", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || datasetListCalls != 0 || chatListCalls != 0 {
		t.Fatalf("memory tools/list: code=%d datasetCalls=%d chatCalls=%d body=%s", rec.Code, datasetListCalls, chatListCalls, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"memory_search"`) || !strings.Contains(rec.Body.String(), `"memory_get"`) || strings.Contains(rec.Body.String(), `"ragflow_retrieval"`) {
		t.Fatalf("memory tools/list mismatch: %s", rec.Body.String())
	}

	// Memory MCP memory_get returns the exact same business JSON as HTTP.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/mcp/memory", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"10001"}}}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"exact raw body"`) || !strings.Contains(rec.Body.String(), `"origin":"agent"`) {
		t.Fatalf("memory_get MCP = %d %s", rec.Code, rec.Body.String())
	}

	// Legacy /api/v1/mcp still discovers ONLY the 3 core tools.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || datasetListCalls != 1 || chatListCalls != 1 {
		t.Fatalf("core tools/list: code=%d datasetCalls=%d chatCalls=%d body=%s", rec.Code, datasetListCalls, chatListCalls, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"memory_search"`) || !strings.Contains(rec.Body.String(), `"ragflow_retrieval"`) {
		t.Fatalf("core tools/list leaked memory tools: %s", rec.Body.String())
	}
}
