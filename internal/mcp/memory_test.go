package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"unicode"

	"github.com/google/jsonschema-go/jsonschema"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"ragflow/internal/service"
)

type stubMemoryConnector struct {
	searchFn func(ctx context.Context, memoryID string, req *service.MemoryAgentSearchRequest) (*service.MemoryAgentSearchResponse, *service.MemoryAgentError)
	getFn    func(ctx context.Context, memoryID, id string) (*service.MemoryAgentRecord, *service.MemoryAgentError)
	calls    int
}

func (s *stubMemoryConnector) SearchMemory(ctx context.Context, memoryID string, req *service.MemoryAgentSearchRequest) (*service.MemoryAgentSearchResponse, *service.MemoryAgentError) {
	s.calls++
	if s.searchFn != nil {
		return s.searchFn(ctx, memoryID, req)
	}
	return &service.MemoryAgentSearchResponse{Results: []service.MemoryAgentSearchItem{}}, nil
}

func (s *stubMemoryConnector) GetMemory(ctx context.Context, memoryID, id string) (*service.MemoryAgentRecord, *service.MemoryAgentError) {
	s.calls++
	if s.getFn != nil {
		return s.getFn(ctx, memoryID, id)
	}
	return nil, service.NewMemoryAgentNotFoundError()
}

func postJSONRPC(t *testing.T, h http.Handler, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://localhost"+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer alice")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode JSON-RPC response (%d): %v; body=%s", rec.Code, err, rec.Body.String())
	}
	return rec.Code, out
}

func assertEnglishOnly(t *testing.T, label, text string) {
	t.Helper()
	for _, r := range text {
		if unicode.Is(unicode.Han, r) {
			t.Fatalf("%s contains non-English CJK character %q in %q", label, r, text)
		}
	}
}

func TestMemoryMCPEntrypointDiscoveryErrorsAndSchemas(t *testing.T) {
	stub := &stubMemoryConnector{
		searchFn: func(_ context.Context, memoryID string, req *service.MemoryAgentSearchRequest) (*service.MemoryAgentSearchResponse, *service.MemoryAgentError) {
			if memoryID != "mem-1" {
				t.Fatalf("memoryID = %q, want mem-1", memoryID)
			}
			if req.Scope == service.MemoryAgentScopeFacts {
				return nil, service.NewMemoryAgentPipelineDisabledError()
			}
			return &service.MemoryAgentSearchResponse{
				Results: []service.MemoryAgentSearchItem{
					{
						ID:        "10004",
						Type:      service.MemoryAgentRecordTypeRaw,
						Origin:    service.MemoryAgentOriginUnknown,
						Content:   "SearchFacts preview text",
						ValidAt:   "2026-12-15T10:05:00+08:00",
						InvalidAt: nil,
						Truncated: true,
					},
				},
			}, nil
		},
		getFn: func(_ context.Context, memoryID, id string) (*service.MemoryAgentRecord, *service.MemoryAgentError) {
			if id == "10001" {
				return &service.MemoryAgentRecord{
					ID:        "10001",
					Type:      service.MemoryAgentRecordTypeRaw,
					Origin:    service.MemoryAgentOriginHook,
					Content:   "User Input: hello\nAgent Response: world",
					ValidAt:   "2026-12-15T10:03:00+08:00",
					InvalidAt: nil,
				}, nil
			}
			return nil, service.NewMemoryAgentNotFoundError()
		},
	}

	h := NewMemoryHandler(
		func(_ context.Context, key string) (string, error) { return key, nil },
		func() MemoryConnector { return stub },
		MemoryEntryOptions{MemoryID: "mem-1"},
		Options{StreamableHTTP: true, JSONResponse: true},
	)
	defer h.Close()

	// 1. tools/list discovers ONLY memory_search and memory_get with English descriptions.
	_, listResp := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	resultObj, _ := listResp["result"].(map[string]any)
	rawTools, _ := resultObj["tools"].([]any)
	if len(rawTools) != 3 {
		t.Fatalf("tools/list count = %d, want 3; resp=%v", len(rawTools), listResp)
	}
	names := make([]string, 0, len(rawTools))
	for _, item := range rawTools {
		toolMap := item.(map[string]any)
		name := toolMap["name"].(string)
		names = append(names, name)
		assertEnglishOnly(t, "tool description "+name, toolMap["description"].(string))
	}
	if names[0] != "memory_add" || names[1] != "memory_search" || names[2] != "memory_get" {
		t.Fatalf("tools = %v, want [memory_add memory_search memory_get]", names)
	}

	// 2. Unknown JSON-RPC method -> top-level -32601.
	_, unknownMethod := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":2,"method":"unknown/method"}`)
	if errObj, _ := unknownMethod["error"].(map[string]any); errObj == nil || int(errObj["code"].(float64)) != -32601 {
		t.Fatalf("unknown method response = %v, want top-level error -32601", unknownMethod)
	}

	// 3. Unknown / cross-entry tool & structural errors -> top-level -32602 without calling connector.
	beforeCalls := stub.calls
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ragflow_retrieval","arguments":{"question":"hi"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"wiki_get","arguments":{"id":"x"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"does_not_exist","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"memory_search","arguments":[]}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"memory_search","arguments":"bad"}}`,
		`{"jsonrpc":"2.0","id":71,"method":"tools/call","params":[]}`,
		`{"jsonrpc":"2.0","id":72,"method":"tools/call","params":{"arguments":{}}}`,
	} {
		_, resp := postJSONRPC(t, h, "/mcp/memory", body)
		errObj, _ := resp["error"].(map[string]any)
		if errObj == nil || int(errObj["code"].(float64)) != -32602 {
			t.Fatalf("body=%s -> resp=%v, want top-level error -32602", body, resp)
		}
	}
	if stub.calls != beforeCalls {
		t.Fatalf("protocol errors invoked connector %d times", stub.calls-beforeCalls)
	}

	// 4. Invalid tool arguments -> isError=true + INVALID_ARGUMENT, identical structuredContent and text JSON, connector NOT called.
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"memory_search","arguments":{"limit":101}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"memory_search","arguments":{"memory_id":"m2"}}}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"memory_search","arguments":{"scope":"wiki"}}}`,
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"memory_search","arguments":{"scope":"raw","fact_options":{"similarity_threshold":0.2}}}}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":12}}}`,
		`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"   "}}}`,
		`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"1","extra":true}}}`,
	} {
		_, resp := postJSONRPC(t, h, "/mcp/memory", body)
		res := resp["result"].(map[string]any)
		if res["isError"] != true {
			t.Fatalf("body=%s -> isError=%v, want true; resp=%v", body, res["isError"], resp)
		}
		sc, textJSON := extractStructuredAndTextJSON(t, res)
		if sc != textJSON {
			t.Fatalf("structuredContent != text JSON: %s vs %s", sc, textJSON)
		}
		var errEnv service.MemoryAgentErrorEnvelope
		if err := json.Unmarshal([]byte(sc), &errEnv); err != nil {
			t.Fatalf("unmarshal error envelope: %v", err)
		}
		if errEnv.Error.Code != service.MemoryAgentErrInvalidArgument || errEnv.Error.Retryable {
			t.Fatalf("error = %+v, want INVALID_ARGUMENT retryable=false", errEnv.Error)
		}
		assertEnglishOnly(t, "invalid arg error", errEnv.Error.Message)
	}
	if stub.calls != beforeCalls {
		t.Fatalf("invalid tool arguments invoked connector %d times", stub.calls-beforeCalls)
	}

	// 5. Business error (PIPELINE_DISABLED) and success calls match identical structuredContent & text JSON.
	_, disabledResp := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"memory_search","arguments":{"query":"why"}}}`)
	disabledRes := disabledResp["result"].(map[string]any)
	if disabledRes["isError"] != true {
		t.Fatalf("disabled resp isError=%v, want true", disabledRes["isError"])
	}
	sc, textJSON := extractStructuredAndTextJSON(t, disabledRes)
	if sc != textJSON || !strings.Contains(sc, `"PIPELINE_DISABLED"`) {
		t.Fatalf("disabled payload mismatch: sc=%s text=%s", sc, textJSON)
	}

	_, okSearch := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"memory_search","arguments":{"scope":"raw","query":"SearchFacts"}}}`)
	okSearchRes := okSearch["result"].(map[string]any)
	if okSearchRes["isError"] == true {
		t.Fatalf("search failed unexpectedly: %v", okSearch)
	}
	sc, textJSON = extractStructuredAndTextJSON(t, okSearchRes)
	if sc != textJSON || !strings.Contains(sc, `"origin":"unknown"`) {
		t.Fatalf("search payload mismatch: sc=%s text=%s", sc, textJSON)
	}

	_, okGet := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"10001"}}}`)
	okGetRes := okGet["result"].(map[string]any)
	if okGetRes["isError"] == true {
		t.Fatalf("get failed unexpectedly: %v", okGet)
	}
	sc, textJSON = extractStructuredAndTextJSON(t, okGetRes)
	if sc != textJSON || strings.Contains(sc, `"truncated"`) {
		t.Fatalf("get payload mismatch: sc=%s text=%s", sc, textJSON)
	}
}

func TestMemoryMCPMissingMemoryIDAllowsDiscoveryAndReturnsScopeUnavailable(t *testing.T) {
	stub := &stubMemoryConnector{}
	h := NewMemoryHandler(
		func(_ context.Context, key string) (string, error) { return key, nil },
		func() MemoryConnector { return stub },
		MemoryEntryOptions{MemoryID: ""},
		Options{StreamableHTTP: true, JSONResponse: true},
	)
	defer h.Close()

	_, listResp := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	tools := listResp["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 3 {
		t.Fatalf("tools/list with empty memory_id = %d, want 3", len(tools))
	}

	for _, call := range []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"memory_search","arguments":{"scope":"raw"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"10001"}}}`,
	} {
		_, resp := postJSONRPC(t, h, "/mcp/memory", call)
		res := resp["result"].(map[string]any)
		if res["isError"] != true {
			t.Fatalf("call=%s -> isError=%v, want true", call, res["isError"])
		}
		sc, textJSON := extractStructuredAndTextJSON(t, res)
		if sc != textJSON || !strings.Contains(sc, `"SCOPE_UNAVAILABLE"`) {
			t.Fatalf("call=%s -> sc=%s text=%s, want SCOPE_UNAVAILABLE", call, sc, textJSON)
		}
	}
	if stub.calls != 0 {
		t.Fatalf("missing memory_id invoked connector %d times", stub.calls)
	}
}

func TestMemoryMCPPayloadTooLargeCountsFullJSONRPCEnvelope(t *testing.T) {
	stub := &stubMemoryConnector{
		getFn: func(_ context.Context, _, _ string) (*service.MemoryAgentRecord, *service.MemoryAgentError) {
			return &service.MemoryAgentRecord{
				ID:        "10001",
				Type:      service.MemoryAgentRecordTypeRaw,
				Origin:    service.MemoryAgentOriginAgent,
				Content:   strings.Repeat("x", 300), // doubled across structuredContent + text exceeds 500B cap
				ValidAt:   "2026-12-15T10:05:00+08:00",
				InvalidAt: nil,
			}, nil
		},
	}

	h := NewMemoryHandler(
		func(_ context.Context, key string) (string, error) { return key, nil },
		func() MemoryConnector { return stub },
		MemoryEntryOptions{MemoryID: "mem-1", MaxResponseBytes: 500},
		Options{StreamableHTTP: true, JSONResponse: true},
	)
	defer h.Close()

	_, resp := postJSONRPC(t, h, "/mcp/memory", `{"jsonrpc":"2.0","id":99,"method":"tools/call","params":{"name":"memory_get","arguments":{"id":"10001"}}}`)
	res := resp["result"].(map[string]any)
	if res["isError"] != true {
		t.Fatalf("oversized response should return isError=true, got %v", resp)
	}
	sc, textJSON := extractStructuredAndTextJSON(t, res)
	if sc != textJSON || !strings.Contains(sc, `"PAYLOAD_TOO_LARGE"`) {
		t.Fatalf("oversized payload = %s / %s, want PAYLOAD_TOO_LARGE", sc, textJSON)
	}
}

func TestMemoryMCPOutputSchemasValidateSuccessAndErrorPayloads(t *testing.T) {
	var tools []*sdk.Tool
	if err := json.Unmarshal(memoryToolsJSON, &tools); err != nil {
		t.Fatalf("unmarshal memory_tools.json: %v", err)
	}
	schemaByTool := make(map[string]*jsonschema.Resolved)
	for _, tool := range tools {
		rawSchema, err := json.Marshal(tool.OutputSchema)
		if err != nil {
			t.Fatalf("marshal outputSchema for %s: %v", tool.Name, err)
		}
		var s jsonschema.Schema
		if err := json.Unmarshal(rawSchema, &s); err != nil {
			t.Fatalf("parse outputSchema for %s: %v", tool.Name, err)
		}
		resolved, err := s.Resolve(nil)
		if err != nil {
			t.Fatalf("resolve outputSchema for %s: %v", tool.Name, err)
		}
		schemaByTool[tool.Name] = resolved
	}

	validate := func(toolName, payload string, wantValid bool) {
		t.Helper()
		var instance any
		if err := json.Unmarshal([]byte(payload), &instance); err != nil {
			t.Fatalf("unmarshal test payload: %v", err)
		}
		err := schemaByTool[toolName].Validate(instance)
		if wantValid && err != nil {
			t.Fatalf("%s rejected valid payload %s: %v", toolName, payload, err)
		}
		if !wantValid && err == nil {
			t.Fatalf("%s accepted invalid payload %s", toolName, payload)
		}
	}

	// Valid memory_search success payloads (empty, raw with hook/agent/unknown, fact, observation).
	validate("memory_search", `{"results":[]}`, true)
	validate("memory_search", `{"results":[
		{"id":"1","type":"raw","origin":"hook","content":"hi","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null,"truncated":false},
		{"id":"2","type":"raw","origin":"agent","content":"note","valid_at":"2026-12-15T10:04:00+08:00","invalid_at":null,"truncated":true},
		{"id":"3","type":"raw","origin":"unknown","content":"legacy","valid_at":"2026-12-15T10:05:00+08:00","invalid_at":null,"truncated":false},
		{"id":"4","type":"fact","content":"fact","valid_at":"2026-12-15T10:05:00+08:00","invalid_at":null,"truncated":false,"source_ids":["1"]},
		{"id":"5","type":"observation","content":"obs","valid_at":"2026-12-15T10:05:00+08:00","invalid_at":null,"truncated":false,"sources":[{"fact_id":"4","raw_id":"1","invalid_at":null}]}
	]}`, true)

	// Valid memory_get success payloads.
	validate("memory_get", `{"id":"1","type":"raw","origin":"unknown","content":"legacy","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null}`, true)
	validate("memory_get", `{"id":"4","type":"fact","content":"fact","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null,"source_ids":[]}`, true)
	validate("memory_get", `{"id":"5","type":"observation","content":"obs","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null,"sources":[{"fact_id":"4","raw_id":"1","invalid_at":null}]}`, true)

	// Valid error payloads pass BOTH tools' outputSchema.
	for _, toolName := range []string{"memory_search", "memory_get"} {
		validate(toolName, `{"error":{"code":"INVALID_ARGUMENT","message":"bad input","retryable":false}}`, true)
		validate(toolName, `{"error":{"code":"PIPELINE_DISABLED","message":"disabled","retryable":false}}`, true)
		validate(toolName, `{"error":{"code":"CUSTOM_FUTURE_CODE","message":"future code","retryable":true}}`, true)

		// Invalid error payloads fail strict Error schema.
		validate(toolName, `{"error":{"code":"","message":"empty code","retryable":false}}`, false)
		validate(toolName, `{"error":{"code":"   ","message":"blank code","retryable":false}}`, false)
		validate(toolName, `{"error":{"code":"NOT_FOUND","message":"missing retryable"}}`, false)
		validate(toolName, `{"error":{"code":"NOT_FOUND","message":"extra","retryable":false,"extra":1}}`, false)
		validate(toolName, `{"error":{"code":"NOT_FOUND","message":"x","retryable":false},"extra":1}`, false)
	}

	// memory_get must reject truncated field.
	validate("memory_get", `{"id":"1","type":"raw","origin":"hook","content":"x","valid_at":"2026-12-15T10:03:00+08:00","invalid_at":null,"truncated":false}`, false)
}

func extractStructuredAndTextJSON(t *testing.T, res map[string]any) (string, string) {
	t.Helper()
	scBytes, err := json.Marshal(res["structuredContent"])
	if err != nil {
		t.Fatalf("marshal structuredContent: %v", err)
	}
	contentList, ok := res["content"].([]any)
	if !ok || len(contentList) != 1 {
		t.Fatalf("content = %v, want single text content", res["content"])
	}
	textStr := contentList[0].(map[string]any)["text"].(string)
	var textObj any
	if err := json.Unmarshal([]byte(textStr), &textObj); err != nil {
		t.Fatalf("unmarshal text JSON: %v; text=%q", err, textStr)
	}
	if !reflect.DeepEqual(res["structuredContent"], textObj) {
		t.Fatalf("structuredContent != decoded text JSON: %#v vs %#v", res["structuredContent"], textObj)
	}
	canonicalTextBytes, err := json.Marshal(textObj)
	if err != nil {
		t.Fatalf("marshal canonical text JSON: %v", err)
	}
	var scCompact, textCompact bytes.Buffer
	_ = json.Compact(&scCompact, scBytes)
	_ = json.Compact(&textCompact, canonicalTextBytes)
	return scCompact.String(), textCompact.String()
}
