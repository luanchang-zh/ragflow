//go:build e2e

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"ragflow/internal/cli"
	"ragflow/internal/common"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/server/config"
	"ragflow/internal/service"
	"ragflow/internal/service/dataset"
	"ragflow/internal/testutil"
)

func TestRawWriteHTTPMCPCLIRealService(t *testing.T) {
	if os.Getenv("RAW_WRITE_TEST") != "1" {
		t.Skip("requires designated scratch MySQL and ES")
	}
	if os.Getenv("RAW_WRITE_CLI_CHILD") == "1" {
		os.Exit(cli.RunMemoryCLI(os.Args[3:], os.Stdout, os.Stderr))
	}
	f := testutil.NewLiveMemoryFixture(t, "elasticsearch")
	s := service.NewMemoryService(f.DB, f.Engine)
	h := NewMemoryHandler(s)
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Request = c.Request.WithContext(f.Context)
		c.Set("auth_via_api_token", true)
		c.Set("user", &entity.User{ID: f.UserID})
	})
	router.POST("/api/v1/messages", h.AddMessage)
	router.GET("/api/v1/messages/:memory_message/content", h.GetMessageContent)
	router.GET("/api/v1/memories", h.ListMemories)
	router.POST("/api/v1/memories", h.CreateMemory)
	router.PUT("/api/v1/memories/:memory_id", h.UpdateMemory)
	router.GET("/api/v1/memories/:memory_id/config", h.GetMemoryConfig)
	router.GET("/api/v1/memories/:memory_id/status", h.GetMemoryStatus)
	router.POST("/api/v1/memories/:memory_id/search", h.SearchAgentMemory)
	router.GET("/api/v1/messages/search", h.SearchMessage)
	router.GET("/api/v1/users/me", func(c *gin.Context) {
		user := f.UserID
		if c.GetHeader("Authorization") == "Bearer other-test-key" {
			user = "other"
		}
		common.RespondSuccess(c, map[string]any{"id": user}, "success")
	})
	if err := f.DB.AutoMigrate(&entity.Knowledgebase{}, &entity.Chat{}); err != nil {
		t.Fatal(err)
	}
	mh := NewMCPServerHandler(dataset.NewDatasetService(), service.NewChatService())
	mh.SetMemoryService(s, config.MCPConfig{MemoryID: f.RawMemory.ID, MemoryAgentID: "bound-agent", MemorySessionID: "bound-session", MemoryUserID: "external"})
	router.POST("/api/v1/mcp/memory", mh.HandleMemoryMCP)
	router.POST("/api/v1/mcp", mh.HandleMCP)
	var loseNext atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/api/v1/messages" && loseNext.Swap(false) {
			record := httptest.NewRecorder()
			router.ServeHTTP(record, r)
			if record.Code != 200 {
				t.Errorf("lost reply status=%d", record.Code)
			}
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		router.ServeHTTP(w, r)
	}))
	defer srv.Close()
	post := func(path string, value any) map[string]any {
		t.Helper()
		data, _ := json.Marshal(value)
		req, _ := http.NewRequest("POST", srv.URL+path, bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Authorization", "Bearer synthetic-test-key")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		var out map[string]any
		if json.Unmarshal(b, &out) != nil {
			t.Fatalf("response=%s", b)
		}
		return out
	}
	text := "  # API Raw\n\n原话 ```go\nfmt.Println(\"x\\\\y\")\n```\n "
	for _, fields := range []map[string]any{
		{"memory_id": f.RawMemory.ID, "user_id": f.UserID, "origin": "agent", "content": text},
		{"memory_id": []string{f.RawMemory.ID, f.FactsMemory.ID}, "user_id": f.UserID, "origin": "agent", "content": text, "idempotency_key": "multi"},
		{"memory_id": f.RawMemory.ID, "origin": "agent", "content": text, "idempotency_key": "missing-user"},
		{"memory_id": f.RawMemory.ID, "user_id": f.UserID, "origin": "agent", "content": "  \n ", "idempotency_key": "blank"},
	} {
		out := post("/api/v1/messages", fields)
		if int(out["code"].(float64)) == 0 {
			t.Fatalf("accepted invalid request=%v", fields)
		}
	}
	for _, types := range [][]string{{"raw"}, {}} {
		for _, ids := range [][2]string{{"", ""}, {"", "chat"}, {"embedding", ""}} {
			out := post("/api/v1/memories", map[string]any{"name": "required-models", "memory_type": types, "embd_id": ids[0], "llm_id": ids[1]})
			if int(out["code"].(float64)) == 0 {
				t.Fatal("created memory without both model IDs")
			}
		}
		out := post("/api/v1/memories", map[string]any{"name": "configured-models", "memory_type": types, "embd_id": f.RawMemory.EmbdID, "llm_id": f.RawMemory.LLMID})
		if out["code"] != float64(0) {
			t.Fatalf("configured memory creation failed: %v", out)
		}
		id := out["data"].(map[string]any)["id"].(string)
		t.Cleanup(func() { f.DB.Where("id = ? AND tenant_id = ?", id, f.UserID).Delete(&entity.Memory{}) })
	}
	call := func(id int, key any, content string) map[string]any {
		params := map[string]any{"name": "memory_add", "arguments": map[string]any{"content": content}}
		if key != nil {
			params["_meta"] = map[string]any{"ragflow.io/idempotencyKey": key, "callId": "unverified", "memory_id": "wrong", "user_id": "outsider"}
		}
		return post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": params})
	}
	unwrap := func(out map[string]any) map[string]any {
		t.Helper()
		result, ok := out["result"].(map[string]any)
		if !ok {
			t.Fatalf("MCP=%v", out)
		}
		sc := result["structuredContent"].(map[string]any)
		var tc map[string]any
		if err := json.Unmarshal([]byte(result["content"].([]any)[0].(map[string]any)["text"].(string)), &tc); err != nil {
			t.Fatal(err)
		}
		a, _ := json.Marshal(sc)
		b, _ := json.Marshal(tc)
		if !bytes.Equal(a, b) {
			t.Fatal("MCP text differs from structuredContent")
		}
		return sc
	}
	list := post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	tools := list["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 3 {
		t.Fatal("memory tools are not isolated")
	}
	first := unwrap(call(2, "explicit-note", text))
	var bound entity.MemoryWriteOperation
	if err := f.DB.Where("memory_id = ? AND raw_id = ?", f.RawMemory.ID, first["id"]).Take(&bound).Error; err != nil || bound.AgentID != "bound-agent" || bound.SessionID != "bound-session" || bound.UserID != "external" || bound.PrincipalID != f.UserID {
		t.Fatalf("incorrect MCP binding %+v error=%v", bound, err)
	}
	second := unwrap(call(99, "explicit-note", text))
	if first["id"] != second["id"] || second["deduplicated"] != true {
		t.Fatalf("explicit replay=%v %v", first, second)
	}
	if err := unwrap(call(3, "explicit-note", text+"different"))["error"].(map[string]any); err["code"] != "IDEMPOTENCY_CONFLICT" {
		t.Fatal(err)
	}
	if err := unwrap(call(4, 123, text))["error"].(map[string]any); err["code"] != "INVALID_ARGUMENT" {
		t.Fatal(err)
	}
	a := unwrap(call(5, nil, text))
	b := unwrap(call(6, nil, text))
	if a["id"] == b["id"] {
		t.Fatal("unkeyed calls were merged")
	}
	for _, id := range []any{first["id"], a["id"], b["id"]} {
		out := post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": map[string]any{"name": "memory_get", "arguments": map[string]any{"id": id}}})
		if got := unwrap(out)["content"]; got != text {
			t.Fatalf("MCP content=%q", got)
		}
	}
	before := int64(0)
	f.DB.Model(&entity.MemoryRawSource{}).Where("memory_id = ?", f.RawMemory.ID).Count(&before)
	out := post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": map[string]any{"name": "ragflow_retrieval", "arguments": map[string]any{"question": text}}})
	if out["error"] == nil {
		t.Fatal("cross-entry tool accepted")
	}
	general := post("/api/v1/mcp", map[string]any{"jsonrpc": "2.0", "id": 9, "method": "tools/list"})
	if general["error"] != nil {
		t.Fatal(general["error"])
	}
	names := map[string]bool{}
	for _, tool := range general["result"].(map[string]any)["tools"].([]any) {
		names[tool.(map[string]any)["name"].(string)] = true
	}
	if len(names) != 3 || !names["ragflow_retrieval"] || !names["ragflow_list_datasets"] || !names["ragflow_list_chats"] {
		t.Fatalf("general tools=%v", names)
	}
	if out := post("/api/v1/mcp", map[string]any{"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": map[string]any{"name": "memory_add", "arguments": map[string]any{"content": text}}}); out["result"].(map[string]any)["isError"] != true {
		t.Fatal("general MCP accepted memory_add")
	}
	after := int64(0)
	f.DB.Model(&entity.MemoryRawSource{}).Where("memory_id = ?", f.RawMemory.ID).Count(&after)
	if before != after {
		t.Fatal("cross-entry call wrote a Raw")
	}
	root := t.TempDir()
	runCLI := func(host, memory, token, stdin string, code int, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestRawWriteHTTPMCPCLIRealService$", "--", "memory"}, args...)...)
		cmd.Stdin = strings.NewReader(stdin)
		cmd.Env = append(os.Environ(), "RAW_WRITE_CLI_CHILD=1", "XDG_CONFIG_HOME="+root, "RAGFLOW_CONFIG_FILE=", "RAGFLOW_HOST="+host, "RAGFLOW_API_KEY="+token, "RAGFLOW_MEMORY_ID="+memory)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.Output()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code {
			t.Fatalf("CLI %v: %v %s %s", args, err, stdout, stderr.String())
		}
		return stdout
	}
	const token = "synthetic-test-key"
	add := func(stdin string, retry bool, args ...string) string {
		t.Helper()
		data := runCLI(srv.URL, f.RawMemory.ID, token, stdin, 0, append([]string{"add"}, args...)...)
		var r service.MemoryRawWriteReceipt
		if err := json.Unmarshal(data, &r); err != nil || r.ID == "" || r.Type != "raw" || r.Origin != "agent" || r.Status != "saved" || r.Deduplicated != retry {
			t.Fatalf("CLI receipt=%s error=%v", data, err)
		}
		var read service.MemoryAgentRecord
		body := runCLI(srv.URL, f.RawMemory.ID, token, "", 0, "get", r.ID)
		if err := json.Unmarshal(body, &read); err != nil || read.ID != r.ID || read.Content != text {
			t.Fatalf("CLI read=%s error=%v", body, err)
		}
		return r.ID
	}
	path := filepath.Join(root, "note.md")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	fileID := add("", false, "--file", path)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	stdinID := add(text, false, "--file", "-")
	if fileID == stdinID {
		t.Fatal("independent CLI operations merged")
	}
	loseNext.Store(true)
	runCLI(srv.URL, f.RawMemory.ID, token, text, 1, "add", "--file", "-")
	files, _ := filepath.Glob(filepath.Join(root, "ragflow", "memory-operations", "*.json"))
	if len(files) != 1 {
		t.Fatal("missing durable CLI operation")
	}
	data, _ := os.ReadFile(files[0])
	if bytes.Contains(data, []byte("synthetic-test-key")) {
		t.Fatal("CLI persisted credentials")
	}
	info, _ := os.Stat(files[0])
	if info.Mode().Perm() != 0600 {
		t.Fatal("CLI operation permissions")
	}
	opID := strings.TrimSuffix(filepath.Base(files[0]), ".json")
	alternate := httptest.NewServer(router)
	defer alternate.Close()
	runCLI(alternate.URL, f.RawMemory.ID, token, "", 2, "add", "--retry", opID)
	runCLI(srv.URL, f.FactsMemory.ID, token, "", 2, "add", "--retry", opID)
	runCLI(srv.URL, f.RawMemory.ID, "other-test-key", "", 2, "add", "--retry", opID)
	retryID := add("", true, "--retry", opID)
	if retryID == stdinID || retryID == fileID {
		t.Fatal("retry bound to prior independent operation")
	}
	if _, err := os.Stat(files[0]); !os.IsNotExist(err) {
		t.Fatal("CLI retained confirmed text")
	}
	// The old contract retains its success message and accepts an unkeyed batch.
	legacy := post("/api/v1/messages", map[string]any{"memory_id": []string{f.RawMemory.ID, f.FactsMemory.ID}, "user_id": f.UserID, "agent_id": "sdk", "session_id": "old-session", "messages": []map[string]any{{"user_input": "old user", "agent_response": "old answer"}}})
	if legacy["code"] != float64(0) || legacy["message"] != "All add to task." {
		t.Fatalf("legacy=%v", legacy)
	}
	if _, e := s.SaveRawMemory(permission.WithIdentity(context.Background(), "reader", f.UserID), f.RawMemory.ID, &service.MemoryRawWriteRequest{Origin: "agent", Content: &text, IdempotencyKey: "reader"}); e == nil {
		t.Fatal("read identity wrote a record")
	}
	for _, batch := range []bool{false, true} {
		legacy := map[string]any{"memory_id": f.RawMemory.ID, "user_id": f.UserID, "agent_id": "sdk", "session_id": "sdk-single", "user_input": "user", "agent_response": "answer"}
		if batch {
			delete(legacy, "user_input")
			delete(legacy, "agent_response")
			legacy["messages"] = []map[string]any{{"user_input": "turn 1", "agent_response": "one"}, {"user_input": "turn 2", "agent_response": "two"}}
		}
		if out := post("/api/v1/messages", legacy); out["code"] != float64(0) || out["message"] != "All add to task." {
			t.Fatalf("old API: %v", out)
		}
	}
	// Optional cross-language check against the installed SDK in PYTHONPATH.
	if os.Getenv("RAW_WRITE_PYTHON_SDK") == "1" {
		cmd := exec.CommandContext(t.Context(), "python3", "-B", "-c", `
import sys, time
from ragflow_sdk import RAGFlow
url, memory, owner, emb, llm = sys.argv[1:]
sdk = RAGFlow("synthetic-test-key", url)
created = sdk.create_memory("sdk-create", ["raw"], emb, llm)
assert created.id and created.embd_id == emb and created.llm_id == llm
print(created.id, flush=True)
assert sdk.add_message([memory], "sdk", "sdk-regression", "old question", "old reply", owner) == "All add to task."
for _ in range(60):
    rows = sdk.search_message("", [memory], agent_id="sdk", session_id="sdk-regression")
    if rows:
        break
    time.sleep(.2)
assert len(rows) == 1 and "old question" in rows[0]["content"] and "old reply" in rows[0]["content"]
assert "raw_input_json" not in rows[0]
for change in [{"embd_id":"another-model"}, {"memory_type":["raw","memory_facts"]}]:
    res = sdk.put("/memories/" + memory, change).json()
    assert res["code"] != 0 and "isn't empty" in res["message"], res
`, srv.URL, f.RawMemory.ID, f.UserID, f.RawMemory.EmbdID, f.RawMemory.LLMID)
		out, err := cmd.CombinedOutput()
		id, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
		if len(id) == 32 {
			f.DB.Where("id = ? AND tenant_id = ?", id, f.UserID).Delete(&entity.Memory{})
		}
		if err != nil {
			t.Fatalf("legacy SDK: %v %s", err, out)
		}
		t.Log("Python SDK create/add/search and nonempty memory update guards passed")
	}
	// Size the actual JSON request to exactly the HTTP limit.
	request := map[string]any{"memory_id": f.RawMemory.ID, "user_id": f.UserID, "origin": "agent", "idempotency_key": "boundary", "content": ""}
	empty, _ := json.Marshal(request)
	budget := service.MemoryWriteMaxRequestBytes - len(empty)
	long := strings.Repeat(`" `, budget/3) + strings.Repeat("x", budget%3)
	request["content"] = long
	encoded, _ := json.Marshal(request)
	if len(encoded) != service.MemoryWriteMaxRequestBytes {
		t.Fatalf("fixture size=%d", len(encoded))
	}
	saved := post("/api/v1/messages", request)
	if saved["code"] != float64(0) {
		t.Fatalf("limit: %v", saved)
	}
	id := saved["data"].(map[string]any)["id"].(string)
	resp, err := srv.Client().Get(fmt.Sprintf("%s/api/v1/messages/%s:%s/content?view=agent", srv.URL, f.RawMemory.ID, id))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var envelope struct{ Data service.MemoryAgentRecord }
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil || envelope.Data.Content != long {
		t.Fatalf("HTTP boundary read failed: %v", err)
	}
	read := unwrap(post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": map[string]any{"name": "memory_get", "arguments": map[string]any{"id": id}}}))
	if read["content"] != long {
		t.Fatal("MCP truncated boundary text")
	}
	request["content"] = long + "!"
	if out := post("/api/v1/messages", request); out["data"].(map[string]any)["error"].(map[string]any)["code"] != "PAYLOAD_TOO_LARGE" {
		t.Fatal("oversize request not rejected")
	}

	// PR4 E2E: real ragflow-cli memory setup -> memory hook (with tool execution + interrupt) ->
	// memory flush -> new-session memory search --scope raw -> memory get across CLI, HTTP, and MCP.
	pr4WorkDir := filepath.Join(root, "pr4-project")
	if err := os.MkdirAll(pr4WorkDir, 0755); err != nil {
		t.Fatal(err)
	}
	pr4CfgPath := filepath.Join(root, "ragflow", "rf-pr4.yml")
	if err := os.MkdirAll(filepath.Dir(pr4CfgPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pr4CfgPath, []byte(fmt.Sprintf("host: %s\napi_key: %s\n", srv.URL, token)), 0600); err != nil {
		t.Fatal(err)
	}
	runPR4CLI := func(stdin string, code int, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestRawWriteHTTPMCPCLIRealService$", "--", "memory"}, args...)...)
		cmd.Dir = pr4WorkDir
		cmd.Stdin = strings.NewReader(stdin)
		cmd.Env = append(os.Environ(),
			"RAW_WRITE_CLI_CHILD=1",
			"XDG_CONFIG_HOME="+root,
			"RAGFLOW_CONFIG_FILE="+pr4CfgPath,
			"RAGFLOW_HOST=",
			"RAGFLOW_API_KEY=",
			"RAGFLOW_MEMORY_ID=",
		)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.Output()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code {
			t.Fatalf("PR4 CLI %v: %v %s %s", args, err, stdout, stderr.String())
		}
		return stdout
	}
	runPR4CLI("", 0, "setup", "--non-interactive", "--no-hooks", "--no-scheduler", "--memory-id", f.RawMemory.ID, "--dir", pr4WorkDir, "--output", "json")
	hookPayloads := []map[string]any{
		{"hook_event_name": "SessionStart", "session_id": "pr4-e2e-sess", "cwd": pr4WorkDir, "source": "startup"},
		{"hook_event_name": "UserPromptSubmit", "session_id": "pr4-e2e-sess", "turn_id": "t1", "cwd": pr4WorkDir, "prompt": "Check the failing service test without editing code."},
		{"hook_event_name": "PostToolUse", "session_id": "pr4-e2e-sess", "turn_id": "t1", "cwd": pr4WorkDir, "tool_name": "Read", "tool_use_id": "u1", "tool_input": map[string]any{"file_path": filepath.Join(pr4WorkDir, "internal/pr4targetfile.go")}},
		{"hook_event_name": "PostToolUse", "session_id": "pr4-e2e-sess", "turn_id": "t1", "cwd": pr4WorkDir, "tool_name": "Bash", "tool_use_id": "u2", "tool_input": map[string]any{"command": "go test ./internal/service"}, "tool_response": "--- FAIL: TestPR4ExecOnlyToken99 (0.01s)\nexit status 1"},
		{"hook_event_name": "Stop", "session_id": "pr4-e2e-sess", "turn_id": "t1", "cwd": pr4WorkDir, "last_assistant_message": "Reproduced the failure without edits."},
		{"hook_event_name": "UserPromptSubmit", "session_id": "pr4-e2e-sess", "turn_id": "t2", "cwd": pr4WorkDir, "prompt": "Apply the patch now."},
		{"hook_event_name": "PostToolUse", "session_id": "pr4-e2e-sess", "turn_id": "t2", "cwd": pr4WorkDir, "tool_name": "Edit", "tool_use_id": "u3", "tool_input": map[string]any{"file_path": filepath.Join(pr4WorkDir, "internal/pr4targetfile.go"), "old_string": "a", "new_string": "a\nb"}},
		{"hook_event_name": "Interrupt", "session_id": "pr4-e2e-sess", "turn_id": "t2", "cwd": pr4WorkDir},
		{"hook_event_name": "SessionEnd", "session_id": "pr4-e2e-sess", "cwd": pr4WorkDir},
	}
	for _, ev := range hookPayloads {
		b, _ := json.Marshal(ev)
		runPR4CLI(string(b), 0, "hook", "--host", "codex-cli")
	}
	flushOut := runPR4CLI("", 0, "flush", "--output", "json")
	if !strings.Contains(string(flushOut), `"uploaded_count":1`) {
		t.Fatalf("PR4 flush unexpected: %s", flushOut)
	}
	statusOut := runPR4CLI("", 0, "status", "--output", "json")
	if !strings.Contains(string(statusOut), `"status":"connected"`) || !strings.Contains(string(statusOut), `"status":"unsupported"`) || !strings.Contains(string(statusOut), `"pending_batches":0`) {
		t.Fatalf("PR4 status unexpected: %s", statusOut)
	}
	// New-session search hitting execution-only error token TestPR4ExecOnlyToken99 and path exec_only_path_99!
	var hitID string
	searchDeadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(searchDeadline) {
		searchOut := runPR4CLI("", 0, "search", "TestPR4ExecOnlyToken99", "--scope", "raw")
		var sr struct {
			Results []struct {
				ID string `json:"id"`
			} `json:"results"`
		}
		if json.Unmarshal(searchOut, &sr) == nil && len(sr.Results) > 0 {
			hitID = sr.Results[0].ID
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if hitID == "" {
		t.Fatal("PR4 E2E new-session search never found execution-only token TestPR4ExecOnlyToken99")
	}
	cliGet := runPR4CLI("", 0, "get", hitID)
	var cliRec service.MemoryAgentRecord
	if err := json.Unmarshal(cliGet, &cliRec); err != nil || cliRec.Origin != "hook" {
		t.Fatalf("PR4 CLI get failed: %v %s", err, cliGet)
	}
	for _, want := range []string{"TestPR4ExecOnlyToken99", "internal/pr4targetfile.go", "Turn Status: interrupted", "Execution:"} {
		if !strings.Contains(cliRec.Content, want) {
			t.Fatalf("PR4 CLI get missing %q:\n%s", want, cliRec.Content)
		}
	}
	pathSearchOut := runPR4CLI("", 0, "search", "internal/pr4targetfile.go", "--scope", "raw")
	if !strings.Contains(string(pathSearchOut), hitID) {
		t.Fatalf("PR4 E2E path search missed %s: %s\nraw content:\n%s", hitID, pathSearchOut, cliRec.Content)
	}
	// HTTP & MCP readback MUST match CLI content identically and keep PR3 schema unchanged!
	httpResp, err := srv.Client().Get(fmt.Sprintf("%s/api/v1/messages/%s:%s/content?view=agent", srv.URL, f.RawMemory.ID, hitID))
	if err != nil {
		t.Fatal(err)
	}
	defer httpResp.Body.Close()
	var httpMap map[string]any
	if err := json.NewDecoder(httpResp.Body).Decode(&httpMap); err != nil {
		t.Fatal(err)
	}
	httpData := httpMap["data"].(map[string]any)
	if _, extra := httpData["execution"]; extra {
		t.Fatalf("PR4 HTTP readback must not add top-level execution array: %v", httpData)
	}
	if httpData["content"].(string) != cliRec.Content {
		t.Fatalf("HTTP content != CLI content")
	}
	mcpRec := unwrap(post("/api/v1/mcp/memory", map[string]any{"jsonrpc": "2.0", "id": 120, "method": "tools/call", "params": map[string]any{"name": "memory_get", "arguments": map[string]any{"id": hitID}}}))
	if _, extra := mcpRec["execution"]; extra {
		t.Fatalf("PR4 MCP readback must not add top-level execution array: %v", mcpRec)
	}
	if mcpRec["content"].(string) != cliRec.Content {
		t.Fatalf("MCP content != CLI content")
	}

	if err := f.DB.Model(&entity.Memory{}).Where("id = ?", f.RawMemory.ID).Update("user_id", "reassigned").Error; err != nil {
		t.Fatal(err)
	}
	for _, body := range []map[string]any{
		{"memory_id": f.RawMemory.ID, "user_id": "reassigned", "agent_id": "sdk", "session_id": "x", "user_input": "a", "agent_response": "b"},
		{"memory_id": f.RawMemory.ID, "user_id": "reassigned", "origin": "agent", "content": text, "idempotency_key": "revoked"},
	} {
		if out := post("/api/v1/messages", body); out["code"] == float64(0) {
			t.Fatal("attribution granted write access")
		}
	}
	if replay := unwrap(call(12, "explicit-note", text)); replay["error"] == nil || replay["id"] != nil {
		t.Fatalf("MCP leaked old receipt: %v", replay)
	}

}
