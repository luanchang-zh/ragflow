package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"ragflow/internal/permission"
	"ragflow/internal/service"
)

type fakeMemoryScheduler struct {
	mu            sync.Mutex
	supported     bool
	available     bool
	installed     bool
	enabled       bool
	active        bool
	installErr    error
	wakeCount     int
	bgEnv         map[string]string
	bgEnvErr      error
	lastInstallCf memorySchedulerInstallConfig
}

func newFakeScheduler() *fakeMemoryScheduler {
	return &fakeMemoryScheduler{supported: true, available: true, bgEnv: map[string]string{}}
}

func (f *fakeMemoryScheduler) Install(cfg memorySchedulerInstallConfig) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.installErr != nil {
		return f.installErr
	}
	if !f.available {
		return errors.New("systemd user bus unavailable")
	}
	f.lastInstallCf = cfg
	f.installed = true
	f.enabled = true
	f.active = true
	return nil
}

func (f *fakeMemoryScheduler) Disable() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enabled = false
	f.active = false
	return nil
}

func (f *fakeMemoryScheduler) Uninstall() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.installed = false
	f.enabled = false
	f.active = false
	return nil
}

func (f *fakeMemoryScheduler) Wake() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wakeCount++
	return nil
}

func (f *fakeMemoryScheduler) Status() memorySchedulerStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return memorySchedulerStatus{
		Platform:  "linux",
		Supported: f.supported,
		Available: f.available,
		Installed: f.installed,
		Enabled:   f.enabled,
		Active:    f.active,
	}
}

func (f *fakeMemoryScheduler) BackgroundEnv() (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.bgEnvErr != nil {
		return nil, f.bgEnvErr
	}
	cp := make(map[string]string, len(f.bgEnv))
	for k, v := range f.bgEnv {
		cp[k] = v
	}
	return cp, nil
}

type hookTestHarness struct {
	t         *testing.T
	tmp       string
	cfgDir    string
	homeDir   string
	cwd       string
	now       time.Time
	envMap    map[string]string
	scheduler *fakeMemoryScheduler
	client    *http.Client
	wakeCh    chan struct{}
}

func newHookTestHarness(t *testing.T, client *http.Client) *hookTestHarness {
	t.Helper()
	tmp := t.TempDir()
	cfgDir := filepath.Join(tmp, "config")
	homeDir := filepath.Join(tmp, "home")
	cwd := filepath.Join(tmp, "work", "app")
	for _, d := range []string{cfgDir, homeDir, cwd} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	loc := time.FixedZone("CST", 8*3600)
	return &hookTestHarness{
		t:         t,
		tmp:       tmp,
		cfgDir:    cfgDir,
		homeDir:   homeDir,
		cwd:       cwd,
		now:       time.Date(2026, 12, 16, 10, 0, 0, 0, loc),
		envMap:    map[string]string{},
		scheduler: newFakeScheduler(),
		client:    client,
		wakeCh:    make(chan struct{}, 32),
	}
}

func (h *hookTestHarness) env(stdin string) MemoryCLIEnv {
	var r io.Reader
	if stdin != "" {
		r = strings.NewReader(stdin)
	}
	return MemoryCLIEnv{
		Stdin: r,
		LookupEnv: func(k string) (string, bool) {
			v, ok := h.envMap[k]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return h.cfgDir, nil },
		HomeDir:       func() (string, error) { return h.homeDir, nil },
		Getwd:         func() (string, error) { return h.cwd, nil },
		Now:           func() time.Time { return h.now },
		Executable:    func() (string, error) { return "/usr/local/bin/ragflow-cli", nil },
		HTTPClient:    h.client,
		Scheduler:     h.scheduler,
		WakeScheduler: func() error {
			select {
			case h.wakeCh <- struct{}{}:
			default:
			}
			return h.scheduler.Wake()
		},
	}
}

func (h *hookTestHarness) run(args []string, stdin string) (int, string, string) {
	var out, errBuf bytes.Buffer
	code := RunMemoryCLIWithEnv(args, &out, &errBuf, h.env(stdin))
	return code, out.String(), errBuf.String()
}

func (h *hookTestHarness) sendHook(ev map[string]any) (int, string, string) {
	b, _ := json.Marshal(ev)
	return h.run([]string{"memory", "hook", "--host", "codex-cli"}, string(b))
}

func (h *hookTestHarness) writeConfig(cfg memoryCLIConfigFile) {
	p := filepath.Join(h.cfgDir, "ragflow", "rf.yml")
	if err := saveMemoryCLIConfigFile(p, cfg); err != nil {
		h.t.Fatal(err)
	}
}

func TestMemoryHookRedactionSecretsAndOrdinaryCode(t *testing.T) {
	// A9: High-confidence secrets redacted; ordinary code & logs preserved.
	const (
		secretDSN    = "postgres://admin:S3cr3tDBPass!@db.internal:5432/app"
		secretGoDSN  = "root:MySqlSecret99@tcp(127.0.0.1:3306)/ragflow"
		secretKey    = "ragflow-SUPERSECRETKEY1234567890"
		secretOpenAI = "sk-proj-ABCDEF1234567890SECRET"
		secretBearer = "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1MSJ9.SIGNATURESECRET"
		secretPEM    = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n-----END RSA PRIVATE KEY-----"
		secretPass   = `{"password": "ExplicitPassword42", "user": "alice"}`
		ordinaryCode = "if req.Password == \"\" {\n\tlog.Printf(\"checked user=%s retries=%d\", user, 3)\n}"
	)
	joined := strings.Join([]string{secretDSN, secretGoDSN, secretKey, secretOpenAI, secretBearer, secretPEM, secretPass, ordinaryCode}, "\n")
	redacted := redactMemoryText(joined)

	for _, leak := range []string{
		"S3cr3tDBPass!", "MySqlSecret99", "SUPERSECRETKEY1234567890",
		"ABCDEF1234567890SECRET", "SIGNATURESECRET", "MIIEpAIBAAKCAQEA1234567890", "ExplicitPassword42",
	} {
		if strings.Contains(redacted, leak) {
			t.Fatalf("redacted output leaked secret %q:\n%s", leak, redacted)
		}
	}
	if !strings.Contains(redacted, "req.Password") || !strings.Contains(redacted, "checked user=%s retries=%d") {
		t.Fatalf("ordinary code or log was wrongly stripped:\n%s", redacted)
	}
}

func TestMemoryHookExecutionExtractionDedupAndBudget(t *testing.T) {
	cwd := "/work/repo"
	// A6: Read same file twice -> search -> edit (apply_patch) -> read again -> move -> delete.
	var raw []service.MemoryExecutionItem
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Read", map[string]any{"file_path": "/work/repo/a.go"}, "file content")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Read", map[string]any{"file_path": "/work/repo/a.go"}, "file content")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Grep", map[string]any{"pattern": "NormalizeTime", "path": "internal/service"}, "lots of match lines that must be discarded")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Grep", map[string]any{"pattern": "SearchFacts", "path": "internal/service"}, "more discarded lines")...)
	patch := "*** Begin Patch\n*** Update File: a.go\n@@ func NormalizeTime()\n-old1\n+new1\n+new2\n*** End Patch"
	raw = append(raw, extractExecutionFromToolEvent(cwd, "apply_patch", map[string]any{"input": patch}, "ok")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Read", map[string]any{"file_path": "/work/repo/a.go"}, "updated content")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "mv b.go c.go"}, "")...)
	raw = append(raw, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "rm old.go"}, "")...)

	norm := normalizeTurnExecution(raw)
	// Expected sequence: read(a.go) -> search(NormalizeTime, SearchFacts) -> edit(a.go +2/-1 NormalizeTime) -> read(a.go) -> move(b.go->c.go) -> delete(old.go)
	if len(norm) != 6 {
		t.Fatalf("expected 6 normalized items, got %d: %+v", len(norm), norm)
	}
	if norm[0].Type != "read" || len(norm[0].Paths) != 1 || norm[0].Paths[0] != "a.go" {
		t.Fatalf("item[0] = %+v", norm[0])
	}
	if norm[1].Type != "search" || len(norm[1].Queries) != 2 || strings.Contains(strings.Join(norm[1].Queries, ","), "discarded") {
		t.Fatalf("item[1] = %+v", norm[1])
	}
	if norm[2].Type != "edit" || norm[2].Path != "a.go" || *norm[2].Added != 2 || *norm[2].Removed != 1 || len(norm[2].Symbols) != 1 || norm[2].Symbols[0] != "NormalizeTime" {
		t.Fatalf("item[2] = %+v", norm[2])
	}
	if norm[3].Type != "read" || len(norm[3].Paths) != 1 || norm[3].Paths[0] != "a.go" {
		t.Fatalf("post-edit read not kept separately: item[3] = %+v", norm[3])
	}
	if norm[4].Type != "move" || norm[4].FromPath != "b.go" || norm[4].ToPath != "c.go" {
		t.Fatalf("item[4] = %+v", norm[4])
	}
	if norm[5].Type != "delete" || norm[5].Path != "old.go" {
		t.Fatalf("item[5] = %+v", norm[5])
	}

	// A7: Adjacent identical failure merges ONLY first pair; different error and post-edit same failure stay separate; 512-rune fallback snippet.
	failOut1 := "--- FAIL: TestMemorySearchTimeZone (0.01s)\nFAIL\tragflow/internal/service\t0.1s"
	failOut2 := "--- FAIL: TestOtherThing (0.01s)\nFAIL\tragflow/internal/service\t0.1s"
	unrecognizedFail := strings.Repeat("失", 600)
	var seq []service.MemoryExecutionItem
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Edit", map[string]any{"file_path": "x.go", "old_string": "a", "new_string": "b"}, "ok")...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 1, "stdout": failOut1})...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 1, "stdout": failOut1})...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 1, "stdout": failOut2})...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Edit", map[string]any{"file_path": "x.go", "old_string": "b", "new_string": "c"}, "ok")...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 1, "stdout": failOut1})...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 1, "stdout": unrecognizedFail})...)
	seq = append(seq, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go test ./internal/service"}, map[string]any{"exit_code": 0, "stdout": "ok\tragflow/internal/service\t0.2s"})...)

	nSeq := normalizeTurnExecution(seq)
	if len(nSeq) != 7 {
		t.Fatalf("expected 7 items (only first pair merged), got %d: %+v", len(nSeq), nSeq)
	}
	if nSeq[1].RepeatCount != 2 || nSeq[1].Error != "TestMemorySearchTimeZone" {
		t.Fatalf("first pair not merged: %+v", nSeq[1])
	}
	if nSeq[2].RepeatCount != 0 || nSeq[2].Error != "TestOtherThing" {
		t.Fatalf("different error should stay separate: %+v", nSeq[2])
	}
	if nSeq[4].RepeatCount != 0 || nSeq[4].Error != "TestMemorySearchTimeZone" {
		t.Fatalf("post-edit identical failure must stay separate: %+v", nSeq[4])
	}
	if utf8.RuneCountInString(nSeq[5].Output) != 512 {
		t.Fatalf("fallback failure output rune count = %d, want 512", utf8.RuneCountInString(nSeq[5].Output))
	}
	if nSeq[6].Status != "passed" {
		t.Fatalf("final pass status = %+v", nSeq[6])
	}

	// A8: Mixed Git, deps, env_issue, web_search, external MCP, unknown tool, user_decision + filter control & Memory/Wiki self-calls.
	var mixed []service.MemoryExecutionItem
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "git commit -m 'fix tz'"}, "[feat/tz a1b2c3d] fix tz")...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go get example.com/pkg@v1.0.0"}, "added")...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "pwd"}, "/work/repo")...)    // benign env -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "go version"}, "go1.24")...) // benign env -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "which missing_bin"}, map[string]any{"exit_code": 1, "stderr": "missing_bin: not found"})...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "WebSearch", map[string]any{"query": "codex hooks"}, "see https://learn.chatgpt.com/docs/hooks")...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "mcp__github__list_issues", map[string]any{"repo": "r"}, map[string]any{"content": []any{map[string]any{"type": "text", "text": "2 issues"}}})...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "mcp__ragflow__memory_search", map[string]any{"query": "x"}, "ignored self call")...) // self call -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "mcp__ragflow__wiki_get", map[string]any{"id": "w1"}, "ignored self call")...)        // self call -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "ragflow-cli memory get 10001"}, "ignored")...)     // self call -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "update_plan", map[string]any{"plan": "x"}, "ok")...)                                 // control -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "Bash", map[string]any{"command": "sleep 2"}, "")...)                                 // wait -> dropped
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "ask_question", map[string]any{"question": "Deploy?"}, map[string]any{"answer": "Yes"})...)
	mixed = append(mixed, extractExecutionFromToolEvent(cwd, "CustomMysteryTool", map[string]any{"secret": "ignore"}, "ok")...)

	nMixed := normalizeTurnExecution(mixed)
	gotTypes := make([]string, len(nMixed))
	for i, it := range nMixed {
		gotTypes[i] = it.Type
	}
	wantTypes := []string{"git", "dependency", "env_issue", "web_search", "mcp", "user_decision", "tool"}
	if strings.Join(gotTypes, ",") != strings.Join(wantTypes, ",") {
		t.Fatalf("mixed types = %v, want %v (%+v)", gotTypes, wantTypes, nMixed)
	}
	if nMixed[6].Tool != "CustomMysteryTool" || nMixed[6].Summary != "" || nMixed[6].Output != "" {
		t.Fatalf("unknown tool should keep ONLY name and status: %+v", nMixed[6])
	}

	// A14: Per-turn 8,000 Unicode code point soft budget preserves priority 1..4 & restores original order!
	var big []service.MemoryExecutionItem
	// Put a priority-4 read FIRST (large CJK paths), then priority-1 edit, then many large reads, then priority-1 test fail.
	big = append(big, service.MemoryExecutionItem{Type: "read", Paths: []string{strings.Repeat("读", 1800)}})
	big = append(big, service.MemoryExecutionItem{Type: "edit", Path: "critical_edit.go", Added: intPtrCLI(3), Removed: intPtrCLI(1)})
	for i := 0; i < 6; i++ {
		big = append(big, service.MemoryExecutionItem{Type: "read", Paths: []string{strings.Repeat("搜", 1500)}})
	}
	big = append(big, service.MemoryExecutionItem{Type: "git", Action: "commit", Branch: "main", Commit: "abc123", Status: "passed"})
	big = append(big, service.MemoryExecutionItem{Type: "test", Command: "go test ./...", Status: "failed", Error: "TestMustKeep"})

	kept, omitted := applyTurnExecutionBudget(big, 8000)
	if omitted == 0 {
		t.Fatal("expected low-priority reads to be omitted under 8000-rune budget")
	}
	// Priority 1 edit, Priority 2 git commit, Priority 1 test fail MUST all survive in original order!
	foundEdit, foundGit, foundTest := -1, -1, -1
	for i, it := range kept {
		if it.Path == "critical_edit.go" {
			foundEdit = i
		}
		if it.Type == "git" && it.Commit == "abc123" {
			foundGit = i
		}
		if it.Error == "TestMustKeep" {
			foundTest = i
		}
	}
	if foundEdit < 0 || foundGit < 0 || foundTest < 0 || !(foundEdit < foundGit && foundGit < foundTest) {
		t.Fatalf("priority or original order violated: edit=%d git=%d test=%d kept=%+v", foundEdit, foundGit, foundTest, kept)
	}
}

func TestMemoryHookBoundariesLifecycleIdleClockAndReminders(t *testing.T) {
	// Mock server capturing all POST /api/v1/messages requests.
	var mu sync.Mutex
	var received []service.MemoryRawWriteRequest
	var failNext atomic.Bool
	var dropReceiptOnce atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/users/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"user-1"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/config"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/memories/"), "/config")
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"` + id + `","name":"Mem ` + id + `","memory_type":["raw","memory_facts"],"operator_permission":8}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"memory_id":"mem-a","settled":false,"tasks":{"outstanding":2},"consolidation":{"status":"running"},"rows":{"facts":3}}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/messages":
			if failNext.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"data":{"error":{"code":"UNAVAILABLE","message":"offline","retryable":true}}}`))
				return
			}
			body, _ := io.ReadAll(r.Body)
			var req service.MemoryRawWriteRequest
			_ = json.Unmarshal(body, &req)
			mu.Lock()
			dedup := false
			for _, prev := range received {
				if prev.IdempotencyKey == req.IdempotencyKey {
					dedup = true
					break
				}
			}
			if !dedup {
				received = append(received, req)
			}
			mu.Unlock()
			if dropReceiptOnce.CompareAndSwap(true, false) {
				// Simulate server committed but returned malformed/truncated receipt.
				_, _ = w.Write([]byte(`not-json`))
				return
			}
			resp, _ := json.Marshal(map[string]any{
				"code": 0, "message": "success",
				"data": map[string]any{"id": "10001", "type": "raw", "origin": "hook", "status": "saved", "deduplicated": dedup},
			})
			_, _ = w.Write(resp)
		}
	}))
	defer srv.Close()

	h := newHookTestHarness(t, srv.Client())
	parentDir := filepath.Join(h.tmp, "work")
	appDir := filepath.Join(parentDir, "app")
	nestedDir := filepath.Join(appDir, "sub")
	siblingDir := filepath.Join(parentDir, "app2") // Same prefix trap!
	unboundDir := filepath.Join(h.tmp, "other")
	for _, d := range []string{appDir, nestedDir, siblingDir, unboundDir} {
		_ = os.MkdirAll(d, 0700)
	}
	enabledAt := h.now.Format(time.RFC3339)
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-test-key-1234567890",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(true),
				PrincipalID:   "user-1",
				Bindings: []memoryCLIDirBinding{
					{Path: appDir, MemoryID: "mem-a", MemoryName: "Mem A", EnabledAt: enabledAt, Enabled: true},
					{Path: nestedDir, MemoryID: "mem-nested", MemoryName: "Mem Nested", EnabledAt: enabledAt, Enabled: true},
				},
			},
		},
	})

	// A4 & A24: Sibling prefix /work/app2 and unbound /other must NOT capture!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-sib", "turn_id": "t1", "cwd": siblingDir, "prompt": "sibling prompt"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-sib", "turn_id": "t1", "cwd": siblingDir, "last_assistant_message": "sibling reply"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-sib", "cwd": siblingDir})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-unb", "turn_id": "t1", "cwd": unboundDir, "prompt": "unbound"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-unb", "cwd": unboundDir})

	// A4: Resumed session must NOT read transcript_path or import history; before-enabled_at skipped!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionStart", "session_id": "s-res", "cwd": appDir, "source": "resume", "transcript_path": "/nonexistent/must/never/read.jsonl"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-res", "turn_id": "t-old", "cwd": appDir, "prompt": "old turn", "timestamp": h.now.Add(-time.Minute).Format(time.RFC3339)})

	// A24: Nested dir selects most specific binding (mem-nested)!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-nest", "turn_id": "t1", "cwd": nestedDir, "prompt": "nested prompt"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-nest", "turn_id": "t1", "cwd": nestedDir, "last_assistant_message": "nested reply"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-nest", "cwd": nestedDir})

	// Flush and verify ONLY mem-nested was uploaded!
	code, _, stderr := h.run([]string{"memory", "flush"}, "")
	if code != 0 {
		t.Fatalf("flush failed: code=%d stderr=%s", code, stderr)
	}
	mu.Lock()
	if len(received) != 1 || received[0].MemoryID != "mem-nested" || received[0].SessionID != "s-nest" {
		t.Fatalf("unexpected uploads: %+v", received)
	}
	received = nil
	mu.Unlock()

	// A16, A17, A21, A23: User starts at 10:00, Stop #1 -> continuation tool -> Stop #2 at 10:20,
	// duplicate Stop #2 at 10:22 must NOT extend 10:25 idle deadline! Then drop receipt -> retry original key!
	tStart := h.now
	_, out1, _ := h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "prompt": "First prompt"})
	// A28: Turn 1 must emit reminder once!
	if !strings.Contains(out1, "additionalContext") || !strings.Contains(out1, "ragflow-cli memory search --scope raw") {
		t.Fatalf("turn 1 missing reminder: %s", out1)
	}
	// Replay same UserPromptSubmit -> must NOT duplicate prompt or emit second reminder!
	_, out1Dup, _ := h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "prompt": "First prompt"})
	if strings.Contains(out1Dup, "additionalContext") {
		t.Fatalf("duplicate turn 1 emitted reminder twice: %s", out1Dup)
	}
	// In-turn appended follow-up input (different prompt, same turn_id) kept in order!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "prompt": "Appended clarification"})
	// First Stop candidate, then tool continues -> invalidates first candidate!
	h.now = tStart.Add(10 * time.Minute)
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "last_assistant_message": "Stale candidate 1"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PreToolUse", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "tool_name": "Bash", "tool_use_id": "c1", "tool_input": map[string]any{"command": "go test ./..."}})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "tool_name": "Bash", "tool_use_id": "c1", "tool_input": map[string]any{"command": "go test ./..."}, "tool_response": map[string]any{"exit_code": 0, "stdout": "PASS"}})
	// Final valid Stop at 10:20!
	h.now = tStart.Add(20 * time.Minute)
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "last_assistant_message": "Final answer at 10:20", "stop_hook_active": true})
	// Duplicate Stop at 10:22 must NOT push idle deadline past 10:25!
	h.now = tStart.Add(22 * time.Minute)
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-idle", "turn_id": "t1", "cwd": appDir, "last_assistant_message": "Final answer at 10:20", "stop_hook_active": true})

	// At 10:24 (4m after 10:20): flush must NOT seal yet!
	h.now = tStart.Add(24 * time.Minute)
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(received) != 0 {
		t.Fatalf("sealed prematurely at 10:24: %+v", received)
	}
	mu.Unlock()

	// At 10:25 (5m after 10:20): flush seals! Simulate dropped receipt on first attempt, then recover with original key!
	dropReceiptOnce.Store(true)
	h.now = tStart.Add(25 * time.Minute)
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	// Batch must still be in local queue in retry state!
	_, listOut, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(listOut, `"state":"retry"`) {
		t.Fatalf("expected retry batch after dropped receipt: %s", listOut)
	}
	// Advance past backoff -> flush recovers with SAME idempotency_key (deduplicated=true) and clears local batch!
	h.now = tStart.Add(26 * time.Minute)
	_, flushOut, _ := h.run([]string{"memory", "flush"}, "")
	if !strings.Contains(flushOut, `"deduplicated_count":1`) {
		t.Fatalf("expected deduplicated recovery on same key: %s", flushOut)
	}
	_, listAfter, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(listAfter, `"batches":[]`) {
		t.Fatalf("expected local batch cleared after confirmed saved: %s", listAfter)
	}
	mu.Lock()
	if len(received) != 1 || len(received[0].Messages) != 1 {
		t.Fatalf("expected 1 single-turn batch, got %+v", received)
	}
	turn := received[0].Messages[0]
	if turn.ConversationAt != tStart.Format(time.RFC3339) {
		t.Fatalf("conversation_at mutated: got %s, want %s", turn.ConversationAt, tStart.Format(time.RFC3339))
	}
	if turn.UserInput != "First prompt\n\nAppended clarification" {
		t.Fatalf("appended inputs lost: %q", turn.UserInput)
	}
	if turn.AgentResponse != "Final answer at 10:20" {
		t.Fatalf("wrong candidate selected: %q", turn.AgentResponse)
	}
	mu.Unlock()

	// A15 & A23: Stop -> continue with NO new Stop -> must NOT reuse stale candidate; explicit Interrupt with execution saves interrupted turn!
	h.now = tStart.Add(30 * time.Minute)
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-int", "turn_id": "t1", "cwd": appDir, "prompt": "Start editing"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-int", "turn_id": "t1", "cwd": appDir, "last_assistant_message": "Should be invalidated"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-int", "turn_id": "t1", "cwd": appDir, "tool_name": "Edit", "tool_use_id": "e1", "tool_input": map[string]any{"file_path": "f.go", "old_string": "1", "new_string": "2"}, "tool_response": "ok"})
	// Without Interrupt or new Stop, SessionEnd must NOT promote invalidated candidate!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-int", "cwd": appDir})
	// Now explicit Interrupt arrives on that same turn -> qualifies as interrupted turn!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Interrupt", "session_id": "s-int", "turn_id": "t1", "cwd": appDir})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-int", "cwd": appDir})
	mu.Lock()
	received = nil
	mu.Unlock()
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(received) != 1 || received[0].Messages[0].TurnStatus != "interrupted" || received[0].Messages[0].AgentResponse != "" {
		t.Fatalf("expected interrupted turn with empty response: %+v", received)
	}
	mu.Unlock()
}

func TestMemoryHookRemindersCadenceAndModes(t *testing.T) {
	// A28: Turn 1, Turn 6 (+5), post-compaction, coincident conditions (at most once!), and remind-only/capture-only/both-off modes!
	h := newHookTestHarness(t, http.DefaultClient)
	h.writeConfig(memoryCLIConfigFile{
		Host: "http://127.0.0.1:1",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(false), // remind-only mode!
				RemindEnabled: boolPtr(true),
				Bindings: []memoryCLIDirBinding{
					{Path: h.cwd, MemoryID: "mem-a", Enabled: false},
				},
			},
		},
	})
	remindedTurns := []int{}
	for turn := 1; turn <= 8; turn++ {
		if turn == 3 || turn == 6 {
			// Compaction before turn 3 (standalone trigger) and before turn 6 (coincides with every-5th turn!).
			_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostCompact", "session_id": "s-rem", "turn_id": "c", "cwd": h.cwd, "trigger": "auto"})
		}
		_, out, _ := h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-rem", "turn_id": "t" + string(rune('0'+turn)), "cwd": h.cwd, "prompt": "p"})
		if strings.Contains(out, "additionalContext") {
			remindedTurns = append(remindedTurns, turn)
			// Verify no history injection and no Wiki mention!
			if strings.Contains(strings.ToLower(out), "wiki_search") {
				t.Fatalf("reminder advertised unsupported Wiki tool: %s", out)
			}
			// MCP target is unknown -> must NOT recommend MCP!
			if strings.Contains(out, "MCP") {
				t.Fatalf("reminder recommended unverified MCP target: %s", out)
			}
		}
	}
	// Expected: turn 1 (first), turn 3 (post-compact), turn 6 (every 5 + post-compact coincident -> once!).
	if len(remindedTurns) != 3 || remindedTurns[0] != 1 || remindedTurns[1] != 3 || remindedTurns[2] != 6 {
		t.Fatalf("remindedTurns = %v, want [1 3 6]", remindedTurns)
	}
}

func TestMemoryHookQueueCapacity24hExpiryQuarantineForgottenAndConcurrency(t *testing.T) {
	// A22, A30, A31, A32, A33: Capacity cap + drain auto-resume, 24h incomplete-turn expiry,
	// error quarantine, ordinary NOT_FOUND preserve vs confirmed forgotten purge, queue CLI,
	// and blocked-remote concurrency (Hook stays fast & local!).
	blockUpload := make(chan struct{})
	var reqCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/users/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"user-1"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/config"):
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-a","name":"Mem A","memory_type":["raw"],"operator_permission":8}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/messages":
			reqCount.Add(1)
			body, _ := io.ReadAll(r.Body)
			s := string(body)
			if strings.Contains(s, "BLOCK_ME") {
				<-blockUpload
			}
			if strings.Contains(s, "TRIGGER_TOO_LARGE") {
				_, _ = w.Write([]byte(`{"code":413,"data":{"error":{"code":"PAYLOAD_TOO_LARGE","message":"too big","retryable":false}}}`))
				return
			}
			if strings.Contains(s, "TRIGGER_CONFLICT") {
				_, _ = w.Write([]byte(`{"code":409,"data":{"error":{"code":"IDEMPOTENCY_CONFLICT","message":"conflict","retryable":false}}}`))
				return
			}
			if strings.Contains(s, "TRIGGER_NOT_FOUND") {
				_, _ = w.Write([]byte(`{"code":404,"data":{"error":{"code":"NOT_FOUND","message":"not found","retryable":false}}}`))
				return
			}
			if strings.Contains(s, "TRIGGER_FORGOTTEN") {
				_, _ = w.Write([]byte(`{"code":404,"data":{"error":{"code":"FORGOTTEN","message":"source forgotten","retryable":false}}}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"20001","type":"raw","origin":"hook","status":"saved","deduplicated":false}}`))
		}
	}))
	defer srv.Close()

	h := newHookTestHarness(t, srv.Client())
	smallCap := int64(32 * 1024)
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-test-key-abcdef123456",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				QueueMaxBytes: &smallCap,
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})

	// Seal 5 batches: too_large, conflict, not_found, forgotten, and normal!
	for i, tag := range []string{"TRIGGER_TOO_LARGE", "TRIGGER_CONFLICT", "TRIGGER_NOT_FOUND", "TRIGGER_FORGOTTEN", "NORMAL_OK"} {
		sid := "sess-" + string(rune('0'+i))
		_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": sid, "turn_id": "t1", "cwd": h.cwd, "prompt": tag + " PRIVATE_RAW_PROMPT_SENTINEL"})
		_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": sid, "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "reply " + string(rune('a'+i))})
		_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": sid, "cwd": h.cwd})
	}

	// A31: Also leave one incomplete turn (no Stop, no Interrupt) to test 24h expiry while pending/quarantined survive!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-inc", "turn_id": "t-inc", "cwd": h.cwd, "prompt": "never finished"})

	// Flush: NORMAL_OK uploads, TOO_LARGE & CONFLICT quarantine, NOT_FOUND pauses & preserves, FORGOTTEN purges & tombstones!
	_, flushOut, _ := h.run([]string{"memory", "flush"}, "")
	var fs memoryFlushSummary
	if err := json.Unmarshal([]byte(flushOut), &fs); err != nil {
		t.Fatalf("flush JSON: %v (%s)", err, flushOut)
	}
	if fs.UploadedCount != 1 || fs.QuarantinedCount != 2 || fs.PausedCount != 1 || fs.ForgottenCleared != 1 {
		t.Fatalf("unexpected flush summary: %+v", fs)
	}

	// Advance clock by 25 hours -> incomplete turn expires (dropped_incomplete_count == 1),
	// while the 3 remaining batches (2 quarantined + 1 paused NOT_FOUND) survive intact!
	h.now = h.now.Add(25 * time.Hour)
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	_, stJSON, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var st memoryStatusReport
	if err := json.Unmarshal([]byte(stJSON), &st); err != nil {
		t.Fatalf("status JSON: %v", err)
	}
	if st.Queue.DroppedIncompleteCount != 1 {
		t.Fatalf("dropped_incomplete_count = %d, want 1", st.Queue.DroppedIncompleteCount)
	}
	if st.Queue.QuarantinedBatches != 2 || st.Queue.PausedBatches != 1 {
		t.Fatalf("batches lost past 24h: quarantined=%d paused=%d", st.Queue.QuarantinedBatches, st.Queue.PausedBatches)
	}

	// A33: queue list leaks ZERO raw prompt text or API key; discard cancels on 'n' and removes ONLY target on '--yes'.
	_, ql, _ := h.run([]string{"memory", "queue", "list"}, "")
	if strings.Contains(ql, "PRIVATE_RAW_PROMPT_SENTINEL") || strings.Contains(ql, "TRIGGER_TOO_LARGE") || strings.Contains(ql, "abcdef123456") {
		t.Fatalf("queue list leaked text or API key: %s", ql)
	}
	var qlParsed struct {
		Batches []memoryQueueListItem `json:"batches"`
	}
	_ = json.Unmarshal([]byte(ql), &qlParsed)
	if len(qlParsed.Batches) != 3 {
		t.Fatalf("expected 3 remaining batches, got %d", len(qlParsed.Batches))
	}
	targetID := qlParsed.Batches[0].BatchID
	// Cancel discard -> unchanged!
	_, _, _ = h.run([]string{"memory", "queue", "discard", targetID}, "n\n")
	_, ql2, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(ql2, targetID) {
		t.Fatal("discard modified queue after cancel")
	}
	// Confirmed discard -> removes ONLY targetID!
	_, _, _ = h.run([]string{"memory", "queue", "discard", targetID, "--yes"}, "")
	_, ql3, _ := h.run([]string{"memory", "queue", "list"}, "")
	if strings.Contains(ql3, targetID) || !strings.Contains(ql3, qlParsed.Batches[1].BatchID) {
		t.Fatalf("discard did not remove exact target: %s", ql3)
	}

	// A22: Blocked remote during concurrent flush -> Hook STILL completes fast locally without blocking!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-blk", "turn_id": "t1", "cwd": h.cwd, "prompt": "BLOCK_ME"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-blk", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "ok"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-blk", "cwd": h.cwd})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _, _, _ = h.run([]string{"memory", "flush"}, "") }()
	go func() { defer wg.Done(); _, _, _ = h.run([]string{"memory", "flush"}, "") }()
	time.Sleep(50 * time.Millisecond)

	hookStart := time.Now()
	code, _, _ := h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-fast", "turn_id": "t1", "cwd": h.cwd, "prompt": "fast local hook"})
	if code != 0 || time.Since(hookStart) > 500*time.Millisecond {
		t.Fatalf("hook blocked while remote flush hung: code=%d dur=%v", code, time.Since(hookStart))
	}
	close(blockUpload)
	wg.Wait()
}

func TestMemorySetupStatusTargetConsistencyAndHooksInstall(t *testing.T) {
	// A20, A25, A26, A27, A29, A33: setup (interactive & non-interactive), read-only rejection,
	// bg credential missing & identity mismatch rejection, no terminal secret copying,
	// hooks.json preservation & idempotent install/uninstall, status offline & target consistency!
	var createCalled atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/memories":
			createCalled.Store(true)
			w.WriteHeader(http.StatusInternalServerError)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/users/me":
			if strings.Contains(auth, "other-user-key") {
				_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"user-other"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"user-1"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/memories":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"memory_list":[{"id":"mem-a","name":"Repo A","operator_permission":8},{"id":"mem-ro","name":"ReadOnly","operator_permission":1}],"total_count":2}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/memories/mem-a/config":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-a","name":"Repo A","memory_type":["raw","memory_facts"],"operator_permission":8}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/memories/mem-ro/config":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-ro","name":"ReadOnly","memory_type":["raw"],"operator_permission":1}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/memories/mem-a/status":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"memory_id":"mem-a","settled":true,"tasks":{"outstanding":0},"consolidation":{"status":"idle"},"rows":{"facts":5}}}`))
		}
	}))
	defer srv.Close()

	h := newHookTestHarness(t, srv.Client())
	// Pre-populate ~/.codex/hooks.json with an unrelated hook (flow guard) that MUST be preserved!
	hooksPath := filepath.Join(h.homeDir, ".codex", "hooks.json")
	_ = os.MkdirAll(filepath.Dir(hooksPath), 0700)
	_ = os.WriteFile(hooksPath, []byte(`{"hooks":{"PreToolUse":[{"matcher":".*","hooks":[{"type":"command","command":"flow guard --host codex","timeout":5}]}]}}`), 0600)

	// Case 1: Read-only memory rejected!
	h.envMap["RAGFLOW_HOST"] = srv.URL
	h.envMap["RAGFLOW_API_KEY"] = "ragflow-term-key-1234567890"
	code, _, _ := h.run([]string{"memory", "setup", "--non-interactive", "--memory-id", "mem-ro", "--dir", h.cwd}, "")
	if code == 0 {
		t.Fatal("expected read-only memory setup to fail")
	}

	// Case 2: Missing background credential (only terminal RAGFLOW_API_KEY, none in rf.yml or systemd env) rejected!
	code, _, stderr := h.run([]string{"memory", "setup", "--non-interactive", "--memory-id", "mem-a", "--dir", h.cwd}, "")
	if code == 0 || !strings.Contains(stderr, "background credential preflight failed") {
		t.Fatalf("expected missing bg credential rejection, got code=%d stderr=%s", code, stderr)
	}

	// Case 3: Background identity mismatch rejected!
	h.scheduler.bgEnv["RAGFLOW_API_KEY"] = "ragflow-other-user-key-99999"
	code, _, stderr = h.run([]string{"memory", "setup", "--non-interactive", "--memory-id", "mem-a", "--dir", h.cwd}, "")
	if code == 0 || !strings.Contains(stderr, "background identity mismatch") {
		t.Fatalf("expected bg identity mismatch rejection, got code=%d stderr=%s", code, stderr)
	}

	// Case 4: Scheduler unavailable -> refuses to report enabled!
	h.scheduler.bgEnv["RAGFLOW_API_KEY"] = "ragflow-term-key-1234567890"
	h.scheduler.available = false
	code, _, _ = h.run([]string{"memory", "setup", "--non-interactive", "--memory-id", "mem-a", "--dir", h.cwd}, "")
	if code == 0 {
		t.Fatal("expected setup to fail when scheduler is unavailable")
	}
	h.scheduler.available = true

	// Case 5: Valid interactive setup!
	code, _, stderr = h.run([]string{"memory", "setup", "--mcp-memory-id", "mem-b", "--output", "json"}, "1\n\ny\ny\n")
	if code != 0 {
		t.Fatalf("interactive setup failed: code=%d stderr=%s", code, stderr)
	}
	if createCalled.Load() {
		t.Fatal("setup must NEVER call POST /api/v1/memories")
	}
	// Verify terminal API key was NEVER copied into rf.yml or hooks.json!
	rfBytes, _ := os.ReadFile(filepath.Join(h.cfgDir, "ragflow", "rf.yml"))
	hooksBytes, _ := os.ReadFile(hooksPath)
	if strings.Contains(string(rfBytes), "ragflow-term-key-1234567890") || strings.Contains(string(hooksBytes), "ragflow-term-key-1234567890") {
		t.Fatal("terminal RAGFLOW_API_KEY leaked into rf.yml or hooks.json")
	}
	// Verify unrelated hook (flow guard) preserved, and repeat setup does not duplicate!
	if !strings.Contains(string(hooksBytes), "flow guard --host codex") {
		t.Fatalf("unrelated hook was clobbered: %s", hooksBytes)
	}
	code, _, _ = h.run([]string{"memory", "setup", "--non-interactive", "--memory-id", "mem-a", "--dir", h.cwd, "--mcp-memory-id", "mem-b"}, "")
	if code != 0 {
		t.Fatal("repeat setup failed")
	}
	hooksBytes2, _ := os.ReadFile(hooksPath)
	if strings.Count(string(hooksBytes2), "memory hook") != len(codexManagedHookEvents) {
		t.Fatalf("repeat setup duplicated hooks: count=%d want=%d", strings.Count(string(hooksBytes2), "memory hook"), len(codexManagedHookEvents))
	}

	// A27 & A29: Status separates Facts enabled/progress, marks Wiki unsupported, detects MCP mismatch (mem-b vs mem-a), and separates configured vs observed hosts!
	_, stJSON, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var st memoryStatusReport
	if err := json.Unmarshal([]byte(stJSON), &st); err != nil {
		t.Fatalf("status JSON: %v", err)
	}
	if st.Pipelines.Facts.Enabled != "true" || st.Pipelines.Facts.Progress != "ready" {
		t.Fatalf("facts status = %+v", st.Pipelines.Facts)
	}
	if st.Pipelines.Wiki.Supported || st.Pipelines.Wiki.Enabled || st.Pipelines.Wiki.Status != "unsupported" {
		t.Fatalf("wiki status = %+v", st.Pipelines.Wiki)
	}
	if st.Targets.MCP.Status != "mismatch" || st.Targets.MCP.MatchesHookTarget != "false" || !st.Targets.TargetMismatch {
		t.Fatalf("mcp target mismatch not detected: %+v", st.Targets)
	}
	if !st.Host.HooksConfigured || len(st.Host.ObservedHosts) != 0 {
		t.Fatalf("configured vs observed must be separated: %+v", st.Host)
	}

	// Capture one batch offline, disable -> frozen (cannot retry while disabled!), uninstall -> preserves queue & unrelated hook!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-frz", "turn_id": "t1", "cwd": h.cwd, "prompt": "preserve me"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-frz", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "saved locally"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-frz", "cwd": h.cwd})

	code, _, _ = h.run([]string{"memory", "setup", "--disable"}, "")
	if code != 0 {
		t.Fatal("setup --disable failed")
	}
	_, ql, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(ql, `"state":"frozen"`) {
		t.Fatalf("expected frozen batch after --disable: %s", ql)
	}
	var qlp struct {
		Batches []memoryQueueListItem `json:"batches"`
	}
	_ = json.Unmarshal([]byte(ql), &qlp)
	// retry MUST NOT bypass freeze!
	code, _, _ = h.run([]string{"memory", "queue", "retry", qlp.Batches[0].BatchID}, "")
	if code == 0 {
		t.Fatal("queue retry bypassed --disable freeze")
	}

	// Uninstall removes ONLY our hooks and systemd units, preserving flow guard AND queued batch!
	code, _, _ = h.run([]string{"memory", "setup", "--uninstall"}, "")
	if code != 0 {
		t.Fatal("setup --uninstall failed")
	}
	hooksAfter, _ := os.ReadFile(hooksPath)
	if strings.Contains(string(hooksAfter), "memory hook") || !strings.Contains(string(hooksAfter), "flow guard --host codex") {
		t.Fatalf("uninstall corrupted hooks.json: %s", hooksAfter)
	}
	_, qlAfter, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(qlAfter, qlp.Batches[0].BatchID) {
		t.Fatalf("uninstall deleted pending queue batch: %s", qlAfter)
	}
	_ = permission.ResourcePermissionWrite
}

func TestMemoryHookAttachmentsFiveTurns32kCapacityOfflineAndTargetSwitch(t *testing.T) {
	var mu sync.Mutex
	var uploads []service.MemoryRawWriteRequest
	var authStatus int = http.StatusOK
	var activeUser string = "user-1"
	var memAPerm int32 = 8
	var offline atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"data":{"error":{"code":"UNAVAILABLE","message":"down","retryable":true}}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/users/me":
			if authStatus != http.StatusOK {
				w.WriteHeader(authStatus)
				_, _ = w.Write([]byte(`{"data":{"error":{"code":"ACCESS_DENIED","message":"expired key","retryable":false}}}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"` + activeUser + `"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/config"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/memories/"), "/config")
			perm := int32(8)
			if id == "mem-a" {
				perm = memAPerm
			}
			resp, _ := json.Marshal(map[string]any{"code": 0, "message": "success", "data": map[string]any{"id": id, "name": "Mem " + id, "memory_type": []string{"raw"}, "operator_permission": perm}})
			_, _ = w.Write(resp)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/messages":
			body, _ := io.ReadAll(r.Body)
			var req service.MemoryRawWriteRequest
			_ = json.Unmarshal(body, &req)
			mu.Lock()
			uploads = append(uploads, req)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"30001","type":"raw","origin":"hook","status":"saved","deduplicated":false}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/search"):
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"results":[{"id":"30001","type":"raw","origin":"hook","content":"hit from ` + r.URL.Path + `","valid_at":"2026-12-16T10:00:00+08:00","invalid_at":null,"truncated":false}]}}`))
		}
	}))
	defer srv.Close()

	h := newHookTestHarness(t, srv.Client())
	capLimit := int64(256 * 1024 * 1024)
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				QueueMaxBytes: &capLimit,
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})

	// A29: Active CLI `memory search` reuses local directory binding when RAGFLOW_MEMORY_ID unset,
	// and honors RAGFLOW_MEMORY_ID override when set!
	code, out, stderr := h.run([]string{"memory", "search", "--scope", "raw"}, "")
	if code != 0 || !strings.Contains(out, "/api/v1/memories/mem-a/search") {
		t.Fatalf("CLI local binding search failed: code=%d out=%s stderr=%s", code, out, stderr)
	}
	h.envMap["RAGFLOW_MEMORY_ID"] = "mem-b"
	code, out, _ = h.run([]string{"memory", "search", "--scope", "raw"}, "")
	if code != 0 || !strings.Contains(out, "/api/v1/memories/mem-b/search") {
		t.Fatalf("CLI env override failed: code=%d out=%s", code, out)
	}
	delete(h.envMap, "RAGFLOW_MEMORY_ID")

	// A10 & A18: Pure attachment turn with safe metadata (base64 & signed URL stripped), plus empty turn skipped!
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "UserPromptSubmit", "session_id": "s-att", "turn_id": "t-empty", "cwd": h.cwd, "prompt": "   ",
	})
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "UserPromptSubmit", "session_id": "s-att", "turn_id": "t-att", "cwd": h.cwd, "prompt": "",
		"attachments": []any{
			map[string]any{"count": 1, "filename": "/tmp/secret/diagram.png", "mime_type": "image/png", "note": "data:image/png;base64,QUFBQUFBQUFBQUFBQUFB"},
			map[string]any{"count": 1, "filename": "https://s3.example.com/x.png?X-Amz-Signature=deadbeef", "mime_type": "image/png"},
		},
	})
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "Stop", "session_id": "s-att", "turn_id": "t-att", "cwd": h.cwd, "last_assistant_message": "Reviewed diagram.png.",
	})
	// Empty session -> no batch!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionStart", "session_id": "s-empty", "cwd": h.cwd, "source": "startup"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-empty", "cwd": h.cwd})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-att", "cwd": h.cwd})

	// Flush and verify attachment metadata & empty skip counter.
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 1 {
		t.Fatalf("expected 1 pure-attachment batch, got %+v", uploads)
	}
	attMsg := uploads[0].Messages[0]
	if attMsg.UserInput != "" || len(attMsg.Attachments) == 0 || attMsg.Attachments[0].Filename != "diagram.png" || strings.Contains(attMsg.Attachments[0].Note, "base64") {
		t.Fatalf("attachment metadata invalid: %+v", attMsg)
	}
	uploads = nil
	mu.Unlock()

	// A22: 5-turn seal triggers active wake-up immediately without needing Turn 6 or 5-min timer!
	wakeBefore := h.scheduler.wakeCount
	for i := 1; i <= 5; i++ {
		tid := "t" + string(rune('0'+i))
		_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-five", "turn_id": tid, "cwd": h.cwd, "prompt": "turn " + tid})
		_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-five", "turn_id": tid, "cwd": h.cwd, "last_assistant_message": "reply " + tid})
	}
	if h.scheduler.wakeCount <= wakeBefore {
		t.Fatalf("expected active wake-up on 5th turn seal: before=%d after=%d", wakeBefore, h.scheduler.wakeCount)
	}
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 5 {
		t.Fatalf("expected 1 5-turn batch, got %+v", uploads)
	}
	uploads = nil
	mu.Unlock()

	// A22 & A14: 32,000 Unicode code point soft threshold (seals old batch before adding turn that would exceed,
	// and seals an oversized single turn independently!).
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-big", "turn_id": "t1", "cwd": h.cwd, "prompt": strings.Repeat("甲", 18000)})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-big", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "ok1"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-big", "turn_id": "t2", "cwd": h.cwd, "prompt": strings.Repeat("乙", 33000)})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-big", "turn_id": "t2", "cwd": h.cwd, "last_assistant_message": "ok2"})
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 2 || len(uploads[0].Messages) != 1 || len(uploads[1].Messages) != 1 {
		t.Fatalf("expected 2 separate batches (old sealed before oversized single turn), got %d batches", len(uploads))
	}
	uploads = nil
	mu.Unlock()

	// A3 & A19: Offline status, expired API key, revoked permission, directory switch preserves old binding, user switch pauses old principal!
	offline.Store(true)
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-off", "turn_id": "t1", "cwd": h.cwd, "prompt": "offline work"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-off", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "offline reply"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-off", "cwd": h.cwd})
	_, offStatus, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var offSt memoryStatusReport
	_ = json.Unmarshal([]byte(offStatus), &offSt)
	if offSt.Connection.Status != "unavailable" || offSt.Queue.PendingBatches != 1 || strings.Contains(offStatus, "9876543210abcdef") || strings.Contains(offStatus, "offline work") {
		t.Fatalf("offline status invalid or leaked: %s", offStatus)
	}

	// Switch directory binding to mem-b -> old batch MUST stay bound to mem-a!
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				QueueMaxBytes: &capLimit,
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-b", Enabled: true}},
			},
		},
	})
	offline.Store(false)
	// First simulate user switch (user-2) -> old user-1 batch pauses with identity_mismatch!
	activeUser = "user-2"
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	_, qlId, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(qlId, `"reason":"identity_mismatch"`) {
		t.Fatalf("expected identity_mismatch pause: %s", qlId)
	}
	var qlParsed struct {
		Batches []memoryQueueListItem `json:"batches"`
	}
	_ = json.Unmarshal([]byte(qlId), &qlParsed)
	batchID := qlParsed.Batches[0].BatchID

	// Restore user-1 but revoke mem-a write permission (read-only = 1) -> queue retry pauses with access_revoked!
	activeUser = "user-1"
	memAPerm = 1
	code, _, _ = h.run([]string{"memory", "queue", "retry", batchID}, "")
	if code == 0 {
		t.Fatal("retry should fail while mem-a is read-only")
	}
	// Restore mem-a write permission -> queue retry succeeds to ORIGINAL mem-a (NOT mem-b!)!
	memAPerm = 8
	code, _, stderr = h.run([]string{"memory", "queue", "retry", batchID}, "")
	if code != 0 {
		t.Fatalf("retry after restoring permission failed: code=%d stderr=%s", code, stderr)
	}
	mu.Lock()
	if len(uploads) != 1 || uploads[0].MemoryID != "mem-a" {
		t.Fatalf("old batch drifted or failed: %+v", uploads)
	}
	uploads = nil
	mu.Unlock()

	// A30: Capacity limit pauses new capture without evicting old batch, drains existing, auto-resumes!
	_, baseStJSON, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var baseSt memoryStatusReport
	_ = json.Unmarshal([]byte(baseStJSON), &baseSt)
	tinyCap := baseSt.Queue.UsageBytes + 1200
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				QueueMaxBytes: &tinyCap,
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-cap1", "turn_id": "t1", "cwd": h.cwd, "prompt": strings.Repeat("x", 1600)})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-cap1", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "y"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-cap1", "cwd": h.cwd})
	// Next capture hits capacity -> paused without evicting s-cap1!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-cap2", "turn_id": "t1", "cwd": h.cwd, "prompt": "blocked by cap"})
	_, capStJSON, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var capSt memoryStatusReport
	_ = json.Unmarshal([]byte(capStJSON), &capSt)
	if !capSt.Queue.CapacityPaused || capSt.Queue.PendingBatches != 1 {
		t.Fatalf("expected capacity_paused=true with 1 preserved batch: %+v", capSt.Queue)
	}
	// Drain s-cap1 -> frees space -> auto-resumes capture!
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	uploads = nil
	mu.Unlock()
	_, capStAfterJSON, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	var capStAfter memoryStatusReport
	_ = json.Unmarshal([]byte(capStAfterJSON), &capStAfter)
	if capStAfter.Queue.CapacityPaused {
		t.Fatalf("expected capacity_paused cleared after draining: %+v", capStAfter.Queue)
	}

	// A19 & A27: Expired API key pauses upload with auth_expired, text & JSON status report parity,
	// and restoring auth allows explicit retry to upload cleanly.
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(true),
				PrincipalID:   "user-1",
				QueueMaxBytes: &capLimit,
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})
	authStatus = http.StatusUnauthorized
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "prompt": "auth check turn"})
	// Subagent internal UserPromptSubmit & PostToolUse carrying agent_id MUST NOT count as main turn or trigger reminder!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SubagentStart", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "agent_id": "sub-1", "agent_type": "researcher"})
	_, subPromptOut, _ := h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "agent_id": "sub-1", "agent_type": "researcher", "prompt": "Inspect auth middleware"})
	if strings.Contains(subPromptOut, "additionalContext") {
		t.Fatalf("subagent UserPromptSubmit must not trigger main-session reminder: %s", subPromptOut)
	}
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "agent_id": "sub-1", "agent_type": "researcher", "tool_name": "Read", "tool_use_id": "sub-read-1", "tool_input": map[string]any{"file_path": "internal/auth.go"}})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SubagentStop", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "agent_id": "sub-1", "agent_type": "researcher", "last_assistant_message": "Middleware verifies bearer token."})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-auth", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "Checked auth middleware."})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-auth", "cwd": h.cwd})

	_, _, _ = h.run([]string{"memory", "flush"}, "")
	_, stText, _ := h.run([]string{"memory", "status"}, "")
	_, stJSONAuth, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	if !strings.Contains(stJSONAuth, `"status":"auth_error"`) || !strings.Contains(stJSONAuth, `"auth_expired"`) {
		t.Fatalf("expected auth_error & auth_expired in JSON status: %s", stJSONAuth)
	}
	if !strings.Contains(stText, "auth_error") || !strings.Contains(stText, "auth_expired") || !strings.Contains(stText, "unsupported") {
		t.Fatalf("text status missing parity fields: %s", stText)
	}
	_, qlAuth, _ := h.run([]string{"memory", "queue", "list"}, "")
	var qlAuthParsed struct {
		Batches []memoryQueueListItem `json:"batches"`
	}
	_ = json.Unmarshal([]byte(qlAuth), &qlAuthParsed)
	if len(qlAuthParsed.Batches) != 1 || qlAuthParsed.Batches[0].Reason != "auth_expired" {
		t.Fatalf("expected 1 auth_expired batch, got %s", qlAuth)
	}
	authStatus = http.StatusOK
	code, _, stderr = h.run([]string{"memory", "queue", "retry", qlAuthParsed.Batches[0].BatchID}, "")
	if code != 0 {
		t.Fatalf("retry after restoring auth failed: code=%d stderr=%s", code, stderr)
	}
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 1 {
		t.Fatalf("expected 1 single main-session turn (subagent not counted as main turn), got %+v", uploads)
	}
	gotExec := uploads[0].Messages[0].Execution
	if len(gotExec) != 1 || gotExec[0].Type != "subagent" || gotExec[0].Task != "Inspect auth middleware" || !strings.Contains(gotExec[0].Summary, "Middleware verifies bearer token") {
		t.Fatalf("expected single subagent summary with task and no subagent internal Read tool, got %+v", gotExec)
	}
	mu.Unlock()
}

func TestMemoryHookVerifierRegressions(t *testing.T) {
	var mu sync.Mutex
	var uploads []service.MemoryRawWriteRequest
	var failUpload atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/users/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"user-1"}}`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/memories") && !strings.HasSuffix(r.URL.Path, "/config"):
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"memory_list":[{"id":"mem-a","name":"Mem A","operator_permission":8}]}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/config"):
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-a","name":"Mem A","memory_type":["raw"],"operator_permission":8}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/messages":
			if failUpload.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"data":{"error":{"code":"UNAVAILABLE","message":"db error postgres://u:TRACKABLE_ERR_SECRET_777@db/app","retryable":true}}}`))
				return
			}
			body, _ := io.ReadAll(r.Body)
			var req service.MemoryRawWriteRequest
			_ = json.Unmarshal(body, &req)
			mu.Lock()
			uploads = append(uploads, req)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"40001","type":"raw","origin":"hook","status":"saved","deduplicated":false}}`))
		}
	}))
	defer srv.Close()

	h := newHookTestHarness(t, srv.Client())
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})

	// 1. A9 end-to-end: PreToolUse tool_input MUST be redacted BEFORE state.json is written!
	// Inspect state.json, batches/*.json, status/queue diagnostics, and uploaded request.
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "UserPromptSubmit", "session_id": "s-red", "turn_id": "t1", "cwd": h.cwd,
		"prompt": "Check if req.Password == \"\" with postgres://admin:TRACKABLE_PROMPT_PASS_111@db:5432/app",
	})
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "PreToolUse", "session_id": "s-red", "turn_id": "t1", "cwd": h.cwd,
		"tool_name": "Bash", "tool_use_id": "tu-1",
		"tool_input": map[string]any{
			"command":  "psql postgres://admin:TRACKABLE_PRE_DB_999@db:5432/app",
			"password": "TRACKABLE_MAP_KEY_PASS_222",
			"header":   "Authorization: Bearer TRACKABLE_BEARER_TOKEN_333",
		},
	})
	stateBytes, err := os.ReadFile(filepath.Join(h.cfgDir, "ragflow", "memory-hook", "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"TRACKABLE_PROMPT_PASS_111", "TRACKABLE_PRE_DB_999", "TRACKABLE_MAP_KEY_PASS_222", "TRACKABLE_BEARER_TOKEN_333"} {
		if strings.Contains(string(stateBytes), leak) {
			t.Fatalf("A9 violation: secret %q persisted verbatim into state.json:\n%s", leak, stateBytes)
		}
	}
	if !strings.Contains(string(stateBytes), "req.Password") {
		t.Fatalf("ordinary code req.Password wrongly stripped from state.json")
	}

	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "PostToolUse", "session_id": "s-red", "turn_id": "t1", "cwd": h.cwd,
		"tool_name": "Bash", "tool_use_id": "tu-1",
		"tool_input":    map[string]any{"command": "go test ./..."},
		"tool_response": map[string]any{"exit_code": 1, "stderr": "failed with sk-proj-TRACKABLE_POST_SECRET_888"},
	})
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "Stop", "session_id": "s-red", "turn_id": "t1", "cwd": h.cwd,
		"last_assistant_message": "Checked req.Password.",
	})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-red", "cwd": h.cwd})

	// Inspect batch file on disk AND diagnostic output on retry failure.
	failUpload.Store(true)
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	batchFiles, _ := filepath.Glob(filepath.Join(h.cfgDir, "ragflow", "memory-hook", "batches", "*.json"))
	if len(batchFiles) != 1 {
		t.Fatalf("expected 1 retry batch file, got %d", len(batchFiles))
	}
	batchDisk, _ := os.ReadFile(batchFiles[0])
	_, stOut, _ := h.run([]string{"memory", "status", "--output", "json"}, "")
	_, qlOut, _ := h.run([]string{"memory", "queue", "list"}, "")
	for _, leak := range []string{"TRACKABLE_PROMPT_PASS_111", "TRACKABLE_PRE_DB_999", "TRACKABLE_POST_SECRET_888", "TRACKABLE_ERR_SECRET_777"} {
		if strings.Contains(string(batchDisk), leak) || strings.Contains(stOut, leak) || strings.Contains(qlOut, leak) {
			t.Fatalf("A9 violation: secret %q leaked into batch/status/queue", leak)
		}
	}
	// Restore server, retry upload, verify uploaded payload is redacted & preserves ordinary code.
	failUpload.Store(false)
	h.now = h.now.Add(time.Minute)
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 {
		t.Fatalf("expected 1 uploaded batch, got %d", len(uploads))
	}
	upJSON, _ := json.Marshal(uploads[0])
	if strings.Contains(string(upJSON), "TRACKABLE_") || !strings.Contains(string(upJSON), "req.Password") {
		t.Fatalf("A9 upload mismatch: %s", upJSON)
	}
	uploads = nil
	mu.Unlock()

	// 2. A10: Client-side attachment redaction MUST strip expires=, Azure SAS (sv/se/sp/sas),
	// x-amz-security-token=, x-goog-credential=, and short base64 data URIs!
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "UserPromptSubmit", "session_id": "s-att-align", "turn_id": "t1", "cwd": h.cwd, "prompt": "",
		"attachments": []any{
			map[string]any{
				"count":     1,
				"filename":  "spec.png",
				"mime_type": "image/png",
				"note":      "see https://cdn.example.com/a.png?expires=1799999999 and https://blob.example.com/b.png?sv=2022-11-02&se=2026-12-17&sp=r and https://s3.example.com/c.png?x-amz-security-token=tok and https://gcs.example.com/d.png?x-goog-credential=cred and data:image/png;base64,AAAA",
			},
		},
	})
	_, _, _ = h.sendHook(map[string]any{
		"hook_event_name": "Stop", "session_id": "s-att-align", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "Reviewed spec.png.",
	})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-att-align", "cwd": h.cwd})
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 1 || len(uploads[0].Messages[0].Attachments) != 1 {
		t.Fatalf("A10 upload unexpected: %+v", uploads)
	}
	attNote := uploads[0].Messages[0].Attachments[0].Note
	for _, disallowed := range []string{"expires=", "sv=", "se=", "sp=", "x-amz-security-token=", "x-goog-credential=", ";base64,"} {
		if strings.Contains(strings.ToLower(attNote), disallowed) {
			t.Fatalf("A10 violation: attachment note retained disallowed token %q: %q", disallowed, attNote)
		}
	}
	uploads = nil
	mu.Unlock()

	// 3. A2 & A16: Promoted turn replay MUST NOT inflate turn count, late turn_id=t1 tool/Stop
	// MUST NOT misattribute onto active turn t2, and empty turn_id with RemindEnabled=false MUST NOT collide!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-replay", "turn_id": "t1", "cwd": h.cwd, "prompt": "turn one"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-replay", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "reply one"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-replay", "turn_id": "t2", "cwd": h.cwd, "prompt": "turn two"})
	// Replay already-promoted t1 prompt + late tool + late Stop!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-replay", "turn_id": "t1", "cwd": h.cwd, "prompt": "turn one"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-replay", "turn_id": "t1", "cwd": h.cwd, "tool_name": "Edit", "tool_use_id": "late-u1", "tool_input": map[string]any{"file_path": "MISATTRIBUTED_FROM_T1.go"}})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-replay", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "WRONG_LATE_T1_REPLY"})
	// Now legitimately finish t2.
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-replay", "turn_id": "t2", "cwd": h.cwd, "last_assistant_message": "reply two"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-replay", "cwd": h.cwd})
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 2 {
		t.Fatalf("A2 promoted-turn replay inflated turns (want 2): %+v", uploads)
	}
	t2Msg := uploads[0].Messages[1]
	if t2Msg.AgentResponse != "reply two" || len(t2Msg.Execution) != 0 {
		t.Fatalf("A16 misattributed late t1 events onto t2: %+v", t2Msg)
	}
	uploads = nil
	mu.Unlock()

	// Empty turn_id with RemindEnabled=false across two turns MUST produce 2 distinct turns!
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-notid", "cwd": h.cwd, "prompt": "same text"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-notid", "cwd": h.cwd, "last_assistant_message": "ans 1"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-notid", "cwd": h.cwd, "prompt": "same text"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-notid", "cwd": h.cwd, "last_assistant_message": "ans 2"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-notid", "cwd": h.cwd})
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 || len(uploads[0].Messages) != 2 {
		t.Fatalf("A2 empty turn_id with RemindEnabled=false collided (want 2 turns): %+v", uploads)
	}
	uploads = nil
	mu.Unlock()

	// 4. A14 & A22: Exact 8,000-rune & Priority-3 (subagent/mcp) budget, plus exact 32,000-rune multi-turn seal & active wake!
	exactP3 := []service.MemoryExecutionItem{
		{Type: "edit", Path: "p1.go"},
		{Type: "git", Action: "commit", Commit: "p2sha", Status: "passed"},
		{Type: "subagent", AgentType: "research", Summary: "p3 subagent summary", Status: "completed"},
		{Type: "mcp", Tool: "github_list", Summary: "p3 mcp summary", Status: "passed"},
		{Type: "read", Paths: []string{strings.Repeat("a", 6500)}},
	}
	keptAll, omAll := applyTurnExecutionBudget(exactP3, 8000)
	if omAll != 0 || len(keptAll) != 5 {
		t.Fatalf("items within 8000-rune budget should not omit: om=%d len=%d", omAll, len(keptAll))
	}
	overP3 := append(exactP3, service.MemoryExecutionItem{Type: "read", Paths: []string{strings.Repeat("b", 3000)}})
	keptOver, omOver := applyTurnExecutionBudget(overP3, 8000)
	if omOver == 0 {
		t.Fatal("expected overflow >8000 runes to omit P4 reads")
	}
	var keptTypes []string
	for _, it := range keptOver {
		keptTypes = append(keptTypes, it.Type)
	}
	joinedTypes := strings.Join(keptTypes, ",")
	if !strings.Contains(joinedTypes, "edit,git,subagent,mcp") {
		t.Fatalf("P1/P2/P3 must outrank P4 in original order, got: %s", joinedTypes)
	}

	// Exact 32,000 runes across 2 turns MUST seal immediately & wake scheduler!
	wakeBefore := h.scheduler.wakeCount
	tsLen := utf8.RuneCountInString(h.now.Format(time.RFC3339))
	promptLen := 16000 - tsLen - 48 - 10
	t1Prompt := strings.Repeat("甲", promptLen)
	t1Reply := strings.Repeat("答", 10)
	t2Prompt := strings.Repeat("乙", promptLen)
	t2Reply := strings.Repeat("复", 10)
	if got := estimateTurnRunes(service.MemoryRawWriteTurn{ConversationAt: h.now.Format(time.RFC3339), UserInput: t1Prompt, AgentResponse: t1Reply}); got != 16000 {
		t.Fatalf("fixture turn runes = %d, want 16000", got)
	}
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-exact32k", "turn_id": "t1", "cwd": h.cwd, "prompt": t1Prompt})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-exact32k", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": t1Reply})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-exact32k", "turn_id": "t2", "cwd": h.cwd, "prompt": t2Prompt})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-exact32k", "turn_id": "t2", "cwd": h.cwd, "last_assistant_message": t2Reply})
	if h.scheduler.wakeCount <= wakeBefore {
		t.Fatalf("A14/A22 violation: exact 32,000-rune 2-turn batch did not actively wake scheduler")
	}
	_, qlExact, _ := h.run([]string{"memory", "queue", "list"}, "")
	if !strings.Contains(qlExact, `"turn_count":2`) || !strings.Contains(qlExact, `"seal_trigger":"chars"`) {
		t.Fatalf("A14/A22 violation: exact 32,000-rune 2-turn batch failed to seal: %s", qlExact)
	}
	_, _, _ = h.run([]string{"memory", "flush"}, "")

	// 5. A25: Interactive setup MUST work even when env.Stdin is nil (real binary os.Stdin fallback)!
	oldStdin := os.Stdin
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = wPipe.WriteString("1\n" + h.cwd + "\ny\nn\n")
	_ = wPipe.Close()
	os.Stdin = rPipe
	defer func() {
		os.Stdin = oldStdin
		_ = rPipe.Close()
	}()
	envNilStdin := h.env("")
	envNilStdin.Stdin = nil
	var outBuf, errBuf bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--no-hooks", "--no-scheduler", "--output", "json"}, &outBuf, &errBuf, envNilStdin)
	if code != 0 || !strings.Contains(outBuf.String(), `"memory_id":"mem-a"`) {
		t.Fatalf("A25 interactive setup with default nil env.Stdin failed: code=%d out=%s err=%s", code, outBuf.String(), errBuf.String())
	}

	// 6. A9 truncate-before-redact regression: realistic >800-rune PEM private key AND
	// 200-rune boundary-straddling JSON "password" across tool success & failure outputs
	// MUST be redacted BEFORE truncation in state.json, batches/*.json, and HTTP upload!
	uploads = nil
	h.writeConfig(memoryCLIConfigFile{
		Host:   srv.URL,
		APIKey: "ragflow-key-9876543210abcdef",
		Memory: memoryCLIMemorySection{
			Hook: memoryCLIHookSection{
				Enabled:       boolPtr(true),
				RemindEnabled: boolPtr(false),
				PrincipalID:   "user-1",
				Bindings:      []memoryCLIDirBinding{{Path: h.cwd, MemoryID: "mem-a", Enabled: true}},
			},
		},
	})
	longPEM := "-----BEGIN RSA PRIVATE KEY-----\n" +
		strings.Repeat("MIIEpAIBAAKCAQEA00112233445566778899AABBCCDDEEFFGGHHIIJJKKLLMMNN\n", 12) +
		"-----END RSA PRIVATE KEY-----"
	boundaryJSON := `{"prefix":"` + strings.Repeat("a", 178) + `","password":"TRACKABLE_BOUNDARY_PASS_999"}`
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "UserPromptSubmit", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "prompt": "Check vault tools"})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "mcp__vault__ok", "tool_use_id": "v1", "tool_response": longPEM})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "mcp__vault__fail", "tool_use_id": "v2", "tool_response": map[string]any{"isError": true, "content": []any{map[string]any{"type": "text", "text": longPEM}}}})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "mcp__vault__cfg", "tool_use_id": "v3", "tool_response": boundaryJSON})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "agent", "tool_use_id": "v4", "tool_input": map[string]any{"task": longPEM}, "tool_response": longPEM})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "ask_question", "tool_use_id": "v5", "tool_input": map[string]any{"question": longPEM}, "tool_response": map[string]any{"answer": longPEM}})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "PostToolUse", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "tool_name": "Bash", "tool_use_id": "v6", "tool_input": map[string]any{"command": "go test ./..."}, "tool_response": map[string]any{"exit_code": 1, "stderr": longPEM}})

	// Inspect state.json BEFORE Stop/SessionEnd!
	pemState, err := os.ReadFile(filepath.Join(h.cfgDir, "ragflow", "memory-hook", "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"MIIEpAIBAAKCAQEA", "BEGIN RSA PRIVATE KEY", "TRACKABLE_BOUNDARY"} {
		if strings.Contains(string(pemState), leak) {
			t.Fatalf("A9 truncate-before-redact leak %q in state.json:\n%s", leak, pemState)
		}
	}

	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "Stop", "session_id": "s-pem", "turn_id": "t1", "cwd": h.cwd, "last_assistant_message": "Vault checked."})
	_, _, _ = h.sendHook(map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-pem", "cwd": h.cwd})
	pemBatchFiles, _ := filepath.Glob(filepath.Join(h.cfgDir, "ragflow", "memory-hook", "batches", "*.json"))
	if len(pemBatchFiles) != 1 {
		t.Fatalf("expected 1 sealed pem batch, got %d", len(pemBatchFiles))
	}
	pemBatchBytes, _ := os.ReadFile(pemBatchFiles[0])
	for _, leak := range []string{"MIIEpAIBAAKCAQEA", "BEGIN RSA PRIVATE KEY", "TRACKABLE_BOUNDARY"} {
		if strings.Contains(string(pemBatchBytes), leak) {
			t.Fatalf("A9 truncate-before-redact leak %q in batch file:\n%s", leak, pemBatchBytes)
		}
	}
	_, _, _ = h.run([]string{"memory", "flush"}, "")
	mu.Lock()
	if len(uploads) != 1 {
		t.Fatalf("expected 1 pem upload, got %d", len(uploads))
	}
	pemUploadBytes, _ := json.Marshal(uploads[0])
	for _, leak := range []string{"MIIEpAIBAAKCAQEA", "BEGIN RSA PRIVATE KEY", "TRACKABLE_BOUNDARY"} {
		if strings.Contains(string(pemUploadBytes), leak) {
			t.Fatalf("A9 truncate-before-redact leak %q in uploaded request:\n%s", leak, pemUploadBytes)
		}
	}
	mu.Unlock()
}
