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

package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	memorypkg "ragflow/internal/memory"
)

type agentTestEnv struct {
	env       MemoryCLIEnv
	configDir string
	stateDir  string
	config    string
	home      string
	now       time.Time
	nowMu     sync.Mutex
	calls     int32
}

func newAgentTestEnv(t *testing.T) *agentTestEnv {
	t.Helper()
	dir := t.TempDir()
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	te := &agentTestEnv{
		configDir: filepath.Join(dir, "config"),
		stateDir:  filepath.Join(dir, "config", "ragflow", "agent-memory"),
		home:      home,
		now:       time.Date(2026, 12, 24, 10, 0, 0, 0, time.Local),
	}
	te.config = filepath.Join(te.configDir, "ragflow", "agent-memory", "config.json")
	client := &http.Client{Timeout: 2 * time.Second, Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		atomic.AddInt32(&te.calls, 1)
		return http.DefaultTransport.RoundTrip(r)
	})}
	vars := map[string]string{"RAGFLOW_AGENT_MEMORY_STATE_DIR": te.stateDir}
	te.env = MemoryCLIEnv{
		LookupEnv: func(key string) (string, bool) {
			v, ok := vars[key]
			return v, ok
		},
		UserConfigDir: func() (string, error) { return te.configDir, nil },
		HomeDir:       func() (string, error) { return te.home, nil },
		Getwd:         func() (string, error) { return home, nil },
		HTTPClient:    client,
		Now: func() time.Time {
			te.nowMu.Lock()
			defer te.nowMu.Unlock()
			return te.now
		},
		Executable: func() (string, error) { return "/usr/local/bin/ragflow-cli", nil },
	}
	return te
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (te *agentTestEnv) advance(d time.Duration) {
	te.nowMu.Lock()
	te.now = te.now.Add(d)
	te.nowMu.Unlock()
}

func (te *agentTestEnv) writeConfig(t *testing.T, cfg *memorypkg.FileConfig) {
	t.Helper()
	if err := memorypkg.SaveFileConfig(te.config, cfg); err != nil {
		t.Fatal(err)
	}
}

func (te *agentTestEnv) baseConfig(serverURL string) *memorypkg.FileConfig {
	cfg := memorypkg.DefaultFileConfig()
	cfg.ServerURL = serverURL
	cfg.Identity = "user-1"
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: "codex"}
	cfg.Hosts[memorypkg.HostDSH] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: "dsh"}
	cfg.Hosts[memorypkg.HostWorkBuddy] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: "workbuddy"}
	return &cfg
}

func (te *agentTestEnv) hook(t *testing.T, host string, event map[string]any) string {
	t.Helper()
	raw, _ := json.Marshal(event)
	env := te.env
	env.Stdin = bytes.NewReader(raw)
	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"capture-memory", host, "--config", te.config}, &stdout, &stderr, env)
	if code != 0 {
		t.Fatalf("hook exit=%d stderr=%s", code, stderr.String())
	}
	var out map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &out); err != nil {
		t.Fatalf("hook output %q: %v", stdout.String(), err)
	}
	if hso, ok := out["hookSpecificOutput"].(map[string]any); ok {
		if s, _ := hso["additionalContext"].(string); s != "" {
			return s
		}
	}
	s, _ := out["additionalContext"].(string)
	return s
}

func (te *agentTestEnv) turns(t *testing.T) []memorypkg.SpoolTurn {
	t.Helper()
	store := memorypkg.OpenSpoolStore(te.stateDir)
	names, err := store.ListTurnFiles()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]memorypkg.SpoolTurn, 0, len(names))
	for _, name := range names {
		turn, err := store.ReadTurnFile(name)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, turn)
	}
	return out
}

func (te *agentTestEnv) snapshots(t *testing.T, host, session string) []memorypkg.SpoolSnapshot {
	t.Helper()
	snaps, err := memorypkg.OpenSpoolStore(te.stateDir).ListSnapshots(host, session)
	if err != nil {
		t.Fatal(err)
	}
	return snaps
}

func promptEvent(host, session, turn, prompt string) map[string]any {
	ev := map[string]any{
		"hook_event_name": "UserPromptSubmit",
		"session_id":      session,
		"turn_id":         turn,
		"prompt":          prompt,
		"timestamp":       "2026-12-24T10:00:00+08:00",
	}
	if host == memorypkg.HostWorkBuddy {
		delete(ev, "turn_id")
		if turn != "" {
			ev["generation_id"] = turn
		}
	}
	return ev
}

func stopEvent(host, session, turn, reply string) map[string]any {
	ev := map[string]any{
		"hook_event_name":        "Stop",
		"session_id":             session,
		"turn_id":                turn,
		"last_assistant_message": reply,
		"timestamp":              "2026-12-24T10:00:05+08:00",
	}
	if host == memorypkg.HostWorkBuddy {
		delete(ev, "turn_id")
		if turn != "" {
			ev["generation_id"] = turn
		}
	}
	return ev
}

func TestMemoryHookCompleteTurnReminderRedactionAndSessionEnd(t *testing.T) {
	te := newAgentTestEnv(t)
	cfg := te.baseConfig("http://127.0.0.1:1")
	cfg.LocalInstanceID = "inst-local"
	te.writeConfig(t, cfg)
	beforeCalls := atomic.LoadInt32(&te.calls)

	// First prompt reminds once; duplicate replay neither re-reminds nor adds a
	// second snapshot.
	first := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-1", "t1", "run tests with Bearer abcdefghijklmnopqrstuvwxyz"))
	if !strings.Contains(first, "memory_search_facts") || !strings.Contains(first, "memory_read_record") {
		t.Fatalf("first reminder = %q", first)
	}
	if again := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-1", "t1", "run tests with Bearer abcdefghijklmnopqrstuvwxyz")); again != "" {
		t.Fatalf("duplicate prompt reminded again: %q", again)
	}
	if second := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-1", "t2", "second turn")); second != "" {
		t.Fatalf("second prompt should not remind: %q", second)
	}
	// Compaction arms a one-shot reminder for the next human prompt.
	te.hook(t, memorypkg.HostCodex, map[string]any{"hook_event_name": "PostCompact", "session_id": "s-1", "trigger": "auto"})
	if afterCompact := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-1", "t3", "third turn")); !strings.Contains(afterCompact, "memory_search_facts") {
		t.Fatalf("post-compaction reminder missing: %q", afterCompact)
	}
	// Tool hook events are not persisted as half-turn state.
	te.hook(t, memorypkg.HostCodex, map[string]any{
		"hook_event_name": "PostToolUse", "session_id": "s-1", "turn_id": "t3",
		"tool_name": "Bash", "tool_use_id": "c1",
		"tool_input":    map[string]any{"command": "go test ./..."},
		"tool_response": map[string]any{"exit_code": 0, "stdout": "PASS"},
	})
	for _, turn := range []string{"t1", "t2", "t3"} {
		te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "s-1", turn, "reply "+turn))
	}
	turns := te.turns(t)
	if len(turns) != 3 {
		t.Fatalf("published turns = %d, want 3", len(turns))
	}
	for _, turn := range turns {
		serialized, _ := json.Marshal(turn)
		if strings.Contains(string(serialized), "abcdefghijklmnopqrstuvwxyz") {
			t.Fatalf("secret leaked into spool turn: %s", serialized)
		}
		if turn.Target.MemoryID != "mem-1" || turn.Target.InstanceID != "inst-local" || turn.Target.Identity != "user-1" {
			t.Fatalf("turn target = %+v", turn.Target)
		}
		if turn.Target.Host != memorypkg.HostCodex || turn.SessionID != "s-1" {
			t.Fatalf("turn source = %+v", turn.Target)
		}
	}
	t1 := findTurn(turns, "t1")
	if t1 == nil || !strings.Contains(t1.Turn.UserInput, "[REDACTED]") || t1.Turn.AgentResponse != "reply t1" || t1.Turn.TurnStatus != memorypkg.TurnStatusCompleted {
		t.Fatalf("t1 = %+v", t1)
	}
	// Duplicate Stop must not publish another turn.
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "s-1", "t1", "reply t1"))
	if len(te.turns(t)) != 3 {
		t.Fatal("duplicate stop published a second turn")
	}
	// No end signal: a prompt-only snapshot is never published and SessionEnd
	// removes it while leaving a lightweight end marker.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-2", "open", "unfinished question"))
	te.hook(t, memorypkg.HostCodex, map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-2"})
	if len(te.turns(t)) != 3 {
		t.Fatal("incomplete turn was published without an end signal")
	}
	store := memorypkg.OpenSpoolStore(te.stateDir)
	if snaps := te.snapshots(t, memorypkg.HostCodex, "s-2"); len(snaps) != 0 {
		t.Fatalf("SessionEnd left snapshots: %+v", snaps)
	}
	if !store.SessionEnded(memorypkg.HostCodex, "s-2") {
		t.Fatal("SessionEnd marker missing")
	}
	if atomic.LoadInt32(&te.calls) != beforeCalls {
		t.Fatal("hook performed network I/O")
	}
}

func findTurn(turns []memorypkg.SpoolTurn, id string) *memorypkg.SpoolTurn {
	for i := range turns {
		if turns[i].TurnID == id {
			return &turns[i]
		}
	}
	return nil
}

func TestMemoryHookPausedResumesAndAmbiguousStopSkips(t *testing.T) {
	te := newAgentTestEnv(t)
	te.writeConfig(t, te.baseConfig("http://127.0.0.1:1"))
	// Paused/waits for input: no stop means no published turn, snapshot stays.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "paused", "t1", "pause me"))
	if len(te.turns(t)) != 0 || len(te.snapshots(t, memorypkg.HostCodex, "paused")) != 1 {
		t.Fatal("pause did not keep one in-memory/snapshot turn without publishing")
	}
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "paused", "t1", "finished after resume"))
	if turns := te.turns(t); len(turns) != 1 || turns[0].Turn.AgentResponse != "finished after resume" {
		t.Fatalf("resumed turn = %+v", turns)
	}
	// Two active turns and a Stop without turn_id cannot be attributed.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "amb", "", "one"))
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "amb", "", "two"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "amb", "", "guess"))
	if len(te.turns(t)) != 1 {
		t.Fatal("ambiguous Stop guessed a turn")
	}
	te.hook(t, memorypkg.HostCodex, map[string]any{"hook_event_name": "SessionEnd", "session_id": "amb"})
	if len(te.snapshots(t, memorypkg.HostCodex, "amb")) != 0 {
		t.Fatal("ambiguous snapshots remained after SessionEnd")
	}
}

func TestMemoryHookCodexTrustedTranscriptInterruptOddSamplesAndInjection(t *testing.T) {
	te := newAgentTestEnv(t)
	te.writeConfig(t, te.baseConfig("http://127.0.0.1:1"))
	codexHome := filepath.Join(te.home, ".codex")
	sessionDir := filepath.Join(codexHome, "sessions", "2026", "12", "24")
	if err := os.MkdirAll(sessionDir, 0o700); err != nil {
		t.Fatal(err)
	}
	transcript := filepath.Join(sessionDir, "rollout-1.jsonl")
	lines := []string{
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"old"}}`,
		`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"old question"}]}}`,
		`{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"old answer"}]}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"old","last_agent_message":"old answer"}}`,
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"t-int"}}`,
		`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"do the long task"}]}}`,
		`{"type":"response_item","payload":{"type":"reasoning","summary":[{"type":"summary_text","text":"SECRET_REASONING"}]}}`,
		`{"type":"response_item","payload":{"type":"function_call","name":"bash","call_id":"call-1","arguments":"{\"command\":\"go test ./...\"}"}}`,
		`{"type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":{"exit_code":1,"stderr":"--- FAIL: TestThing"}}}`,
		`{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"partial public answer"}]}}`,
		`{"type":"event_msg","payload":{"type":"turn_aborted","turn_id":"t-int","reason":"interrupted"}}`,
		`{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"later answer"}]}}`,
	}
	if err := os.WriteFile(transcript, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := te.env
	origEnv := env.LookupEnv
	env.LookupEnv = func(key string) (string, bool) {
		if key == "CODEX_HOME" {
			return codexHome, true
		}
		return origEnv(key)
	}
	// use env for all hooks in this test by swapping te.env temporarily
	te.env = env
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-int", "t-int", "do the long task"))
	te.hook(t, memorypkg.HostCodex, map[string]any{
		"hook_event_name": "Interrupt", "session_id": "s-int", "turn_id": "t-int",
		"transcript_path": transcript, "interrupted": true,
	})
	turns := te.turns(t)
	if len(turns) != 1 {
		t.Fatalf("interrupt transcript turns = %+v", turns)
	}
	turn := turns[0]
	if turn.Turn.TurnStatus != memorypkg.TurnStatusInterrupted {
		t.Fatalf("status = %q", turn.Turn.TurnStatus)
	}
	if turn.Turn.AgentResponse != "partial public answer" {
		t.Fatalf("partial response = %q", turn.Turn.AgentResponse)
	}
	if strings.Contains(turn.Turn.AgentResponse, "old answer") || strings.Contains(turn.Turn.AgentResponse, "later answer") {
		t.Fatalf("transcript used another turn: %q", turn.Turn.AgentResponse)
	}
	if len(turn.Turn.Execution) == 0 || turn.Turn.Execution[0].Type != "test" || turn.Turn.Execution[0].Status != "failed" {
		t.Fatalf("transcript execution = %+v", turn.Turn.Execution)
	}
	serialized, _ := json.Marshal(turn)
	if strings.Contains(string(serialized), "SECRET_REASONING") || strings.Contains(string(serialized), "SECRET_REASONING") {
		t.Fatalf("hidden reasoning leaked: %s", serialized)
	}

	// Path escape and untrusted transcript paths are rejected; without a
	// public partial reply or execution evidence the interrupted turn is skipped.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-escape", "t2", "escape check"))
	te.hook(t, memorypkg.HostCodex, map[string]any{
		"hook_event_name": "Interrupt", "session_id": "s-escape", "turn_id": "t2",
		"transcript_path": "/etc/passwd", "interrupted": true,
	})
	if len(te.turns(t)) != 1 {
		t.Fatal("untrusted transcript path was read")
	}
	// Symlink escape inside Codex home points outside root.
	outside := filepath.Join(t.TempDir(), "outside.jsonl")
	if err := os.WriteFile(outside, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(sessionDir, "escape.jsonl")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-symlink", "t3", "symlink check"))
	te.hook(t, memorypkg.HostCodex, map[string]any{
		"hook_event_name": "Interrupt", "session_id": "s-symlink", "turn_id": "t3",
		"transcript_path": link, "interrupted": true,
	})
	if len(te.turns(t)) != 1 {
		t.Fatal("symlink transcript escape was read")
	}
	// Injected non-human prompts are ignored (no reminder or snapshot).
	injected := map[string]any{
		"hook_event_name": "UserPromptSubmit", "session_id": "s-inject", "turn_id": "i1",
		"prompt": "injected skill must not enter facts", "source": "skill-catalog",
	}
	if rem := te.hook(t, memorypkg.HostCodex, injected); rem != "" {
		t.Fatalf("injected prompt reminded: %q", rem)
	}
	if len(te.snapshots(t, memorypkg.HostCodex, "s-inject")) != 0 {
		t.Fatal("injected prompt created a snapshot")
	}
}

func TestMemoryHookWorkBuddyAndDSHOfflineAggregation(t *testing.T) {
	te := newAgentTestEnv(t)
	te.writeConfig(t, te.baseConfig("http://127.0.0.1:1"))
	// WorkBuddy uses generation_id; tools/transcript are unavailable/degraded
	// gracefully and missing answers are skipped.
	te.hook(t, memorypkg.HostWorkBuddy, promptEvent(memorypkg.HostWorkBuddy, "wb-1", "g1", "Record the release checklist."))
	te.hook(t, memorypkg.HostWorkBuddy, map[string]any{
		"hook_event_name": "PreToolUse", "session_id": "wb-1", "generation_id": "g1",
		"tool_name": "Bash", "tool_use_id": "c1", "tool_input": map[string]any{"command": "go test ./..."},
		"transcript_path": "/must/never/be/read.jsonl",
	})
	te.hook(t, memorypkg.HostWorkBuddy, stopEvent(memorypkg.HostWorkBuddy, "wb-1", "g1", "Checklist recorded."))
	te.hook(t, memorypkg.HostWorkBuddy, promptEvent(memorypkg.HostWorkBuddy, "wb-2", "", "no answer turn"))
	te.hook(t, memorypkg.HostWorkBuddy, map[string]any{
		"hook_event_name": "Stop", "session_id": "wb-2", "generation_id": "not-the-turn", "last_assistant_message": "wrong turn",
	})
	te.hook(t, memorypkg.HostWorkBuddy, map[string]any{"hook_event_name": "SessionEnd", "session_id": "wb-2"})
	turns := te.turns(t)
	if len(turns) != 1 || turns[0].Target.Host != memorypkg.HostWorkBuddy || turns[0].Turn.UserInput != "Record the release checklist." ||
		turns[0].Turn.AgentResponse != "Checklist recorded." || len(turns[0].Turn.Execution) != 0 {
		t.Fatalf("workbuddy turns = %+v", turns)
	}
	// WorkBuddy missing generation_id matches only when one active snapshot exists.
	te.hook(t, memorypkg.HostWorkBuddy, promptEvent(memorypkg.HostWorkBuddy, "wb-single", "", "single active"))
	te.hook(t, memorypkg.HostWorkBuddy, stopEvent(memorypkg.HostWorkBuddy, "wb-single", "", "single answer"))
	if len(te.turns(t)) != 2 {
		t.Fatal("single active WorkBuddy turn was not matched")
	}
	// Interrupted WorkBuddy turn with a public partial answer is valid without tools.
	te.hook(t, memorypkg.HostWorkBuddy, promptEvent(memorypkg.HostWorkBuddy, "wb-int", "g-int", "interrupt me"))
	te.hook(t, memorypkg.HostWorkBuddy, map[string]any{
		"hook_event_name": "Interrupt", "session_id": "wb-int", "generation_id": "g-int", "interrupted": true,
	})

	// DSH plugin aggregated turn/end carries prompt, public progress/answer,
	// paired tool calls, and bounded subagent evidence; hidden reasoning and
	// injected prompts never enter the spool.
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "UserPromptSubmit", "session_id": "dsh-1", "turn_id": "1",
		"prompt": "Check the queue boundary.", "source": "user",
	})
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "Stop", "session_id": "dsh-1", "turn_id": "1",
		"last_assistant_message": "All queue tests pass.", "progress": []string{"running tests"},
		"tool_calls": []map[string]any{
			{"tool_name": "bash", "tool_use_id": "c1", "tool_input": map[string]any{"command": "go test ./internal/cli/..."}, "tool_response": map[string]any{"exit_code": 0, "stdout": "PASS"}},
			{"tool_name": "mcp__ragflow__memory_search_facts", "tool_use_id": "own", "tool_input": map[string]any{"query": "x"}, "tool_response": "SECRET RECALL RETURN BODY"},
		},
		"subagents": []map[string]any{{"agent_id": "sub-1", "agent_type": "subagent", "task": "investigate", "summary": "child result", "status": "completed"}},
		"reason":    "completed",
	})
	// The standardized DSH Hook still checks whether a prompt is human.
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "UserPromptSubmit", "session_id": "dsh-inject",
		"turn_id": "1", "source": "skill-catalog", "prompt": "injected",
	})
	if len(te.snapshots(t, memorypkg.HostDSH, "dsh-inject")) != 0 {
		t.Fatal("injected DSH prompt created a snapshot")
	}
	// Subagent internal prompt does not create a human turn or reminder.
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "UserPromptSubmit", "session_id": "dsh-parent", "turn_id": "2",
		"prompt": "child task", "agent_id": "child-1",
	})
	// DSH paused turn remains only as snapshot until its own turn/end.
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "UserPromptSubmit", "session_id": "dsh-paused", "turn_id": "3",
		"prompt": "wait for auth",
	})
	turns = te.turns(t)
	if len(turns) != 3 {
		t.Fatalf("turns before dsh assertions = %d (%+v)", len(turns), turns)
	}
	var dsh *memorypkg.SpoolTurn
	for i := range turns {
		if turns[i].SessionID == "dsh-1" {
			dsh = &turns[i]
		}
	}
	if dsh == nil || dsh.Turn.AgentResponse != "All queue tests pass." || len(dsh.Turn.Progress) != 1 || len(dsh.Turn.Execution) < 2 {
		t.Fatalf("dsh turn = %+v", dsh)
	}
	serialized, _ := json.Marshal(dsh)
	if strings.Contains(string(serialized), "SECRET RECALL RETURN BODY") {
		t.Fatalf("own MCP recall body leaked into spool turn: %s", serialized)
	}
	if !strings.Contains(string(serialized), "investigate") || !strings.Contains(string(serialized), "child result") {
		t.Fatalf("subagent evidence missing: %s", serialized)
	}
	te.hook(t, memorypkg.HostDSH, map[string]any{
		"host": "dsh", "hook_event_name": "Interrupt", "session_id": "dsh-paused", "turn_id": "3",
		"interrupted": true, "last_assistant_message": "partial after pause",
	})
	if len(te.turns(t)) != 4 {
		t.Fatal("resumed DSH interrupted turn was not published")
	}
}

func TestMemoryHookTargetSwitchFreezesTurnAndIdentity(t *testing.T) {
	te := newAgentTestEnv(t)
	cfg := te.baseConfig("http://127.0.0.1:1")
	cfg.LocalInstanceID = "inst-1"
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: "codex"}
	te.writeConfig(t, cfg)
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "switch", "t1", "library one question"))
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-2", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: "codex"}
	te.writeConfig(t, cfg)
	// New prompt starts a new turn under mem-2, while t1 still belongs to mem-1.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "switch", "t2", "library two question"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "switch", "t1", "library one answer"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "switch", "t2", "library two answer"))
	turns := te.turns(t)
	if len(turns) != 2 {
		t.Fatalf("switched turns = %+v", turns)
	}
	t1, t2 := findTurn(turns, "t1"), findTurn(turns, "t2")
	if t1 == nil || t2 == nil || t1.Target.MemoryID != "mem-1" || t2.Target.MemoryID != "mem-2" {
		t.Fatalf("frozen targets = %+v / %+v", t1, t2)
	}
	if t1.Target.Identity != "user-1" || t1.Target.UserID != "user-1" {
		t.Fatalf("frozen identity = %+v", t1.Target)
	}
	// Read-only still reminds but never captures; disabled neither reminds nor captures.
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-2", Mode: memorypkg.ModeReadOnly, UserID: "user-1"}
	te.writeConfig(t, cfg)
	if rem := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "ro", "r1", "read only")); !strings.Contains(rem, "memory_search_facts") {
		t.Fatalf("read_only reminder = %q", rem)
	}
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "ro", "r1", "answer"))
	if len(te.turns(t)) != 2 {
		t.Fatal("read_only captured a turn")
	}
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-2", Mode: memorypkg.ModeDisabled}
	te.writeConfig(t, cfg)
	if rem := te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "dis", "d1", "disabled")); rem != "" {
		t.Fatalf("disabled reminded: %q", rem)
	}
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "dis", "d1", "answer"))
	if len(te.turns(t)) != 2 {
		t.Fatal("disabled captured a turn")
	}
}

func TestMemoryHookCapacityProtectsExistingTurns(t *testing.T) {
	te := newAgentTestEnv(t)
	cfg := te.baseConfig("http://127.0.0.1:1")
	te.writeConfig(t, cfg)
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "cap-1", "t1", "keep existing"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "cap-1", "t1", "answer"))
	before := len(te.turns(t))
	cfg.QueueMaxBytes = 1
	te.writeConfig(t, cfg)
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "cap-2", "t2", "must be skipped"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "cap-2", "t2", "answer"))
	if len(te.turns(t)) != before {
		t.Fatal("capacity cap did not protect existing spool files")
	}
}

func TestMemoryInstallUninstallHooks(t *testing.T) {
	for _, host := range []string{memorypkg.HostCodex, memorypkg.HostWorkBuddy} {
		t.Run(host, func(t *testing.T) {
			te := newAgentTestEnv(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-key" {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch r.URL.Path {
				case "/api/v1/users/me":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "user-1", "email": "u@example.com"}})
				case "/api/v1/memories/mem-1/config":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "mem-1", "name": "Memory", "operator_permission": 15}})
				case "/api/v1/memories/mem-other/config":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "mem-other", "name": "Other", "operator_permission": 15}})
				default:
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`{"code":403,"message":"permission denied"}`))
				}
			}))
			defer server.Close()
			env := te.env
			env.Executable = func() (string, error) {
				return filepath.Join(te.home, "bin dir", "ragflow-cli"), nil
			}
			env.LookupEnv = func(key string) (string, bool) {
				switch key {
				case "RAGFLOW_AGENT_MEMORY_STATE_DIR":
					return te.stateDir, true
				case "RAGFLOW_HOST":
					return server.URL, true
				case "RAGFLOW_API_KEY":
					return "test-key", true
				case "CODEX_HOME":
					return filepath.Join(te.home, ".codex"), true
				case "WORKBUDDY_HOME":
					return filepath.Join(te.home, ".workbuddy"), true
				}
				return "", false
			}
			configPath := filepath.Join(te.configDir, "config with space", "config.json")
			cfg := memorypkg.DefaultFileConfig()
			cfg.Identity = "user-1"
			cfg.Hosts[host] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, UserID: "user-1", AgentID: host}
			if err := memorypkg.SaveFileConfig(configPath, &cfg); err != nil {
				t.Fatal(err)
			}
			hostConfig := filepath.Join(te.home, ".codex", "hooks.json")
			if host == memorypkg.HostWorkBuddy {
				hostConfig = filepath.Join(te.home, ".workbuddy", "settings.json")
			}
			if err := os.MkdirAll(filepath.Dir(hostConfig), 0o700); err != nil {
				t.Fatal(err)
			}
			cliPath, err := env.Executable()
			if err != nil {
				t.Fatal(err)
			}
			oldManaged := quoteAgentShellArg(cliPath) + " memory hook --host " + host + " --config " + quoteAgentShellArg(configPath)
			otherConfig := buildAgentHookCommand(cliPath, host, "other.json")
			otherTool := buildAgentHookCommand("ragflow-cli-helper", host, configPath)
			initial := map[string]any{
				"theme": "dark", "thirdPartyID": int64(9007199254740993),
				"hooks": map[string]any{"Stop": []any{
					map[string]any{"hooks": []any{
						map[string]any{"type": "command", "command": "echo unrelated"},
						map[string]any{"type": "command", "command": oldManaged},
						map[string]any{"type": "command", "command": otherConfig},
						map[string]any{"type": "command", "command": otherTool},
						map[string]any{"type": "command", "command": "ragflow-cli ls datasets"},
					}},
				}},
			}
			initialBytes, _ := json.MarshalIndent(initial, "", "  ")
			if err := os.WriteFile(hostConfig, initialBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			otherHostConfig := filepath.Join(te.home, "other-host.json")
			otherInitial := []byte(`{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"ragflow-cli capture-memory dsh"}]}]}}`)
			if err := os.WriteFile(otherHostConfig, otherInitial, 0o600); err != nil {
				t.Fatal(err)
			}

			// Missing positional arguments must fail and must not inherit the old target.
			for _, args := range [][]string{
				{"install-hook"},
				{"install-hook", host},
				{"install-hook", host, "mem-1", "extra"},
				{"install-hook", host, "mem-1", "--agent-host", host},
				{"install-hook", host, "mem-1", "--mode", "disabled"},
			} {
				var stdout, stderr bytes.Buffer
				if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 2 {
					t.Fatalf("%v exit=%d stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
				}
			}
			unchanged, err := memorypkg.LoadFileConfig(configPath, false)
			if err != nil || unchanged.Hosts[host].MemoryID != "mem-1" {
				t.Fatalf("failed install changed binding: %+v err=%v", unchanged, err)
			}

			// Failed target verification must not create or replace a binding.
			freshConfig := filepath.Join(te.configDir, "fresh", "config.json")
			var stdout, stderr bytes.Buffer
			if code := RunMemoryCLIWithEnv([]string{"install-hook", host, "mem-forbidden", "--config", freshConfig}, &stdout, &stderr, env); code == 0 {
				t.Fatalf("forbidden install succeeded: %s", stdout.String())
			}
			if _, err := os.Stat(freshConfig); !os.IsNotExist(err) {
				t.Fatalf("failed install created config: %v", err)
			}

			args := []string{"install-hook", host, "mem-other", "--config", configPath, "--output", "json"}
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 0 {
				t.Fatalf("install-hook exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
			}
			var result memorySetupResult
			if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil || result.Action != "installed" || result.MemoryID != "mem-other" || !result.HostConfigured {
				t.Fatalf("install result = %q err=%v", stdout.String(), err)
			}
			loaded, err := memorypkg.LoadFileConfig(configPath, false)
			if err != nil || loaded.Hosts[host].MemoryID != "mem-other" || loaded.ServerURL != server.URL || loaded.Identity != "user-1" {
				t.Fatalf("config target = %+v err=%v", loaded, err)
			}
			data, _ := os.ReadFile(hostConfig)
			wantCommand := quoteAgentShellArg(cliPath) + " capture-memory " + host + " --config " + quoteAgentShellArg(configPath)
			if !strings.Contains(string(data), wantCommand) || !strings.Contains(string(data), `"echo unrelated"`) ||
				!strings.Contains(string(data), `"ragflow-cli ls datasets"`) || !strings.Contains(string(data), `"theme": "dark"`) {
				t.Fatalf("hooks file = %s", data)
			}
			if strings.Contains(string(data), "memory hook") {
				t.Fatalf("legacy managed hook was not replaced: %s", data)
			}
			for _, event := range []string{"PreToolUse", "PostToolUse", "SubagentStart", "SubagentStop"} {
				if strings.Contains(string(data), event) {
					t.Errorf("install registered unused event %s", event)
				}
			}
			if strings.Contains(string(data), "test-key") {
				t.Fatal("API key leaked into host hooks config")
			}

			// Repeat install is idempotent.
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 0 {
				t.Fatalf("second install exit=%d stderr=%s", code, stderr.String())
			}
			data2, _ := os.ReadFile(hostConfig)
			if strings.Count(string(data2), wantCommand) != strings.Count(string(data), wantCommand) {
				t.Fatalf("repeat install duplicated hooks:\n%s", data2)
			}

			// Uninstall removes only this tool's registration and leaves other hosts intact.
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv([]string{"uninstall-hook", host, "--config", configPath, "--output", "json"}, &stdout, &stderr, env); code != 0 {
				t.Fatalf("uninstall exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
			}
			data3, _ := os.ReadFile(hostConfig)
			if !bytes.Contains(data3, []byte("9007199254740993")) || !strings.Contains(string(data3), otherConfig) || !strings.Contains(string(data3), otherTool) || strings.Contains(string(data3), wantCommand) || strings.Contains(string(data3), "memory hook") ||
				!strings.Contains(string(data3), `"echo unrelated"`) || !strings.Contains(string(data3), `"ragflow-cli ls datasets"`) {
				t.Fatalf("uninstall hooks file = %s", data3)
			}
			if otherAfter, _ := os.ReadFile(otherHostConfig); !bytes.Equal(otherAfter, otherInitial) {
				t.Fatalf("uninstall touched another host config: %s", otherAfter)
			}
			for _, args := range [][]string{{"uninstall-hook"}, {"uninstall-hook", host, "extra"}, {"uninstall-hook", host, "--uninstall"}} {
				stdout.Reset()
				stderr.Reset()
				if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 2 {
					t.Fatalf("%v exit=%d stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
				}
			}
		})
	}
}

func TestMemoryInstallDSHPluginAndLegacyCommands(t *testing.T) {
	te := newAgentTestEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/users/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "user-1"}})
		case "/api/v1/memories/mem-dsh/config":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "mem-dsh", "name": "DSH Memory", "operator_permission": 15}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	pluginSource, err := filepath.Abs(filepath.Join("..", "..", "plugins", "dsh-ragflow-memory"))
	if err != nil {
		t.Fatal(err)
	}
	pluginDir := filepath.Join(te.configDir, "staged with space")
	env := te.env
	env.LookupEnv = func(key string) (string, bool) {
		switch key {
		case "RAGFLOW_AGENT_MEMORY_STATE_DIR":
			return te.stateDir, true
		case "RAGFLOW_HOST":
			return server.URL, true
		case "RAGFLOW_API_KEY":
			return "test-key", true
		case "RAGFLOW_DSH_PLUGIN_SOURCE":
			return pluginSource, true
		case "RAGFLOW_DSH_PLUGIN_DIR":
			return pluginDir, true
		}
		return "", false
	}
	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"install-hook", "dsh", "mem-dsh", "--config", te.config, "--output", "json"}, &stdout, &stderr, env)
	if code != 0 {
		t.Fatalf("dsh install exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var result memorySetupResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode dsh result %q: %v", stdout.String(), err)
	}
	if result.HostConfigured || result.HostConfigPath != "" || result.DSHPatchFile == "" || result.DSHPluginDir == "" {
		t.Fatalf("dsh install over-reported host configuration: %+v", result)
	}
	adapter, err := os.ReadFile(filepath.Join(pluginDir, "ragflow-memory", "adapter.js"))
	if err != nil || !strings.Contains(string(adapter), "capture-memory") || strings.Contains(string(adapter), "'memory', 'hook'") {
		t.Fatalf("staged adapter = %s err=%v", adapter, err)
	}
	patch, err := os.ReadFile(filepath.Join(pluginDir, "ragflow-memory.patch.yml"))
	if err != nil || !strings.Contains(string(patch), "- insert:") || !strings.Contains(string(patch), "id: ragflow-memory") || !strings.Contains(string(patch), te.config) {
		t.Fatalf("dsh patch = %s err=%v", patch, err)
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "ragflow-memory", "keep.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"uninstall-hook", "dsh", "--config", te.config}, &stdout, &stderr, env); code != 0 {
		t.Fatalf("dsh uninstall exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(filepath.Join(pluginDir, "ragflow-memory", "index.js")); !os.IsNotExist(err) {
		t.Fatalf("staged plugin remained after uninstall: %v", err)
	}
	if _, err := os.Stat(filepath.Join(pluginDir, "ragflow-memory.patch.yml")); !os.IsNotExist(err) {
		t.Fatalf("staged patch remained after uninstall: %v", err)
	}
	if keep, err := os.ReadFile(filepath.Join(pluginDir, "ragflow-memory", "keep.txt")); err != nil || string(keep) != "keep" {
		t.Fatalf("uninstall removed unrelated file: %q %v", keep, err)
	}

	// Public help lists only install-hook/uninstall-hook; capture-memory stays hidden.
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"install-hook", "--help"}, &stdout, &stderr, env); code != 0 {
		t.Fatalf("help exit=%d stderr=%s", code, stderr.String())
	}
	for _, want := range []string{"install-hook <host> <memory_id>", "uninstall-hook <host>"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("help missing %q: %s", want, stdout.String())
		}
	}
	for _, unwanted := range []string{"capture-memory", "memory setup", "memory hook", "memory status", "memory queue", "search-facts", "search-messages", "read-record"} {
		if strings.Contains(stdout.String(), unwanted) {
			t.Fatalf("help disclosed %q: %s", unwanted, stdout.String())
		}
	}
	if !IsMemoryHookCommand([]string{"capture-memory", "dsh"}) || !IsMemoryHookCommand([]string{"--config", "x", "install-hook", "codex", "m"}) {
		t.Fatal("new hook commands not detected")
	}
	if IsMemoryHookCommand([]string{"memory", "status"}) || IsMemoryHookCommand([]string{"check-hook"}) {
		t.Fatal("legacy command detected as hook command")
	}
	for _, args := range [][]string{
		{"memory", "setup"},
		{"memory", "hook", "--host", "codex"},
		{"memory", "status"},
		{"memory", "queue", "list"},
		{"memory", "search-facts", "q"},
		{"memory", "read-record", "1"},
		{"check-hook", "codex"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 2 {
			t.Fatalf("legacy %v exit=%d stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
		}
	}
}

func TestMemoryCaptureLocalNoNetwork(t *testing.T) {
	for _, host := range []string{memorypkg.HostCodex, memorypkg.HostDSH, memorypkg.HostWorkBuddy} {
		t.Run(host, func(t *testing.T) {
			te := newAgentTestEnv(t)
			cfg := te.baseConfig("http://127.0.0.1:1")
			te.writeConfig(t, cfg)
			te.hook(t, host, promptEvent(host, "s-local", "t1", "offline hook turn"))
			te.hook(t, host, stopEvent(host, "s-local", "t1", "local answer"))
			te.hook(t, host, map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-local"})
			if atomic.LoadInt32(&te.calls) != 0 {
				t.Fatalf("capture performed network I/O: %d", te.calls)
			}
			if turns := te.turns(t); len(turns) != 1 {
				t.Fatalf("published turns = %d", len(turns))
			}
		})
	}
}

func TestMemoryInstallHookUsesLocalDesktopDiscovery(t *testing.T) {
	te := newAgentTestEnv(t)
	var (
		mu          sync.Mutex
		authHeaders []string
		controlHits int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(memorypkg.DesktopControlHeader) != "desktop-control-test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":401,"message":"desktop control credential required"}`))
			return
		}
		mu.Lock()
		controlHits++
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		mu.Unlock()
		switch r.URL.Path {
		case "/api/v1/users/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"local-user"}}`))
		case "/api/v1/memories/mem-local/config":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-local","name":"Local memory","operator_permission":15}}`))
		case "/api/v1/memories/mem-read-only/config":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":"mem-read-only","name":"Read only","operator_permission":1}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":404,"message":"not found"}`))
		}
	}))
	defer server.Close()
	instance := &memorypkg.DesktopInstance{
		Version:      memorypkg.DesktopInstanceVersion,
		InstanceID:   "instance-local",
		PID:          os.Getpid(),
		Endpoint:     server.URL,
		MCPEndpoint:  server.URL + "/api/v1/mcp/memory",
		ControlToken: "desktop-control-test",
		StartedAt:    time.Now().UTC().Format(time.RFC3339),
	}
	if err := memorypkg.SaveDesktopInstance(memorypkg.InstancePathInDir(te.configDir), instance); err != nil {
		t.Fatal(err)
	}

	remind := false
	cfg := memorypkg.DefaultFileConfig()
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{
		MemoryID: "mem-old", Mode: memorypkg.ModeReadCapture, AgentID: "custom-agent", RemindEnabled: &remind, UserID: "old-user",
	}
	cfg.Hosts[memorypkg.HostWorkBuddy] = memorypkg.HostTarget{MemoryID: "mem-workbuddy", Mode: memorypkg.ModeReadOnly}
	te.writeConfig(t, &cfg)

	cliPath := filepath.Join(te.home, "bin dir", "ragflow-cli")
	env := te.env
	env.Executable = func() (string, error) { return cliPath, nil }
	var stdout, stderr bytes.Buffer
	if code := RunMemoryCLIWithEnv([]string{"install-hook", "codex", "mem-local", "--config", te.config, "--output", "json"}, &stdout, &stderr, env); code != 0 {
		t.Fatalf("local install exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var result memorySetupResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil || result.Action != "installed" || result.MemoryID != "mem-local" || result.ServerURL != server.URL || !result.HostConfigured {
		t.Fatalf("local install result = %q err=%v", stdout.String(), err)
	}
	loaded, err := memorypkg.LoadFileConfig(te.config, false)
	if err != nil {
		t.Fatal(err)
	}
	target := loaded.Hosts[memorypkg.HostCodex]
	if target.MemoryID != "mem-local" || target.AgentID != "custom-agent" || target.UserID != "local-user" ||
		target.RemindEnabled == nil || *target.RemindEnabled || loaded.Hosts[memorypkg.HostWorkBuddy].MemoryID != "mem-workbuddy" {
		t.Fatalf("local binding = %+v hosts=%+v", target, loaded.Hosts)
	}
	if loaded.LocalInstanceID != "instance-local" || loaded.MCPEndpoint != instance.MCPEndpoint || loaded.ServerURL != "" || loaded.APIKey != "" {
		t.Fatalf("local config fields = %+v", loaded)
	}
	rawConfig, err := os.ReadFile(te.config)
	if err != nil || strings.Contains(string(rawConfig), "desktop-control-test") {
		t.Fatalf("local config leaked control credential: %s err=%v", rawConfig, err)
	}
	hookPath := filepath.Join(te.home, ".codex", "hooks.json")
	hooks, err := os.ReadFile(hookPath)
	wantCommand := quoteAgentShellArg(cliPath) + " capture-memory codex --config " + quoteAgentShellArg(te.config)
	if err != nil || !strings.Contains(string(hooks), wantCommand) || strings.Contains(string(hooks), "desktop-control-test") {
		t.Fatalf("local hooks = %s err=%v", hooks, err)
	}
	mu.Lock()
	if controlHits == 0 || len(authHeaders) != controlHits {
		t.Fatalf("local discovery requests = %d auth=%v", controlHits, authHeaders)
	}
	for _, auth := range authHeaders {
		if auth != "" {
			t.Fatalf("local discovery used bearer auth %q", auth)
		}
	}
	mu.Unlock()

	// A read-only target fails before writing the target or any host hook.
	freshConfig := filepath.Join(te.configDir, "fresh-local", "config.json")
	env.Executable = func() (string, error) { return filepath.Join(te.home, "other bin", "ragflow-cli"), nil }
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"install-hook", "workbuddy", "mem-read-only", "--config", freshConfig}, &stdout, &stderr, env); code != 1 {
		t.Fatalf("read-only local install exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(freshConfig); !os.IsNotExist(err) {
		t.Fatalf("read-only install wrote config: %v", err)
	}
	if _, err := os.Stat(filepath.Join(te.home, ".workbuddy", "settings.json")); !os.IsNotExist(err) {
		t.Fatalf("read-only install wrote hooks: %v", err)
	}
}

func TestHookInstallRestoresFilesOnBindingFailure(t *testing.T) {
	for _, host := range []string{"codex", "workbuddy", "dsh"} {
		t.Run(host, func(t *testing.T) {
			te := newAgentTestEnv(t)
			source, err := filepath.Abs("../../plugins/dsh-ragflow-memory")
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/users/me" {
					w.Write([]byte(`{"code":0,"data":{"id":"u"}}`))
					return
				}
				// Make the final rename fail after the existing binding has been read.
				if err := os.MkdirAll(te.config, 0700); err != nil {
					t.Error(err)
				}
				w.Write([]byte(`{"code":0,"data":{"id":"m","operator_permission":15}}`))
			}))
			defer server.Close()
			vars := map[string]string{"RAGFLOW_DSH_PLUGIN_SOURCE": source, "RAGFLOW_HOST": server.URL, "RAGFLOW_API_KEY": "test"}
			te.env.LookupEnv = func(key string) (string, bool) { v, ok := vars[key]; return v, ok }
			path, err := hookConfigPath(te.env, host)
			if err != nil {
				t.Fatal(err)
			}
			pluginDir := resolveDSHPluginTargetDir(te.config, te.env)
			if host == "dsh" {
				path = filepath.Join(pluginDir, "ragflow-memory", "index.js")
			}
			before := []byte(`{"keep":true}`)
			if host != "workbuddy" {
				if err := memorypkg.WritePrivateFile(path, before); err != nil {
					t.Fatal(err)
				}
			}
			var out, diag bytes.Buffer
			code := RunMemoryCLIWithEnv([]string{"install-hook", host, "m"}, &out, &diag, te.env)
			if info, err := os.Stat(te.config); code != 1 || err != nil || !info.IsDir() || !strings.Contains(diag.String(), "config.json") {
				t.Fatalf("expected binding write failure: %d %s", code, diag.String())
			}
			if host == "workbuddy" {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("new hook left behind: %v", err)
				}
				return
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, before) {
				t.Fatalf("original file not restored: %s %v", got, err)
			}
			if host == "dsh" {
				for _, file := range []string{"ragflow-memory.patch.yml", "ragflow-memory/package.json", "ragflow-memory/adapter.js"} {
					if _, err := os.Stat(filepath.Join(pluginDir, file)); !os.IsNotExist(err) {
						t.Errorf("partial install: %s", file)
					}
				}
			}
		})
	}
}
