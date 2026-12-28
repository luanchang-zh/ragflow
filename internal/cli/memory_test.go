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
	code := RunMemoryCLIWithEnv([]string{"memory", "hook", "--host", host, "--config", te.config}, &stdout, &stderr, env)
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
		if turn.Source.Host != memorypkg.HostCodex || turn.Source.SessionID != "s-1" {
			t.Fatalf("turn source = %+v", turn.Source)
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
	// DSH raw envelope rejects injected user messages and hidden reasoning.
	rawInjected, _ := json.Marshal(map[string]any{
		"host": "dsh", "session_id": "dsh-inject",
		"event": map[string]any{"type": "user/message", "seq": 1, "time": 1766550000000,
			"data": map[string]any{"turn": 1, "source": map[string]any{"kind": "skill-catalog"}, "content": []any{map[string]any{"type": "text", "text": "injected"}}}},
	})
	env := te.env
	env.Stdin = bytes.NewReader(rawInjected)
	var stdout, stderr bytes.Buffer
	if code := RunMemoryCLIWithEnv([]string{"memory", "hook", "--host", "dsh", "--config", te.config}, &stdout, &stderr, env); code != 0 {
		t.Fatalf("dsh injected hook code=%d", code)
	}
	if len(te.snapshots(t, memorypkg.HostDSH, "dsh-inject")) != 0 {
		t.Fatal("injected DSH native prompt created a snapshot")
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
		if turns[i].Source.SessionID == "dsh-1" {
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

func TestMemorySetupInstallsHooksPreservesLegacyStateAndDoesNotInstallScheduler(t *testing.T) {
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
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			env := te.env
			env.LookupEnv = func(key string) (string, bool) {
				switch key {
				case "RAGFLOW_AGENT_MEMORY_STATE_DIR":
					return te.stateDir, true
				case "RAGFLOW_API_KEY":
					return "test-key", true
				case "CODEX_HOME":
					return filepath.Join(te.home, ".codex"), true
				case "WORKBUDDY_HOME":
					return filepath.Join(te.home, ".workbuddy"), true
				}
				return "", false
			}
			hostConfig := filepath.Join(te.home, ".codex", "hooks.json")
			if host == memorypkg.HostWorkBuddy {
				hostConfig = filepath.Join(te.home, ".workbuddy", "settings.json")
			}
			if err := os.MkdirAll(filepath.Dir(hostConfig), 0o700); err != nil {
				t.Fatal(err)
			}
			initial := map[string]any{
				"theme": "dark",
				"hooks": map[string]any{"Stop": []any{map[string]any{"hooks": []any{map[string]any{"type": "command", "command": "echo unrelated"}}}}},
			}
			initialBytes, _ := json.MarshalIndent(initial, "", "  ")
			if err := os.WriteFile(hostConfig, initialBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			// Existing local queue and scheduler files must not be destroyed.
			if err := os.MkdirAll(filepath.Join(te.stateDir, "batches"), 0o700); err != nil {
				t.Fatal(err)
			}
			legacyState := filepath.Join(te.stateDir, "state.json")
			legacyBatch := filepath.Join(te.stateDir, "batches", "old.json")
			if err := os.WriteFile(legacyState, []byte(`{"version":1}`), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(legacyBatch, []byte(`{"batch_id":"old"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			unitDir := filepath.Join(te.configDir, "systemd", "user")
			if err := os.MkdirAll(unitDir, 0o700); err != nil {
				t.Fatal(err)
			}
			legacyTimer := filepath.Join(unitDir, "ragflow-memory-flush.timer")
			if err := os.WriteFile(legacyTimer, []byte("legacy"), 0o600); err != nil {
				t.Fatal(err)
			}
			args := []string{"memory", "setup", "--agent-host", host, "--memory-id", "mem-1", "--server", server.URL,
				"--mode", "read_capture", "--no-scheduler", "--config", te.config, "--output", "json"}
			var stdout, stderr bytes.Buffer
			if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 0 {
				t.Fatalf("setup exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
			}
			cfg, err := memorypkg.LoadFileConfig(te.config, false)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Hosts[host].MemoryID != "mem-1" || cfg.Hosts[host].Mode != memorypkg.ModeReadCapture || cfg.Identity != "user-1" {
				t.Fatalf("config target = %+v identity=%q", cfg.Hosts[host], cfg.Identity)
			}
			data, _ := os.ReadFile(hostConfig)
			if !strings.Contains(string(data), "memory hook --host "+host) || !strings.Contains(string(data), "echo unrelated") || !strings.Contains(string(data), `"theme": "dark"`) {
				t.Fatalf("hooks file = %s", data)
			}
			for _, event := range []string{"PreToolUse", "PostToolUse", "SubagentStart", "SubagentStop"} {
				if strings.Contains(string(data), event) {
					t.Errorf("setup registered unused event %s", event)
				}
			}
			if strings.Contains(string(data), "test-key") {
				t.Fatal("API key leaked into host hooks config")
			}
			if _, err := os.Stat(legacyState); err != nil {
				t.Fatal("setup removed legacy queue state")
			}
			if _, err := os.Stat(legacyBatch); err != nil {
				t.Fatal("setup removed legacy batch")
			}
			if raw, _ := os.ReadFile(legacyTimer); string(raw) != "legacy" {
				t.Fatal("setup changed legacy scheduler file")
			}
			// Repeat setup is idempotent.
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, env); code != 0 {
				t.Fatalf("second setup exit=%d stderr=%s", code, stderr.String())
			}
			data2, _ := os.ReadFile(hostConfig)
			if strings.Count(string(data2), "memory hook --host "+host) != strings.Count(string(data), "memory hook --host "+host) {
				t.Fatalf("repeat setup duplicated hooks:\n%s", data2)
			}
			// Disable and uninstall preserve legacy files/config.
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--agent-host", host, "--memory-id", "mem-1", "--mode", "disabled", "--no-scheduler", "--config", te.config, "--output", "json"}, &stdout, &stderr, env); code != 0 {
				t.Fatalf("disable setup exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
			}
			disabledCfg, err := memorypkg.LoadFileConfig(te.config, false)
			if err != nil || disabledCfg.Hosts[host].Mode != memorypkg.ModeDisabled {
				t.Fatalf("disabled config = %+v err=%v", disabledCfg, err)
			}
			stdout.Reset()
			stderr.Reset()
			if code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--agent-host", host, "--uninstall", "--config", te.config}, &stdout, &stderr, env); code != 0 {
				t.Fatalf("uninstall exit=%d stderr=%s", code, stderr.String())
			}
			data3, _ := os.ReadFile(hostConfig)
			if strings.Contains(string(data3), "memory hook --host "+host) || !strings.Contains(string(data3), "echo unrelated") {
				t.Fatalf("uninstall hooks file = %s", data3)
			}
			if _, err := os.Stat(legacyState); err != nil {
				t.Fatal("uninstall removed legacy queue state")
			}
			if raw, _ := os.ReadFile(legacyTimer); string(raw) != "legacy" {
				t.Fatal("uninstall changed legacy scheduler files")
			}
		})
	}
}

func TestMemorySetupDSHPluginStagingWithoutScheduler(t *testing.T) {
	te := newAgentTestEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/users/me" {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "user-1"}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"id": "mem-dsh", "name": "DSH Memory", "operator_permission": 15}})
	}))
	defer server.Close()
	pluginSource, err := filepath.Abs(filepath.Join("..", "..", "plugins", "dsh-ragflow-memory"))
	if err != nil {
		t.Fatal(err)
	}
	pluginDir := filepath.Join(te.configDir, "staged-dsh")
	env := te.env
	env.LookupEnv = func(key string) (string, bool) {
		switch key {
		case "RAGFLOW_AGENT_MEMORY_STATE_DIR":
			return te.stateDir, true
		case "RAGFLOW_API_KEY":
			return "test-key", true
		}
		return "", false
	}
	var stdout, stderr bytes.Buffer
	code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--agent-host", "dsh", "--memory-id", "mem-dsh", "--server", server.URL,
		"--mode", "read_capture", "--dsh-plugin-source", pluginSource, "--dsh-plugin-dir", pluginDir,
		"--config", te.config, "--output", "json"}, &stdout, &stderr, env)
	if code != 0 {
		t.Fatalf("dsh setup exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var setupResult memorySetupResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &setupResult); err != nil {
		t.Fatalf("decode dsh setup result %q: %v", stdout.String(), err)
	}
	if setupResult.HostConfigured || setupResult.HostConfigPath != "" || setupResult.DSHPatchFile == "" || setupResult.DSHPluginDir == "" {
		t.Fatalf("dsh setup over-reported host configuration: %+v", setupResult)
	}
	if _, err := os.Stat(filepath.Join(pluginDir, "ragflow-memory", "index.js")); err != nil {
		t.Fatal(err)
	}
	patch, err := os.ReadFile(filepath.Join(pluginDir, "ragflow-memory.patch.yml"))
	if err != nil || !strings.Contains(string(patch), "- insert:") || !strings.Contains(string(patch), "id: ragflow-memory") {
		t.Fatalf("dsh patch = %s err=%v", patch, err)
	}
	if _, err := os.Stat(filepath.Join(te.configDir, "systemd", "user", "ragflow-memory-flush.timer")); !os.IsNotExist(err) {
		t.Fatal("setup installed legacy scheduler timer")
	}
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--agent-host", "dsh", "--uninstall", "--dsh-plugin-dir", pluginDir, "--config", te.config}, &stdout, &stderr, env); code != 0 {
		t.Fatalf("dsh uninstall exit=%d stderr=%s", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(pluginDir, "ragflow-memory", "index.js")); !os.IsNotExist(err) {
		t.Fatalf("staged plugin remained after uninstall: %v", err)
	}
}

func TestMemoryCLISearchReadAndLocalDiscoveryPreserved(t *testing.T) {
	te := newAgentTestEnv(t)
	var mu sync.Mutex
	var seen []string
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		calls++
		mu.Unlock()
		if r.Header.Get("Authorization") != "" || r.Header.Get(memorypkg.DesktopControlHeader) != "local-control-inst-1" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/retrieve"):
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			kind := "facts"
			if types, ok := body["types"].([]any); ok && len(types) == 1 && types[0] == "raw" {
				kind = "raw"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": []map[string]any{{
				"message_id": 7, "message_type": "raw", "content": "local " + kind, "valid_at": "2026-12-25 09:00:00", "status": true,
			}}})
		case strings.Contains(r.URL.Path, "/content"):
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": map[string]any{
				"message_id": 7, "message_type": "raw", "content": "local record", "valid_at": "2026-12-25 09:00:00", "status": true,
			}})
		case r.URL.Path == "/api/v1/users/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": map[string]any{"id": "local-owner"}})
		case strings.HasSuffix(r.URL.Path, "/config"):
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": map[string]any{"id": "mem-1", "name": "Local Memory", "operator_permission": 15}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	instancePath := memorypkg.InstancePathInDir(te.configDir)
	if err := memorypkg.SaveDesktopInstance(instancePath, &memorypkg.DesktopInstance{
		Version: memorypkg.DesktopInstanceVersion, InstanceID: "inst-1", PID: os.Getpid(),
		Endpoint: server.URL, ControlToken: "local-control-inst-1", StartedAt: "2026-12-25T09:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
	cfgValue := memorypkg.DefaultFileConfig()
	cfg := &cfgValue
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadCapture, AgentID: "codex", UserID: "local-owner"}
	te.writeConfig(t, cfg)
	var stdout, stderr bytes.Buffer
	if code := RunMemoryCLIWithEnv([]string{"memory", "setup", "--agent-host", "codex", "--memory-id", "mem-1", "--mode", "read_capture", "--no-hooks", "--no-scheduler", "--config", te.config, "--output", "json"}, &stdout, &stderr, te.env); code != 0 {
		t.Fatalf("local setup exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	loaded, err := memorypkg.LoadFileConfig(te.config, false)
	if err != nil || loaded.LocalInstanceID != "inst-1" || loaded.Identity != "local-owner" || loaded.Hosts["codex"].MemoryID != "mem-1" {
		t.Fatalf("local setup config = %+v err=%v", loaded, err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"memory", "search-facts", "hello", "--output", "json"}, "local facts"},
		{[]string{"memory", "search-messages", "--output", "json"}, "local raw"},
		{[]string{"memory", "read-record", "7", "--output", "json"}, "local record"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := RunMemoryCLIWithEnv(tc.args, &stdout, &stderr, te.env); code != 0 || !strings.Contains(stdout.String(), tc.want) {
			t.Fatalf("%v exit=%d out=%s err=%s", tc.args, code, stdout.String(), stderr.String())
		}
	}
	for _, args := range [][]string{
		{"memory", "search", "x", "--config", te.config},
		{"memory", "search-facts", "--memory-id", "other", "x"},
		{"memory", "read-record", "7", "--host", "dsh"},
		{"memory", "add", "--content", "x"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := RunMemoryCLIWithEnv(args, &stdout, &stderr, te.env); code != 2 {
			t.Fatalf("%v accepted: %d", args, code)
		}
	}
	// Hook remains local-only; flush performs no network I/O and does not create
	// or touch old queue files.
	te.hook(t, memorypkg.HostCodex, promptEvent(memorypkg.HostCodex, "s-local", "t1", "offline hook turn"))
	te.hook(t, memorypkg.HostCodex, stopEvent(memorypkg.HostCodex, "s-local", "t1", "local answer"))
	te.hook(t, memorypkg.HostCodex, map[string]any{"hook_event_name": "SessionEnd", "session_id": "s-local"})
	if len(te.turns(t)) != 1 {
		t.Fatal("local hook did not publish spool turn")
	}
	mu.Lock()
	beforeFlush := calls
	mu.Unlock()
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "flush", "--config", te.config, "--output", "json"}, &stdout, &stderr, te.env); code != 0 {
		t.Fatalf("flush exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), `"managed_by":"desktop-spool"`) {
		t.Fatalf("flush output = %s", stdout.String())
	}
	mu.Lock()
	if calls != beforeFlush {
		t.Fatalf("CLI flush performed network I/O: %v", seen)
	}
	mu.Unlock()
	// Queue list exposes the new spool manifest state surface (empty until the
	// Desktop consumer runs); queue commands remain parseable.
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "queue", "list", "--config", te.config, "--output", "json"}, &stdout, &stderr, te.env); code != 0 || !strings.Contains(stdout.String(), `"batches":[]`) {
		t.Fatalf("queue list exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	// Recall remains available after spool turns were published.
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "search-messages", "q", "--output", "json"}, &stdout, &stderr, te.env); code != 0 {
		t.Fatalf("recall after spool turn exit=%d err=%s", code, stderr.String())
	}
	// Disabled target blocks recall locally.
	cfg.Hosts[memorypkg.HostCodex] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeDisabled}
	te.writeConfig(t, cfg)
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "search-messages", "q"}, &stdout, &stderr, te.env); code != 2 || !strings.Contains(stderr.String(), "readable memory target") {
		t.Fatalf("disabled recall exit=%d err=%s", code, stderr.String())
	}
}

func TestMemoryCLISearchPreviewSourcesAndReadOnlySelection(t *testing.T) {
	te := newAgentTestEnv(t)
	var retrieveBody map[string]any
	var contentPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/retrieve"):
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &retrieveBody)
			if retrieveBody["query"] == "disabled" {
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 409, "message": "Facts pipeline is disabled; query raw records explicitly."})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": []map[string]any{
				{"message_id": 1, "message_type": "memory_facts", "content": strings.Repeat("fact ", 8), "valid_at": "2026-12-24 10:00:00", "status": true, "sources": []map[string]any{{"raw_message_id": "9"}}},
				{"message_id": 2, "message_type": "observation", "content": "obs body", "valid_at": "2026-12-24 10:01:00", "status": true, "sources": []map[string]any{{"fact_id": "1", "raw_id": "9"}}},
			}})
		case strings.HasSuffix(r.URL.Path, "/content"):
			contentPath = r.URL.String()
			if strings.Contains(r.URL.Path, ":99/") {
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": map[string]any{"message_id": 99, "message_type": "raw", "content": "hidden", "status": false}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": map[string]any{
				"message_id": 7, "message_type": "raw", "origin": "hook", "content": "complete raw body", "valid_at": "2026-12-24 10:00:00", "status": true,
			}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := te.baseConfig(server.URL)
	cfg.APIKey = "test-key"
	cfg.DefaultHost = memorypkg.HostCodex
	cfg.Hosts[memorypkg.HostDSH] = memorypkg.HostTarget{MemoryID: "mem-1", Mode: memorypkg.ModeReadOnly, UserID: "user-1"}
	te.writeConfig(t, cfg)
	var stdout, stderr bytes.Buffer
	if code := RunMemoryCLIWithEnv([]string{"memory", "search-facts", "fact", "--preview-chars", "12", "--output", "json"}, &stdout, &stderr, te.env); code != 0 {
		t.Fatalf("search-facts exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	var searchResp memorypkg.SearchResponse
	if err := json.Unmarshal(stdout.Bytes(), &searchResp); err != nil || len(searchResp.Results) != 2 {
		t.Fatalf("search response %q err=%v", stdout.String(), err)
	}
	if !searchResp.Results[0].Truncated || len(searchResp.Results[0].SourceIDs) != 1 || searchResp.Results[0].SourceIDs[0] != "9" {
		t.Fatalf("fact preview/source = %+v", searchResp.Results[0])
	}
	if len(searchResp.Results[1].Sources) != 1 || searchResp.Results[1].Sources[0].FactID != "1" || searchResp.Results[1].Sources[0].RawID != "9" {
		t.Fatalf("observation sources = %+v", searchResp.Results[1])
	}
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "search-facts", "disabled", "--output", "json"}, &stdout, &stderr, te.env); code != 1 || !strings.Contains(stdout.String(), `"code":"PIPELINE_DISABLED"`) {
		t.Fatalf("disabled search exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "read-record", "7", "--output", "json"}, &stdout, &stderr, te.env); code != 0 || !strings.Contains(stdout.String(), "complete raw body") {
		t.Fatalf("read-record exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if !strings.HasSuffix(contentPath, "/content") || strings.Contains(contentPath, "view=") {
		t.Fatalf("content path = %q", contentPath)
	}
	stdout.Reset()
	stderr.Reset()
	if code := RunMemoryCLIWithEnv([]string{"memory", "search-messages", "q", "--filter-host", "dsh", "--output", "json"}, &stdout, &stderr, te.env); code != 0 {
		t.Fatalf("filter-host exit=%d err=%s", code, stderr.String())
	}
	if retrieveBody["host"] != "dsh" {
		t.Fatalf("filter-host body = %+v", retrieveBody)
	}
}
