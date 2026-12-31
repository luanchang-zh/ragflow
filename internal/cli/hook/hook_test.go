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

package hook

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCodexTurn(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	dir := filepath.Join(home, "sessions")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "rollout.jsonl")
	data := `{"type":"session_meta","payload":{"id":"s"}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"before"}}
{"type":"event_msg","payload":{"type":"user_message","message":"hidden"}}
{"type":"event_msg","timestamp":"2026-12-31T10:00:00+08:00","payload":{"type":"task_started","turn_id":"t"}}
{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"<skill>hidden"}]}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"t","item":{"type":"UserMessage","content":[{"type":"text","text":"  Q\n"}]}}}
{"type":"response_item","payload":{"type":"reasoning","summary":"hidden"}}
{"type":"response_item","payload":{"type":"function_call","call_id":"a","name":"Read","arguments":"file"}}
{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"working"}]}}
{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"AgentMessage","phase":"commentary","content":[{"type":"Text","text":"working"}]}}}
{"type":"response_item","payload":{"type":"function_call","call_id":"b","name":"Read","arguments":"file"}}
{"type":"response_item","payload":{"type":"function_call_output","call_id":"b","output":{"exit_code":1,"stderr":"denied"}}}
{"type":"response_item","payload":{"type":"function_call_output","call_id":"a","output":{"stdout":"","content":[{"type":"thinking","text":"hidden"},{"type":"text","text":"  content\n"}]}}}
{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c","name":"exec","input":"tools.read_file(); cat secret"}}
{"type":"response_item","payload":{"type":"function_call","call_id":"d","name":"mcp__ragflow__memory_search_facts","arguments":"hidden"}}
{"type":"event_msg","payload":{"type":"item_completed","thread_id":"child","item":{"type":"CommandExecution","command":"hidden"}}}
{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"McpToolCall","server":"db","tool":"list","result":{"structuredContent":{"count":7}}}}}
{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t","last_agent_message":"done"}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"after"}}
{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c","output":"hidden"}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	read := func(p, id, turn string) (*Turn, error) {
		raw, _ := json.Marshal(map[string]string{"session_id": id, "turn_id": turn, "hook_event_name": "Stop", "transcript_path": p})
		return ConvertEvent("codex", raw, CaptureConfig{})
	}
	got, err := read(path, "s", "t")
	if err != nil {
		t.Fatal(err)
	}
	m := got.Message
	if m.UserInput != "  Q\n" || m.AgentResponse != "done" || m.ConversationAt != "2026-12-31T10:00:00+08:00" || len(m.Execution) != 5 {
		t.Fatalf("%+v", m)
	}
	for i, want := range []Execution{
		{"read", "success", "Read\nInput: file\nOutput:   content\n"},
		{"progress", "success", "Output: working"},
		{"read", "failed", "Read\nInput: file\nError: denied"},
		{"tool", "unknown", "exec\nInput: tools.read_file(); cat secret"},
		{"mcp", "success", "mcp__db__list\nOutput: {\"count\":7}"},
	} {
		if m.Execution[i] != want {
			t.Fatalf("event %d: %+v", i, m.Execution[i])
		}
	}
	outside := filepath.Join(home, "outside.jsonl")
	if err := os.WriteFile(outside, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.jsonl")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][3]string{{outside, "s", "t"}, {link, "s", "t"}, {path, "other", "t"}, {path, "s", "missing"}} {
		if _, err := read(bad[0], bad[1], bad[2]); err == nil {
			t.Fatal("accepted untrusted turn")
		}
	}
}

func wbWrite(t *testing.T, root, rel, content string) string {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func wbStop(t *testing.T, session, gen, path string, extra map[string]any) []byte {
	t.Helper()
	m := map[string]any{"session_id": session, "generation_id": gen, "hook_event_name": "Stop"}
	if path != "" {
		m["transcript_path"] = path
	}
	for k, v := range extra {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	return b
}

func wbMsg(id, role, text, req string, pdExtra map[string]any) map[string]any {
	pd := map[string]any{"conversationRequestId": req}
	for k, v := range pdExtra {
		pd[k] = v
	}
	typ := "input_text"
	if role == "assistant" {
		typ = "output_text"
	}
	return map[string]any{"id": id, "type": "message", "role": role, "content": []map[string]any{{"type": typ, "text": text}}, "timestamp": "2026-12-31T10:00:00+08:00", "providerData": pd}
}

func TestWorkBuddy(t *testing.T) {
	home := t.TempDir()
	t.Setenv("WORKBUDDY_CONFIG_DIR", home)
	root := filepath.Join(home, "projects")
	call := func(id, name, args, req string) map[string]any {
		return map[string]any{"type": "function_call", "id": id, "callId": id, "name": name, "arguments": args, "providerData": map[string]any{"conversationRequestId": req}}
	}
	result := func(id, st string, out any, req string) map[string]any {
		return map[string]any{"type": "function_call_result", "id": "res-" + id, "callId": id, "name": "x", "status": st, "output": out, "providerData": map[string]any{"conversationRequestId": req}}
	}
	var lines []string
	add := func(v any) {
		b, _ := json.Marshal(v)
		lines = append(lines, string(b))
	}
	add(map[string]any{"type": "session-meta", "id": "meta1", "sessionId": "s-main", "timestamp": 1784170000000})
	add(map[string]any{"type": "ai-title", "aiTitle": "标题", "providerData": map[string]any{"conversationRequestId": "g2"}})
	add(wbMsg("u1", "user", "上一轮问题", "g1", map[string]any{"startsNewUserRequest": true}))
	add(call("c1", "Bash", `{"command":"old"}`, "g1"))
	add(wbMsg("a1", "assistant", "上一轮回答", "g1", nil))
	add(map[string]any{"type": "reasoning", "providerData": map[string]any{"conversationRequestId": "g2"}, "rawContent": []map[string]any{{"type": "reasoning_text", "text": "PRIVATE_REASONING"}}})
	add(map[string]any{"type": "file-history-snapshot", "snapshot": map[string]any{"k": "v"}, "providerData": map[string]any{"conversationRequestId": "g2"}})
	add(wbMsg("u2", "user", "<additional_data>ctx</additional_data><system_reminder>sys</system_reminder><user_query>当前问题 🐈</user_query>", "g2", map[string]any{"startsNewUserRequest": true}))
	add(wbMsg("u-meta", "user", "<ragflow-memory>recall</ragflow-memory>", "g2", map[string]any{"isMeta": true}))
	add(wbMsg("u-cont", "user", "compact continuation", "g2", map[string]any{"isMeta": true, "startsNewUserRequest": false}))
	add(call("c1", "Read", `{"file_path":"config.yaml"}`, "g2"))
	add(map[string]any{"type": "message", "role": "assistant", "timestamp": "2026-12-31T10:00:05+08:00", "content": []map[string]any{{"type": "thinking", "text": "THINKING_HIDDEN"}, {"type": "output_text", "text": "先看一下配置"}}, "providerData": map[string]any{"conversationRequestId": "g2"}})
	add(call("c2", "Bash", `{"command":"cat x"}`, "g2"))
	add(call("c3", "Bash", `{"command":"cat x"}`, "g2"))
	preview, _ := json.Marshal(result("c1", "in_progress", map[string]any{"type": "text", "text": "PREVIEW"}, "g2"))
	previewStr := strings.Replace(string(preview), `"providerData":{"conversationRequestId":"g2"}`, `"providerData":{"conversationRequestId":"g2","isStreaming":true}`, 1)
	lines = append(lines, previewStr)
	add(result("c3", "completed", map[string]any{"type": "text", "text": "PASS c3"}, "g2"))
	add(map[string]any{"type": "function_call_result", "callId": "c2", "status": "failed", "output": map[string]any{"stdout": "", "stderr": "boom detail", "exit_code": 2}, "providerData": map[string]any{"conversationRequestId": "g2"}})
	add(result("c1", "completed", map[string]any{"type": "text", "text": "file body"}, "g2"))
	add(result("c3", "completed", "LATE_DUPLICATE", "g2"))
	add(call("c-read2", "Read", `{"file_path":"config.yaml"}`, "g2"))
	add(call("c-agent", "Agent", `{"description":"查日志","prompt":"排查超时原因"}`, "g2"))
	add(result("c-agent", "completed", map[string]any{"type": "text", "text": "子任务结论"}, "g2"))
	add(call("c-ask", "AskUserQuestion", `{"questions":[{"question":"部署吗？"}]}`, "g2"))
	add(result("c-ask", "completed", map[string]any{"type": "text", "text": "暂不部署"}, "g2"))
	add(call("c-ask2", "AskUserQuestion", `{"questions":[{"question":"重启吗？"}]}`, "g2"))
	add(call("c-cancel", "Shell", `{"command":"sleep 10"}`, "g2"))
	add(result("c-cancel", "cancelled", "user cancelled", "g2"))
	add(call("c-mcp", "mcp__db__query", `{"sql":"select 1"}`, "g2"))
	add(result("c-mcp", "completed", map[string]any{"structuredContent": map[string]any{"count": 7}}, "g2"))
	add(call("c-edit", "Edit", `{"file_path":"a.go"}`, "g2"))
	add(result("c-edit", "completed", "ok", "g2"))
	add(call("c-recall", "mcp__ragflow__memory_search_facts", `{"q":"secret"}`, "g2"))
	add(result("c-recall", "completed", "facts", "g2"))
	add(map[string]any{"type": "function_call", "callId": "c-other-sess", "name": "Bash", "arguments": "other-session", "sessionId": "s-other", "providerData": map[string]any{"conversationRequestId": "g2"}})
	add(wbMsg("hook-asst", "assistant", "HOOK_MESSAGE_HIDDEN", "g2", map[string]any{"isMeta": true, "hookEvent": "Stop", "skipRun": true}))
	add(wbMsg("p2", "assistant", "中间补充说明", "g2", nil))
	add(wbMsg("a-final", "assistant", "当前最终回答", "g2", nil))
	add(wbMsg("u-next", "user", "下一轮新问题", "g3", map[string]any{"startsNewUserRequest": true}))
	add(call("c-next", "Bash", "next-turn-command", "g3"))
	add(wbMsg("a-next", "assistant", "下一轮回答", "g3", nil))
	add(map[string]any{"type": "trace", "traceId": "trace-1", "messageId": "msg-1", "providerData": map[string]any{"traceId": "trace-1"}})
	path := wbWrite(t, root, "projA/s-main.jsonl", "not-json\n{broken\n"+strings.Join(lines, "\n")+"\n")

	// Repeating the identical Stop notification yields an identical turn and key.
	for i := 0; i < 2; i++ {
		got, err := ConvertEvent("workbuddy", wbStop(t, "s-main", "g2", path, nil), CaptureConfig{})
		if err != nil {
			t.Fatal(err)
		}
		m := got.Message
		if got.SessionID != "s-main" || got.IdempotencyKey == "" || m.UserInput != "当前问题 🐈" || m.AgentResponse != "当前最终回答" || m.ConversationAt != "2026-12-31T10:00:00+08:00" {
			t.Fatalf("turn identity: %+v", got)
		}
		want := []Execution{
			{"read", "success", `Read` + "\nInput: " + `{"file_path":"config.yaml"}` + "\nOutput: file body"},
			{"progress", "success", "Output: 先看一下配置"},
			{"tool", "failed", "Bash\nInput: {\"command\":\"cat x\"}\nError: boom detail"},
			{"tool", "success", "Bash\nInput: {\"command\":\"cat x\"}\nOutput: PASS c3"},
			{"read", "unknown", "Read\nInput: {\"file_path\":\"config.yaml\"}"},
			{"subagent", "success", "Agent\nInput: 排查超时原因\nOutput: 子任务结论"},
			{"user_decision", "success", `AskUserQuestion` + "\nInput: " + `{"questions":[{"question":"部署吗？"}]}` + "\nOutput: 暂不部署"},
			{"user_decision", "unknown", `AskUserQuestion` + "\nInput: " + `{"questions":[{"question":"重启吗？"}]}`},
			{"tool", "interrupted", "Shell\nInput: {\"command\":\"sleep 10\"}\nOutput: user cancelled"},
			{"mcp", "success", "mcp__db__query\nInput: {\"sql\":\"select 1\"}\nOutput: {\"count\":7}"},
			{"edit", "success", "Edit\nInput: {\"file_path\":\"a.go\"}\nOutput: ok"},
			{"progress", "success", "Output: 中间补充说明"},
		}
		if len(m.Execution) != len(want) {
			t.Fatalf("execution len = %d, want %d: %+v", len(m.Execution), len(want), m.Execution)
		}
		for i := range want {
			if m.Execution[i] != want[i] {
				t.Fatalf("event %d got %+v want %+v", i, m.Execution[i], want[i])
			}
		}
		if strings.Contains(m.AgentResponse+m.UserInput, "PRIVATE_REASONING") || strings.Contains(m.AgentResponse+m.UserInput, "THINKING_HIDDEN") {
			t.Fatal("hidden content leaked")
		}
	}

	// last_assistant_message from Stop is only a fallback; redaction applies to JSONL content.
	lines2 := append(append([]string{}, lines...),
		mustJSON(t, call("c-secret", "Bash", `{"command":"echo"}`, "g2")),
		mustJSON(t, result("c-secret", "completed", "token=blueSecret", "g2")),
		mustJSON(t, wbMsg("a2", "assistant", "新的回答", "g2", nil)),
	)
	path2 := wbWrite(t, root, "projSecret/s-main.jsonl", strings.Join(lines2, "\n"))
	got, err := ConvertEvent("workbuddy", wbStop(t, "s-main", "g2", path2, map[string]any{"last_assistant_message": "host-only-answer"}), CaptureConfig{})
	if err != nil || got.Message.AgentResponse != "新的回答" || strings.Contains(got.Message.Execution[len(got.Message.Execution)-1].Text, "blueSecret") {
		t.Fatalf("fallback/redaction failed: %v %+v", err, got)
	}
	// When JSONL has no assistant text, Stop's last_assistant_message fills the response.
	onlyCall := []string{
		mustJSON(t, wbMsg("u-only", "user", "只问一句", "g-only", map[string]any{"startsNewUserRequest": true})),
		mustJSON(t, call("c-only", "Grep", "pattern", "g-only")),
	}
	path3 := wbWrite(t, root, "projOnly/s-main.jsonl", strings.Join(onlyCall, "\n"))
	if _, err := ConvertEvent("workbuddy", wbStop(t, "s-main", "g-only", path3, nil), CaptureConfig{}); err == nil {
		t.Fatal("accepted incomplete turn without an answer")
	}
	got, err = ConvertEvent("workbuddy", wbStop(t, "s-main", "g-only", path3, map[string]any{"last_assistant_message": "工具后补充的回答"}), CaptureConfig{})
	if err != nil || got.Message.AgentResponse != "工具后补充的回答" || len(got.Message.Execution) != 1 {
		t.Fatalf("stop response fallback: %v %+v", err, got.Message)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestWorkBuddyInterruptedAndEnvelope(t *testing.T) {
	home := t.TempDir()
	t.Setenv("WORKBUDDY_CONFIG_DIR", home)
	// Envelope-shaped lines are unwrapped to their payload items.
	var items []any
	items = append(items,
		wbMsg("u", "user", "会被打断的问题", "ga", map[string]any{"startsNewUserRequest": true}),
		map[string]any{"type": "function_call", "callId": "pa", "name": "Read", "arguments": "a", "providerData": map[string]any{"conversationRequestId": "ga"}},
		map[string]any{"type": "function_call", "callId": "pb", "name": "Read", "arguments": "b", "providerData": map[string]any{"conversationRequestId": "ga"}},
		map[string]any{"type": "function_call_result", "callId": "pb", "status": "completed", "output": "done", "providerData": map[string]any{"conversationRequestId": "ga"}},
		wbMsg("abort-marker", "user", "<turn_aborted> Interrupted by user", "ga", map[string]any{"skipRun": true, "turnAborted": true}),
	)
	var lines []string
	for _, it := range items {
		b, _ := json.Marshal(map[string]any{"type": field(it.(map[string]any), "type"), "payload": it})
		lines = append(lines, string(b))
	}
	path := wbWrite(t, home, "projects/p1/s-abort.jsonl", strings.Join(lines, "\n"))
	got, err := ConvertEvent("workbuddy", wbStop(t, "s-abort", "ga", path, nil), CaptureConfig{})
	if err != nil || got.Message.AgentResponse != "" || len(got.Message.Execution) != 2 ||
		got.Message.Execution[0].Status != "interrupted" || got.Message.Execution[1].Status != "success" {
		t.Fatalf("interrupted turn: %v %+v", err, got.Message)
	}
	// Fallback lookup by session_id alone finds a unique file.
	got, err = ConvertEvent("workbuddy", wbStop(t, "s-abort", "ga", "", nil), CaptureConfig{})
	if err != nil || got.Message.UserInput != "会被打断的问题" {
		t.Fatalf("session lookup failed: %v", err)
	}
	// A second project directory with the same session file makes lookup ambiguous.
	wbWrite(t, home, "projects/p2/s-abort.jsonl", "x\n")
	if _, err := ConvertEvent("workbuddy", wbStop(t, "s-abort", "ga", "", nil), CaptureConfig{}); err == nil {
		t.Fatal("ambiguous session lookup accepted")
	}
	if _, err := ConvertEvent("workbuddy", wbStop(t, "s-missing", "ga", "", nil), CaptureConfig{}); err == nil {
		t.Fatal("missing session file accepted")
	}
	// Default home is ~/.workbuddy when WORKBUDDY_CONFIG_DIR is unset.
	homeDir := t.TempDir()
	t.Setenv("WORKBUDDY_CONFIG_DIR", "")
	t.Setenv("HOME", homeDir)
	defaultPath := wbWrite(t, filepath.Join(homeDir, ".workbuddy"), "projects/px/s-abort.jsonl", strings.Join(lines, "\n"))
	got, err = ConvertEvent("workbuddy", wbStop(t, "s-abort", "ga", defaultPath, nil), CaptureConfig{})
	if err != nil || got.SessionID != "s-abort" {
		t.Fatalf("default workbuddy home failed: %v", err)
	}
}

func TestWorkBuddyRejections(t *testing.T) {
	home := t.TempDir()
	t.Setenv("WORKBUDDY_CONFIG_DIR", home)
	root := filepath.Join(home, "projects")
	items := []string{
		mustJSON(t, wbMsg("u1", "user", "Q1", "g1", map[string]any{"startsNewUserRequest": true})),
		mustJSON(t, map[string]any{"type": "function_call", "callId": "k1", "name": "Bash", "arguments": "one", "traceId": "trace-1", "providerData": map[string]any{"conversationRequestId": "g1", "messageId": "msg-1"}}),
		mustJSON(t, map[string]any{"type": "function_call_result", "callId": "k1", "status": "completed", "output": "R1", "providerData": map[string]any{"conversationRequestId": "g1"}}),
		mustJSON(t, wbMsg("a1", "assistant", "A1", "g1", nil)),
		mustJSON(t, wbMsg("u2", "user", "Q2", "g2", map[string]any{"startsNewUserRequest": true})),
		mustJSON(t, wbMsg("a2", "assistant", "A2", "g2", nil)),
		mustJSON(t, wbMsg("only-asst", "assistant", "no prompt turn", "g-noprompt", nil)),
	}
	data := strings.Join(items, "\n") + "\n"
	path := wbWrite(t, root, "projA/s1.jsonl", data)
	wbWrite(t, root, "projA/s-meta-bad.jsonl", `{"type":"session-meta","sessionId":"other-session"}`+"\n"+data)
	wbWrite(t, root, "subagents/agent-sub.jsonl", data)
	wbWrite(t, root, "projA/subagents/agent-sub2.jsonl", data)
	wbWrite(t, root, "projA/agent-top.jsonl", data)
	wbWrite(t, root, "projA/s1.meta.json", data)
	wbWrite(t, root, "s1.jsonl", data)
	outside := wbWrite(t, home, "outside.jsonl", data)
	link := filepath.Join(root, "projA", "link.jsonl")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	outDir := filepath.Join(home, "outside-dir")
	if err := os.Mkdir(outDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "s1.jsonl"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outDir, filepath.Join(root, "linkdir")); err != nil {
		t.Fatal(err)
	}
	s9path := wbWrite(t, root, "projB/s9.jsonl", strings.ReplaceAll(data, "s1", "s9"))
	for name, raw := range map[string][]byte{
		"array":            []byte(`[{"session_id":"s1","generation_id":"g2","hook_event_name":"Stop"}]`),
		"prompt-hook":      wbStop(t, "s1", "g2", path, map[string]any{"hook_event_name": "UserPromptSubmit", "prompt": "Q2"}),
		"subagent-stop":    wbStop(t, "s1", "g2", path, map[string]any{"hook_event_name": "SubagentStop"}),
		"no-hook-name":     []byte(`{"session_id":"s1","generation_id":"g2","transcript_path":"` + path + `"}`),
		"missing-gen":      wbStop(t, "s1", "", path, nil),
		"trace-as-gen":     wbStop(t, "s1", "trace-1", path, nil),
		"msg-as-gen":       wbStop(t, "s1", "msg-1", path, nil),
		"wrong-turn":       wbStop(t, "s1", "g-absent", path, nil),
		"no-prompt":        wbStop(t, "s1", "g-noprompt", path, nil),
		"empty-session":    wbStop(t, "", "g2", path, nil),
		"dotdot-sess":      wbStop(t, "../s1", "g2", path, nil),
		"outside-path":     wbStop(t, "s1", "g2", outside, nil),
		"root-escape":      wbStop(t, "s1", "g2", filepath.Join(home, "projects", "..", "outside.jsonl"), nil),
		"depth-1":          wbStop(t, "s1", "g2", filepath.Join(root, "s1.jsonl"), nil),
		"subagents-dir":    wbStop(t, "s1", "g2", filepath.Join(root, "projA", "subagents", "agent-sub2.jsonl"), nil),
		"agent-prefix":     wbStop(t, "s1", "g2", filepath.Join(root, "projA", "agent-top.jsonl"), nil),
		"meta-json":        wbStop(t, "s1", "g2", filepath.Join(root, "projA", "s1.meta.json"), nil),
		"symlink-file":     wbStop(t, "s1", "g2", link, nil),
		"symlink-dir":      wbStop(t, "s1", "g2", filepath.Join(root, "linkdir", "s1.jsonl"), nil),
		"etc-passwd":       wbStop(t, "s1", "g2", "/etc/passwd", nil),
		"meta-mismatch":    wbStop(t, "s-meta-bad", "g2", filepath.Join(root, "projA", "s-meta-bad.jsonl"), nil),
		"session-mismatch": wbStop(t, "other-session", "g2", path, nil),
	} {
		if _, err := ConvertEvent("workbuddy", raw, CaptureConfig{}); err == nil {
			t.Errorf("%s: accepted invalid input", name)
		}
	}

	// Wrong session file without the requested generation_id must fail, not borrow adjacent turns.
	if _, err := ConvertEvent("workbuddy", wbStop(t, "s1", "g-only-s9", s9path, nil), CaptureConfig{}); err == nil {
		t.Fatal("accepted wrong session turn")
	}
	// Resumed/forked store files: filename is storeId while head items carry runtime sessionId.
	forkItems := strings.Join([]string{
		`{"type":"session-meta","sessionId":"store-9","timestamp":1784170000000}`,
		mustJSON(t, map[string]any{"type": "message", "role": "user", "sessionId": "s-runtime", "content": "forked question", "timestamp": "2026-12-31T10:00:00+08:00", "providerData": map[string]any{"conversationRequestId": "gf", "startsNewUserRequest": true}}),
		mustJSON(t, wbMsg("af", "assistant", "forked answer", "gf", nil)),
	}, "\n")
	forkPath := wbWrite(t, root, "projC/store-9.jsonl", forkItems)
	forkTurn, err := ConvertEvent("workbuddy", wbStop(t, "s-runtime", "gf", forkPath, nil), CaptureConfig{})
	if err != nil || forkTurn.Message.UserInput != "forked question" || forkTurn.Message.AgentResponse != "forked answer" {
		t.Fatalf("storeId vs sessionId binding: %v %+v", err, forkTurn.Message)
	}
	// Cross-session contamination is never carried over from g1 into g2.
	got, err := ConvertEvent("workbuddy", wbStop(t, "s1", "g2", path, nil), CaptureConfig{})
	if err != nil || got.Message.UserInput != "Q2" || got.Message.AgentResponse != "A2" || len(got.Message.Execution) != 0 {
		t.Fatalf("turn isolation failed: %v %+v", err, got.Message)
	}
}

func TestExecution(t *testing.T) {
	for name, want := range map[string]string{"Read": "read", "ReadFile": "read", "Edit": "edit", "ApplyPatch": "edit", "Shell": "tool", "Grep": "tool", "Search": "tool", "Glob": "tool", "WebSearch": "tool", "other": "tool", "mcp__db__Read": "mcp", "ask_user_question": "user_decision", "Task": "subagent"} {
		if classify(name) != want {
			t.Error(name)
		}
	}
	for _, tc := range []struct {
		raw  any
		want string
	}{
		{nil, "unknown"}, {map[string]any{"status": "interrupted"}, "interrupted"}, {map[string]any{"status": "failed", "output": "ok"}, "failed"}, {map[string]any{"result": map[string]any{"error": map[string]any{"message": "denied"}}}, "failed"}, {map[string]any{"exitCode": 1}, "failed"}, {map[string]any{"content": "ok"}, "success"},
	} {
		var e event
		e.result(tc.raw)
		if status(e.Status) != tc.want {
			t.Fatalf("%+v", e)
		}
	}
	c := capture{Prompt: "question", Response: "answer"}
	for i := 0; i < 205; i++ {
		c.Events = append(c.Events, &event{Name: "Read", Input: "  中🐈文\n ", Output: "0123456789", Error: "错误!", Status: "failed"})
	}
	c.Events = append(c.Events, &event{Kind: "progress", Output: "answer"}, &event{Kind: "progress", Output: "working"}, &event{})
	n, z, two := 5, 0, 2
	m := c.render("dsh", CaptureConfig{&n, &z, &two}).Message
	if len(m.Execution) != 205 || m.UserInput != "question" || m.AgentResponse != "answer" || m.Execution[0].Text != "Read\nInput:   中"+truncationMarker+"\n \nError: 错"+truncationMarker+"!" {
		t.Fatalf("%d %+v", len(m.Execution), m.Execution[0])
	}
	if truncateHeadTail("🐈\n", 2) != "🐈\n" {
		t.Fatal("equal length changed")
	}
}

func TestSanitize(t *testing.T) {
	for _, s := range []string{"Cookie: theme=light; sessionid=blueSecret", "password=blueSecret", "--api-key 'blueSecret'", "token=blueSecret", `{"api_key":"blueSecret"}`, "Bearer blueSecret", "sk-blueSecret1234567890", "mysql://user:blueSecret@host/db", "user:blueSecret@tcp(localhost)/db", "-----BEGIN PRIVATE KEY-----\nblueSecret\n-----END PRIVATE KEY-----", "https://host/file?X-Amz-Signature=blueSecret", "blueSecret\x00", strings.Repeat("bG9uZy8+", 50) + "blueSecret"} {
		got := sanitizeText("start\n" + s + "\nend")
		if strings.Contains(got, "blueSecret") || !strings.HasPrefix(got, "start\n") || !strings.HasSuffix(got, "\nend") {
			t.Errorf("leak or context loss: %q", got)
		}
	}
	if s := "https://host/doc?page=3#part"; sanitizeText(s) != s {
		t.Error("ordinary URL changed")
	}
}

func TestCaptureBudgetsAndStatus(t *testing.T) {
	value := strings.Repeat("界", 1100)
	c := capture{SessionID: "s", Prompt: value, Response: value, Events: []*event{
		{Kind: "subagent", Input: value, Output: value, Error: value, Status: "failed"},
		{Kind: "user_decision", Input: "Deploy?", Output: "No", Status: "success"},
		{Name: "Read", Status: "interrupted"},
		{Name: "Read", Status: "unknown"},
	}}
	m := c.render("dsh", CaptureConfig{}).Message
	if m.UserInput != value || m.AgentResponse != value || len(m.Execution) != 4 {
		t.Fatal("question or answer was clipped")
	}
	half := func(n int) string { return strings.Repeat("界", n) + truncationMarker + strings.Repeat("界", n) }
	if m.Execution[0].Text != "Input: "+half(256)+"\nOutput: "+half(512)+"\nError: "+half(256) {
		t.Fatal("incorrect independent defaults")
	}
	for i, want := range []string{"failed", "success", "interrupted", "unknown"} {
		if m.Execution[i].Status != want {
			t.Error(i)
		}
	}
	if m.Execution[1].Text != "Input: Deploy?\nOutput: No" {
		t.Fatal("missing decision")
	}
	e := event{Name: "Shell", Input: "--token abcdefghijklmnopqrstuvwxyz"}
	limit := 20
	if got := e.render(CaptureConfig{InputChars: &limit}); strings.Contains(got.Text, "xyz") || !strings.Contains(got.Text, "[REDACTED]") {
		t.Fatal("secret survived clipping")
	}
}
