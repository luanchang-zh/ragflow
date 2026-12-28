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

package memory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveTrustedTranscriptPathAndCurrentTurnEvidence(t *testing.T) {
	root := filepath.Join(t.TempDir(), "codex")
	sessionDir := filepath.Join(root, "sessions", "2026", "12", "24")
	if err := os.MkdirAll(sessionDir, 0o700); err != nil {
		t.Fatal(err)
	}
	transcript := filepath.Join(sessionDir, "rollout.jsonl")
	lines := []string{
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"first question"}]}}`,
		`{"type":"response_item","payload":{"type":"function_call","name":"bash","call_id":"call-1","arguments":"{\"command\":\"go test ./...\"}"}}`,
		`{"type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":{"exit_code":1,"stderr":"--- FAIL: TestA"}}}`,
		`{"type":"response_item","payload":{"type":"function_call","name":"bash","call_id":"call-1","arguments":"{\"command\":\"go test ./...\"}"}}`,
		`{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"partial answer"}]}}`,
		`{"type":"event_msg","payload":{"type":"turn_aborted","turn_id":"turn-1","reason":"interrupted"}}`,
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn-2"}}`,
		`{"type":"event_msg","payload":{"type":"user_message","message":"second question"}}`,
		`{"type":"response_item","payload":{"type":"reasoning","summary":[{"type":"summary_text","text":"HIDDEN"}]}}`,
		`{"type":"response_item","payload":{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"second answer"}]}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-2","last_agent_message":"second answer"}}`,
	}
	if err := os.WriteFile(transcript, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolved, err := ResolveTrustedTranscriptPath(root, transcript)
	if err != nil {
		t.Fatalf("trusted path rejected: %v", err)
	}
	evidence, err := ReadCodexTurnEvidence(resolved, "turn-1")
	if err != nil {
		t.Fatal(err)
	}
	if evidence.UserInput != "first question" || evidence.AssistantResponse != "partial answer" || !evidence.Aborted || evidence.Completed {
		t.Fatalf("turn-1 evidence = %+v", evidence)
	}
	if len(evidence.ToolCalls) != 1 || evidence.ToolCalls[0].ToolUseID != "call-1" || evidence.ToolCalls[0].ToolName != "bash" || evidence.ToolCalls[0].ResultMissing || !evidence.ToolCalls[0].IsError {
		t.Fatalf("dedup tool calls = %+v", evidence.ToolCalls)
	}
	second, err := ReadCodexTurnEvidence(resolved, "turn-2")
	if err != nil {
		t.Fatal(err)
	}
	if second.UserInput != "second question" || second.AssistantResponse != "second answer" || !second.Completed || second.Aborted {
		t.Fatalf("turn-2 evidence = %+v", second)
	}
	if strings.Contains(second.AssistantResponse, "HIDDEN") {
		t.Fatal("hidden reasoning entered current turn evidence")
	}
	if _, err := ReadCodexTurnEvidence(resolved, "turn-missing"); err == nil {
		t.Fatal("missing turn id was guessed")
	}
	// Escaping paths, relative paths, and symlinks leaving the trusted home are
	// rejected before any file is opened.
	outside := filepath.Join(t.TempDir(), "outside.jsonl")
	if err := os.WriteFile(outside, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveTrustedTranscriptPath(root, outside); err == nil {
		t.Fatal("outside transcript path accepted")
	}
	if _, err := ResolveTrustedTranscriptPath(root, "sessions/2026/12/24/rollout.jsonl"); err == nil {
		t.Fatal("relative transcript path accepted")
	}
	link := filepath.Join(sessionDir, "link.jsonl")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveTrustedTranscriptPath(root, link); err == nil {
		t.Fatal("symlink escaping trusted home accepted")
	}
}

func TestCodexTurnBeyondScanLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollout.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// A sparse prefix also exercises a partial line larger than the scanner buffer.
	if _, err := file.Seek(65<<20, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(`
{"type":"event_msg","payload":{"type":"task_started","turn_id":"current"}}
{"type":"event_msg","payload":{"type":"task_complete","turn_id":"current","last_agent_message":"latest"}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"other"}}
{"type":"event_msg","payload":{"type":"task_complete","turn_id":"other","last_agent_message":"unrelated"}}
`); err != nil {
		t.Fatal(err)
	}
	got, err := ReadCodexTurnEvidence(path, "current")
	if err != nil || !got.Completed || got.AssistantResponse != "latest" {
		t.Fatalf("evidence = %+v, err = %v", got, err)
	}
}
