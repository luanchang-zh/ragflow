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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"ragflow/internal/cli/hook"
)

func TestMemoryCaptureConfig(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want string
	}{
		{"", "Input: abcdef\nOutput: 123456"},
		{"memory:\n  capture:\n    input_chars: 3\n", "Input: ab...[truncated]...f\nOutput: 123456"},
		{"memory:\n  capture:\n    output_chars: 0\n", "Input: abcdef"},
	} {
		path := filepath.Join(t.TempDir(), "rf.yml")
		if err := os.WriteFile(path, []byte("api_key: example\n"+tc.yaml), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := ReadAPIServerConfig(&APIServerConfig{}, path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := hook.ConvertEvent("dsh", []byte(`{"session_id":"s","prompt":"Q","events":[{"name":"Edit","input":"abcdef","output":"123456","status":"success"}]}`), cfg.Capture)
		if err != nil || *cfg.APIServerMap[DefaultAPIServer].APIKey != "example" || got.Message.Execution[0].Text != "Edit\n"+tc.want {
			t.Fatalf("%+v %v", got, err)
		}
	}
}

func TestReportMemoryTurn(t *testing.T) {
	type request struct{ key, body, auth string }
	var requests []request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/api/v1/messages" {
			t.Errorf("wrong endpoint %s %s", r.Method, r.URL.Path)
		}
		b, _ := io.ReadAll(r.Body)
		requests = append(requests, request{r.Header.Get("Idempotency-Key"), string(b), r.Header.Get("Authorization")})
		if len(requests) == 13 {
			w.WriteHeader(409)
			w.Write([]byte("private diagnostic"))
			return
		}
		w.Write([]byte(`{"code":0}`))
	}))
	defer server.Close()
	u, _ := url.Parse(server.URL)
	client := NewHTTPClient()
	client.Host = u.Hostname()
	client.Port, _ = strconv.Atoi(u.Port())
	apiKey := "example"
	client.APIKey = &apiKey
	cli := CLI{Config: &CommandLineConfig{APIClientConfig: &APIModeConfig{CurrentAPIServer: "remote"}}, APIServerClientMap: map[string]*HTTPClient{"remote": client}}
	const at = "2026-12-31T10:00:00+08:00"
	wbHome := t.TempDir()
	t.Setenv("WORKBUDDY_CONFIG_DIR", wbHome)
	wbPaths := map[string]string{}
	writeWB := func(session string, gens ...string) {
		p := filepath.Join(wbHome, "projects", "p", session+".jsonl")
		var lines []string
		for _, g := range gens {
			lines = append(lines,
				fmt.Sprintf(`{"type":"message","role":"user","content":[{"type":"input_text","text":"Q"}],"timestamp":%q,"providerData":{"conversationRequestId":%q,"startsNewUserRequest":true}}`, at, g),
				fmt.Sprintf(`{"type":"function_call","callId":%q,"name":"Read","arguments":"a.go","providerData":{"conversationRequestId":%q}}`, "call-"+g, g),
				fmt.Sprintf(`{"type":"function_call_result","callId":%q,"status":"failed","output":{"stderr":"token=secretHello","exit_code":1},"providerData":{"conversationRequestId":%q}}`, "call-"+g, g),
				fmt.Sprintf(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"A"}],"providerData":{"conversationRequestId":%q}}`, g),
			)
		}
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		wbPaths[session] = p
	}
	writeWB("s", "t", "next")
	writeWB("other", "t")

	send := func(host, s, id, at, q string) error {
		var raw []byte
		if host == "workbuddy" {
			raw, _ = json.Marshal(map[string]any{"session_id": s, "generation_id": id, "transcript_path": wbPaths[s], "last_assistant_message": "A", "hook_event_name": "Stop"})
		} else {
			raw, _ = json.Marshal(map[string]any{"session_id": s, "turn_id": id, "timestamp": at, "prompt": q, "last_assistant_message": "A", "hook_event_name": "Stop", "events": []map[string]string{{"name": "Read", "status": "failed", "error": "token=secretHello"}}})
		}
		return cli.ReportMemoryTurn(context.Background(), host, "memory", "user", raw)
	}
	for _, args := range [][5]string{
		{"dsh", "s", "t", at, "Q"}, {"dsh", "s", "t", at, "Q"}, {"dsh", "s", "next", at, "Q"}, {"dsh", "other", "t", at, "Q"},
		{"workbuddy", "s", "t", at, "Q"}, {"workbuddy", "s", "t", at, "Q"}, {"workbuddy", "s", "next", at, "Q"}, {"workbuddy", "other", "t", at, "Q"},
		{"dsh", "s", "", at, "Q"}, {"dsh", "s", "", at, "Q"}, {"dsh", "s", "", at, "different"}, {"dsh", "s", "", "", "Q"},
	} {
		if err := send(args[0], args[1], args[2], args[3], args[4]); err != nil {
			t.Fatal(err)
		}
	}
	if len(requests) != 12 || requests[0] != requests[1] || requests[4] != requests[5] || requests[8] != requests[9] ||
		requests[4].key == requests[6].key || requests[4].key == requests[7].key || requests[8].key == requests[10].key || requests[11].key != "" {
		t.Fatal("incorrect replay or fallback")
	}
	seen := map[string]bool{}
	for _, i := range []int{0, 2, 3, 4, 6, 7, 8} {
		k := requests[i].key
		if k == "" || seen[k] {
			t.Fatal("missing or reused key")
		}
		seen[k] = true
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(requests[0].body), &body); err != nil {
		t.Fatal(err)
	}
	msg := body["messages"].([]any)[0].(map[string]any)
	ex := msg["execution"].([]any)[0].(map[string]any)
	if body["aggregated"] != nil || body["user_id"] != "user" || body["memory_id"] != "memory" || body["agent_id"] != "dsh" || body["session_id"] != "s" || len(msg) != 4 || msg["conversation_at"] != at || len(ex) != 3 || ex["kind"] != "read" || ex["status"] != "failed" || strings.Contains(requests[0].body, "secretHello") || requests[0].auth != "Bearer example" {
		t.Fatalf("%+v", body)
	}
	var wbBody map[string]any
	if err := json.Unmarshal([]byte(requests[4].body), &wbBody); err != nil {
		t.Fatal(err)
	}
	wbMsg := wbBody["messages"].([]any)[0].(map[string]any)
	if wbBody["agent_id"] != "workbuddy" || wbBody["session_id"] != "s" || wbBody["aggregated"] != nil || wbMsg["user_input"] != "Q" || wbMsg["agent_response"] != "A" || wbMsg["conversation_at"] != at || strings.Contains(requests[4].body, "secretHello") {
		t.Fatalf("workbuddy body: %+v", wbBody)
	}
	badRaw, _ := json.Marshal(map[string]any{"session_id": "s", "generation_id": "t", "hook_event_name": "Stop", "transcript_path": "/etc/passwd"})
	if err := cli.ReportMemoryTurn(context.Background(), "workbuddy", "memory", "user", badRaw); err == nil || len(requests) != 12 {
		t.Fatal("untrusted workbuddy input reached HTTP")
	}
	client.APIKey = nil
	err := send("dsh", "s", "t", at, "Q")
	if err == nil || len(requests) != 12 {
		t.Fatal("unauthenticated request was sent")
	}
	login := "login"
	client.LoginToken = &login
	err = send("dsh", "s", "t", at, "Q")
	if err == nil || !strings.Contains(err.Error(), "409") || strings.Contains(err.Error(), "private") || len(requests) != 13 || requests[12].auth != "Bearer login" || requests[12].key != requests[0].key {
		t.Fatalf("conflict %v", err)
	}
}
