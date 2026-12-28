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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestParseArgsCommandModePreservesArgsAndGlobalOptions(t *testing.T) {
	parsed, err := ParseArgs([]string{"-o", "json", "search", "偏好 咖啡", "memories/B"})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.CLIMode != CommandMode || parsed.OutputFormat != OutputFormatJSON {
		t.Fatalf("parsed config = %+v", parsed)
	}
	if got := strings.Join(parsed.CommandArgs, "|"); got != "search|偏好 咖啡|memories/B" {
		t.Fatalf("command args = %q", got)
	}

	parsed, err = ParseArgs([]string{"search", "偏好 咖啡", "memories/B", "-o", "json"})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.OutputFormat != OutputFormatJSON || strings.Join(parsed.CommandArgs, "|") != "search|偏好 咖啡|memories/B" {
		t.Fatalf("trailing -o command args = %q format=%v", strings.Join(parsed.CommandArgs, "|"), parsed.OutputFormat)
	}

	rf := filepath.Join(t.TempDir(), "rf.yml")
	if err := os.WriteFile(rf, []byte("host: 10.0.0.7:9380\napi_key: test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	parsed, err = ParseArgs([]string{"-f", rf, "ls", "memories"})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.CLIMode != CommandMode || strings.Join(parsed.CommandArgs, "|") != "ls|memories" {
		t.Fatalf("-f parsed = %+v", parsed)
	}
	if parsed.APIClientConfig == nil {
		t.Fatal("-f did not load API server config")
	}
	server := parsed.APIClientConfig.APIServerMap[parsed.APIClientConfig.CurrentAPIServer]
	if server == nil || server.IP != "10.0.0.7" || server.Port != 9380 || server.APIKey == nil || *server.APIKey != "test-token" {
		t.Fatalf("-f API server = %+v", server)
	}
	if _, err := ParseArgs([]string{"-o"}); err == nil {
		t.Fatal("missing -o value accepted")
	}
}

func TestParseMemoryFilesystemArgs(t *testing.T) {
	opts, err := parseListCommandArgs([]string{"memories/B", "-n", "2"})
	if err != nil || opts.Path != "memories/B" || opts.Limit != 2 {
		t.Fatalf("list args = %+v err=%v", opts, err)
	}
	if _, err := parseListCommandArgs([]string{"memories/B", "memories/C"}); err == nil {
		t.Fatal("multiple list paths accepted")
	}
	if _, err := parseListCommandArgs([]string{"memories/B", "--limit", "0"}); err == nil {
		t.Fatal("zero list limit accepted")
	}

	search, err := parseSearchCommandArgs([]string{"偏好 咖啡", "memories/B"})
	if err != nil || search.Query != "偏好 咖啡" || len(search.Dirs) != 1 || search.Dirs[0] != "memories/B" || search.TopK != 10 {
		t.Fatalf("search args = %+v err=%v", search, err)
	}
	search, err = parseSearchCommandArgs([]string{"偏好", "memories/B/facts", "-n", "5"})
	if err != nil || search.TopK != 5 {
		t.Fatalf("search -n = %+v err=%v", search, err)
	}
	search, err = parseSearchCommandArgs([]string{"偏好", "memories/B/sessions/messages", "--number", "7"})
	if err != nil || search.TopK != 7 {
		t.Fatalf("search --number = %+v err=%v", search, err)
	}
	search, err = parseSearchCommandArgs([]string{"偏好"})
	if err != nil || len(search.Dirs) != 1 || search.Dirs[0] != "datasets" {
		t.Fatalf("default search = %+v err=%v", search, err)
	}
	for _, args := range [][]string{
		{"偏好", "memories/B", "extra"},
		{"偏好", "memories/B", "--filter-host", "dsh"},
		{"偏好", "memories/B", "--agent-id", "a"},
		{"偏好", "memories/B", "--session-id", "s"},
		{"偏好", "memories/B", "--user-id", "u"},
		{"偏好", "memories/B", "--preview-chars", "10"},
		{"偏好", "memories/B", "-n", "0"},
	} {
		if _, err := parseSearchCommandArgs(args); err == nil {
			t.Fatalf("invalid search args accepted: %v", args)
		}
	}
}

func TestMemoryFilesystemCommandOutputsAndSafety(t *testing.T) {
	const bigID = "9007199254740993"
	var mu sync.Mutex
	var retrieveBody map[string]any
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/memories":
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"memory_list":[{"id":"B","name":"偏好记忆"}],"total_count":1}}`)
		case strings.HasSuffix(r.URL.Path, "/config"):
			_, _ = io.WriteString(w, `{"code":0,"message":"success","data":{"id":"B","name":"偏好记忆","operator_permission":15}}`)
		case strings.HasSuffix(r.URL.Path, "/retrieve"):
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			mu.Lock()
			retrieveBody = body
			mu.Unlock()
			types, _ := body["types"].([]any)
			if len(types) == 1 && types[0] == "raw" {
				_, _ = io.WriteString(w, `{"code":0,"message":"success","data":[{"message_id":7,"message_type":"raw","content":"原始会话正文","similarity":0.7}]}`)
				return
			}
			_, _ = fmt.Fprintf(w, `{"code":0,"message":"success","data":[{"message_id":%s,"message_type":"memory_facts","content":"偏好 咖啡 完整正文","similarity":0.95}]}`, bigID)
		case strings.HasSuffix(r.URL.Path, "/content"):
			if r.URL.Path != "/api/v1/messages/B:"+bigID+"/content" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"code":404,"message":"not found"}`)
				return
			}
			_, _ = fmt.Fprintf(w, `{"code":0,"message":"success","data":{"message_id":%s,"memory_id":"B","message_type":"memory_facts","content":"偏好 咖啡 完整正文\n第二行"}}`, bigID)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	httpClient := newTestHTTPClient(t, handler)
	config := &CommandLineConfig{
		CLIMode: CommandMode,
		APIClientConfig: &APIModeConfig{
			CurrentAPIServer: "default",
			APIServerMap:     map[string]*APIServerConfig{"default": {IP: httpClient.Host, Port: httpClient.Port}},
		},
	}
	c, err := NewCLIWithConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.line.Close() })

	run := func(input string) (string, error) {
		result, err := c.ExecuteFilesystemCommand(0, &Command{Params: map[string]interface{}{"command": input}})
		if result == nil {
			return "", err
		}
		return result.(*FileSystemResponse).Output, err
	}

	out, err := run("ls memories")
	if err != nil || !strings.Contains(out, "memories/B") || !strings.Contains(out, "偏好记忆") {
		t.Fatalf("ls memories out=%q err=%v", out, err)
	}
	out, err = run(`search "偏好 咖啡" memories/B`)
	if err != nil {
		t.Fatalf("search err=%v", err)
	}
	var results []struct {
		Content string  `json:"content"`
		Path    string  `json:"path"`
		Score   float64 `json:"score"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &results); err != nil {
		t.Fatalf("search json %q: %v", out, err)
	}
	if len(results) != 1 || results[0].Path != "memories/B/facts/"+bigID || !strings.Contains(results[0].Content, "偏好 咖啡") || results[0].Score != 0.95 {
		t.Fatalf("search results = %+v", results)
	}
	mu.Lock()
	if _, hasTypes := retrieveBody["types"]; hasTypes || retrieveBody["query"] != "偏好 咖啡" {
		t.Fatalf("space search body = %+v", retrieveBody)
	}
	mu.Unlock()
	out, err = run("cat " + results[0].Path)
	if err != nil || !strings.Contains(out, "完整正文\n第二行") {
		t.Fatalf("cat out=%q err=%v", out, err)
	}
	out, err = run(`search "偏好" memories/B/facts -n 1`)
	if err != nil {
		t.Fatalf("facts search err=%v", err)
	}
	mu.Lock()
	if fmt.Sprint(retrieveBody["types"]) != "[memory_facts observation]" {
		t.Fatalf("facts types = %+v", retrieveBody)
	}
	mu.Unlock()
	out, err = run("ls memories/B/facts -n 1")
	if err != nil || !strings.Contains(out, "Total: 1") || !strings.Contains(out, "memories/B/facts/"+bigID) {
		t.Fatalf("ls facts out=%q err=%v", out, err)
	}
	if _, err := run("cat " + results[0].Path + " extra"); err == nil {
		t.Fatal("cat extra arg accepted")
	}
	if _, err := run(`search "偏好" memories/B extra`); err == nil {
		t.Fatal("search extra arg accepted")
	}
	if _, err := run(`search "偏好" memories/B --filter-host dsh`); err == nil {
		t.Fatal("old filter flag accepted")
	}
	if _, err := run(`search "偏好" memories`); err == nil {
		t.Fatal("cross-memory search accepted")
	}
	if _, err := run("cat memories/B/sessions/messages/1"); err == nil {
		t.Fatal("type-mismatched cat succeeded")
	}

	unauthorized := newTestHTTPClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"code":401,"message":"invalid token"}`)
	}))
	config2 := &CommandLineConfig{
		CLIMode: CommandMode,
		APIClientConfig: &APIModeConfig{
			CurrentAPIServer: "default",
			APIServerMap:     map[string]*APIServerConfig{"default": {IP: unauthorized.Host, Port: unauthorized.Port}},
		},
	}
	c2, err := NewCLIWithConfig(config2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c2.line.Close() })
	if _, err := c2.ContextEngine.List(t.Context(), "memories", nil); err == nil || !strings.Contains(err.Error(), "invalid token") {
		t.Fatalf("unauthorized list err = %v", err)
	}
}
