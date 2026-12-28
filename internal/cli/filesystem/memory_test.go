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

package filesystem

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

type memoryTestRequest struct {
	method string
	path   string
	body   map[string]interface{}
}

type memoryTestClient struct {
	requests []memoryTestRequest
	handler  func(memoryTestRequest) (*HTTPResponse, error)
}

func (c *memoryTestClient) Request(method, path, _ string, _ map[string]string, body map[string]interface{}) (*HTTPResponse, error) {
	req := memoryTestRequest{method: method, path: path, body: body}
	c.requests = append(c.requests, req)
	if c.handler == nil {
		return nil, errors.New("unexpected memory request")
	}
	return c.handler(req)
}

func (c *memoryTestClient) UploadMultipart(string, string, io.Reader) error {
	return errors.New("unexpected multipart upload")
}

func memoryTestOK(data string) *HTTPResponse {
	return &HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"message":"success","data":` + data + `}`)}
}

func TestMemoryProviderPathRulesAndRootListing(t *testing.T) {
	provider := NewMemoryProvider(nil)
	for _, path := range []string{"memories", "memories/B", "memories/B/facts", "/memories/B/sessions/messages", "memories/"} {
		if !provider.Supports(path) {
			t.Fatalf("Supports(%q) = false", path)
		}
	}
	for _, path := range []string{"memories-backup", "memoriesx", "files/memories", "datasets"} {
		if provider.Supports(path) {
			t.Fatalf("Supports(%q) = true", path)
		}
	}

	client := &memoryTestClient{handler: func(req memoryTestRequest) (*HTTPResponse, error) {
		if req.method != "GET" || !strings.HasPrefix(req.path, "/memories?") {
			return nil, fmt.Errorf("unexpected request %s %s", req.method, req.path)
		}
		return memoryTestOK(`{"memory_list":[{"id":"mem-B","name":"偏好与预算","description":"desc","create_time":1798452470667},{"id":"mem-A","name":""}],"total_count":2}`), nil
	}}
	provider.httpClient = client
	res, err := provider.List(context.Background(), "", &ListOptions{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total != 2 || len(res.Nodes) != 2 {
		t.Fatalf("root result = %+v", res)
	}
	if res.Nodes[0].CreatedAt.UnixMilli() != 1798452470667 || res.Nodes[0].Name != "偏好与预算" || res.Nodes[0].Path != "memories/mem-B" || res.Nodes[0].Type != NodeTypeDirectory {
		t.Fatalf("root node = %+v", res.Nodes[0])
	}
	if res.Nodes[1].Name != "mem-A" || res.Nodes[1].Path != "memories/mem-A" {
		t.Fatalf("root node fallback name = %+v", res.Nodes[1])
	}

	// A malformed or unauthorized memory path must fail instead of falling through.
	denied := &memoryTestClient{handler: func(req memoryTestRequest) (*HTTPResponse, error) {
		if strings.HasSuffix(req.path, "/config") {
			return &HTTPResponse{StatusCode: 403, Body: []byte(`{"code":403,"message":"permission denied"}`)}, nil
		}
		return nil, fmt.Errorf("unexpected request %s", req.path)
	}}
	provider.httpClient = denied
	if _, err := provider.List(context.Background(), "mem-C", nil); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("unauthorized list err = %v", err)
	}
	if _, err := provider.Search(context.Background(), "mem-C", &SearchOptions{Query: "q", TopK: 5}); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("unauthorized search err = %v", err)
	}
	if _, err := provider.Cat(context.Background(), "mem-C/facts/1"); err == nil {
		t.Fatal("unauthorized cat succeeded")
	}
}

func TestMemoryProviderDirectoriesAndRetrieveBodies(t *testing.T) {
	client := &memoryTestClient{}
	provider := NewMemoryProvider(client)
	client.handler = func(req memoryTestRequest) (*HTTPResponse, error) {
		switch {
		case strings.HasSuffix(req.path, "/config"):
			return memoryTestOK(`{"id":"B","name":"Memory B","operator_permission":15}`), nil
		case strings.HasSuffix(req.path, "/retrieve"):
			types, _ := req.body["types"].([]string)
			if len(types) == 1 && types[0] == "raw" {
				return memoryTestOK(`[{"message_id":7,"message_type":"raw","content":"raw session message","valid_at":"2026-12-24 10:00:00"}]`), nil
			}
			return memoryTestOK(`[{"message_id":11,"message_type":"memory_facts","content":"fact content"},{"message_id":12,"message_type":"observation","content":"observation content","similarity":0.88}]`), nil
		default:
			return nil, fmt.Errorf("unexpected request %s %s", req.method, req.path)
		}
	}
	for _, tc := range []struct {
		path     string
		want     []string
		children []string
	}{
		{"B", nil, []string{"facts", "sessions"}},
		{"B/facts", []string{"memory_facts", "observation"}, []string{"memories/B/facts/11", "memories/B/facts/12"}},
		{"B/sessions", nil, []string{"messages"}},
		{"B/sessions/messages", []string{"raw"}, []string{"memories/B/sessions/messages/7"}},
	} {
		client.requests = nil
		res, err := provider.List(context.Background(), tc.path, &ListOptions{Limit: 5})
		if err != nil {
			t.Fatalf("%s: %v", tc.path, err)
		}
		if len(res.Nodes) != len(tc.children) {
			t.Fatalf("%s nodes = %+v", tc.path, res.Nodes)
		}
		for i, child := range tc.children {
			if res.Nodes[i].Path != child && res.Nodes[i].Name != child {
				t.Fatalf("%s node[%d] = %+v want %q", tc.path, i, res.Nodes[i], child)
			}
		}
		if tc.want == nil {
			if len(client.requests) != 1 || !strings.HasSuffix(client.requests[0].path, "/config") {
				t.Fatalf("%s requests = %+v", tc.path, client.requests)
			}
			continue
		}
		retrieve := client.requests[len(client.requests)-1]
		if !strings.HasSuffix(retrieve.path, "/retrieve") {
			t.Fatalf("%s last request = %+v", tc.path, retrieve)
		}
		gotTypes, _ := retrieve.body["types"].([]string)
		if fmt.Sprint(gotTypes) != fmt.Sprint(tc.want) {
			t.Fatalf("%s types = %v want %v", tc.path, gotTypes, tc.want)
		}
		if retrieve.body["query"] != "" || retrieve.body["limit"] != 5 {
			t.Fatalf("%s retrieve body = %+v", tc.path, retrieve.body)
		}
		if strings.Contains(fmt.Sprint(retrieve.body["message_type"]), "raw") {
			t.Fatalf("%s leaked message_type = %+v", tc.path, retrieve.body)
		}
	}

	client.requests = nil
	res, err := provider.Search(context.Background(), "B", &SearchOptions{Query: "偏好", TopK: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(client.requests) != 2 || !strings.HasSuffix(client.requests[0].path, "/config") || !strings.HasSuffix(client.requests[1].path, "/retrieve") {
		t.Fatalf("space search requests = %+v", client.requests)
	}
	if _, exists := client.requests[1].body["types"]; exists {
		t.Fatalf("space search must omit types: %+v", client.requests[1].body)
	}
	if res.Nodes[0].Name != "fact content" || res.Nodes[0].Path != "memories/B/facts/11" || res.Nodes[1].Path != "memories/B/facts/12" {
		t.Fatalf("space search nodes = %+v", res.Nodes)
	}
	if res.Nodes[1].Metadata["similarity"] != 0.88 {
		t.Fatalf("score metadata = %+v", res.Nodes[1].Metadata)
	}

	// Cross-memory search is rejected before any HTTP request.
	client.requests = nil
	if _, err := provider.Search(context.Background(), "", &SearchOptions{Query: "x", TopK: 5}); err == nil {
		t.Fatal("cross-memory search succeeded")
	}
	if len(client.requests) != 0 {
		t.Fatalf("cross-memory search sent requests: %+v", client.requests)
	}
	client.requests = nil
	if _, err := provider.Search(context.Background(), "B/sessions", &SearchOptions{Query: "x", TopK: 5}); err == nil {
		t.Fatal("search on intermediate sessions directory succeeded")
	}
	if len(client.requests) != 0 {
		t.Fatalf("invalid search path sent requests: %+v", client.requests)
	}

	for _, bad := range []string{"B/unknown", "B/facts/1/extra", "B/sessions/other", "B/facts/not-a-number"} {
		if _, err := provider.List(context.Background(), bad, nil); err == nil && bad != "B/facts/not-a-number" {
			t.Fatalf("List(%q) accepted invalid path", bad)
		}
		if _, err := provider.Search(context.Background(), bad, &SearchOptions{Query: "q"}); err == nil && bad != "B/facts/not-a-number" {
			t.Fatalf("Search(%q) accepted invalid path", bad)
		}
		if _, err := provider.Cat(context.Background(), bad); err == nil {
			t.Fatalf("Cat(%q) accepted invalid path", bad)
		}
	}
	if _, err := provider.Cat(context.Background(), "B"); err == nil {
		t.Fatal("Cat on directory succeeded")
	}
}

func TestMemoryProviderSearchBigIDsAndContentSafety(t *testing.T) {
	const bigID = "9007199254740993"
	client := &memoryTestClient{}
	provider := NewMemoryProvider(client)
	client.handler = func(req memoryTestRequest) (*HTTPResponse, error) {
		switch {
		case strings.HasSuffix(req.path, "/config"):
			return memoryTestOK(`{"id":"B","name":"Memory B","operator_permission":15}`), nil
		case strings.HasSuffix(req.path, "/retrieve"):
			return &HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"message":"success","data":[{"message_id":9007199254740993,"message_type":"memory_facts","content":"完整的偏好正文","similarity":0.91},{"message_id":9007199254740994,"message_type":"raw","content":"原始会话正文","similarity":0.5}]}`)}, nil
		case strings.HasSuffix(req.path, "/content"):
			if req.path != "/messages/B:"+bigID+"/content" {
				return &HTTPResponse{StatusCode: 404, Body: []byte(`{"code":404,"message":"not found"}`)}, nil
			}
			return &HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"message":"success","data":{"message_id":9007199254740993,"memory_id":"B","message_type":"memory_facts","content":"完整的偏好正文\nline2"}}`)}, nil
		default:
			return nil, fmt.Errorf("unexpected request %s", req.path)
		}
	}
	res, err := provider.Search(context.Background(), "B/facts", &SearchOptions{Query: "偏好", TopK: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Nodes) != 2 || res.Nodes[0].Path != "memories/B/facts/"+bigID || res.Nodes[1].Path != "memories/B/sessions/messages/9007199254740994" {
		t.Fatalf("big id search nodes = %+v", res.Nodes)
	}
	body, err := provider.Cat(context.Background(), "B/facts/"+bigID)
	if err != nil || string(body) != "完整的偏好正文\nline2" {
		t.Fatalf("cat = %q err=%v", body, err)
	}

	// Wrong type, wrong id, wrong memory and server errors must never yield content.
	badCases := []struct {
		path string
		body string
		want string
	}{
		{"B/sessions/messages/" + bigID, `{"code":0,"message":"success","data":{"message_id":9007199254740993,"memory_id":"B","message_type":"memory_facts","content":"leak"}}`, "type mismatch"},
		{"B/facts/" + bigID, `{"code":0,"message":"success","data":{"message_id":9007199254740993,"memory_id":"B","message_type":"raw","content":"leak"}}`, "type mismatch"},
		{"B/facts/" + bigID, `{"code":0,"message":"success","data":{"message_id":9007199254740994,"memory_id":"B","message_type":"memory_facts","content":"leak"}}`, "id mismatch"},
		{"B/facts/" + bigID, `{"code":0,"message":"success","data":{"message_id":9007199254740993,"memory_id":"other","message_type":"memory_facts","content":"leak"}}`, "memory id mismatch"},
		{"B/facts/999", `{"code":404,"message":"record not found"}`, "record not found"},
		{"B/facts/999", `{"code":0,"message":"success","data":{"message_id":999,"memory_id":"B","message_type":"memory_facts","content":123}}`, "missing content"},
	}
	for _, tc := range badCases {
		responseBody := tc.body
		client.handler = func(req memoryTestRequest) (*HTTPResponse, error) {
			return &HTTPResponse{StatusCode: 200, Body: []byte(responseBody)}, nil
		}
		if _, err := provider.Cat(context.Background(), tc.path); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("cat %s body %s err = %v want %q", tc.path, tc.body, err, tc.want)
		}
	}

	client.handler = func(req memoryTestRequest) (*HTTPResponse, error) {
		return &HTTPResponse{StatusCode: 403, Body: []byte(`{"code":403,"message":"forbidden memory"}`)}, nil
	}
	if _, err := provider.Cat(context.Background(), "B/facts/1"); err == nil || !strings.Contains(err.Error(), "forbidden memory") {
		t.Fatalf("forbidden cat err = %v", err)
	}

	client.handler = func(req memoryTestRequest) (*HTTPResponse, error) {
		if strings.HasSuffix(req.path, "/content") {
			return &HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"message":"success","data":{"message_id":5,"memory_id":"B","message_type":"raw","content":""}}`)}, nil
		}
		if strings.HasSuffix(req.path, "/config") {
			return memoryTestOK(`{"id":"B","name":"Memory B","operator_permission":15}`), nil
		}
		return memoryTestOK(`[{"message_id":5,"message_type":"raw","content":"preview","_score":0.4}]`), nil
	}
	raw, err := provider.Search(context.Background(), "B/sessions/messages", &SearchOptions{Query: "q", TopK: 5})
	if err != nil || len(raw.Nodes) != 1 || raw.Nodes[0].Path != "memories/B/sessions/messages/5" || raw.Nodes[0].Metadata["similarity"] != 0.4 {
		t.Fatalf("raw search = %+v err=%v", raw, err)
	}
	body, err = provider.Cat(context.Background(), "B/sessions/messages/5")
	if err != nil || len(body) != 0 {
		t.Fatalf("empty cat = %q err=%v", body, err)
	}
}

func TestMemoryProviderRejectsMalformedEnvelope(t *testing.T) {
	client := &memoryTestClient{handler: func(req memoryTestRequest) (*HTTPResponse, error) {
		raw, _ := json.Marshal(map[string]any{"code": 500, "message": "server boom"})
		return &HTTPResponse{StatusCode: 500, Body: raw}, nil
	}}
	provider := NewMemoryProvider(client)
	if _, err := provider.Cat(context.Background(), "B/facts/1"); err == nil || !strings.Contains(err.Error(), "server boom") {
		t.Fatalf("server error = %v", err)
	}
}
