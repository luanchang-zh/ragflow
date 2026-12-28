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
	"bytes"
	stdctx "context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"ragflow/internal/cli/utils"
)

const memoryPreviewRunes = 200

// MemoryProvider exposes RAGFlow Agent Memory through the virtual filesystem.
// Paths:
//   - memories                         -> accessible memory spaces
//   - memories/{id}                    -> facts, sessions
//   - memories/{id}/facts              -> fact/observation records
//   - memories/{id}/sessions           -> messages
//   - memories/{id}/sessions/messages  -> raw records
//   - memories/{id}/facts/{record_id}  -> one derived record
//   - memories/{id}/sessions/messages/{record_id} -> one raw record
type MemoryProvider struct {
	BaseProvider
	httpClient HTTPClientInterface
}

func NewMemoryProvider(httpClient HTTPClientInterface) *MemoryProvider {
	return &MemoryProvider{
		BaseProvider: BaseProvider{
			name:        "memories",
			description: "Agent Memory spaces, facts and sessions",
			rootPath:    "memories",
		},
		httpClient: httpClient,
	}
}

func (p *MemoryProvider) Supports(path string) bool {
	normalized := normalizePath(path)
	return normalized == "memories" || strings.HasPrefix(normalized, "memories/")
}

type memoryPath struct {
	memoryID string
	dir      string
	recordID string
}

func parseMemorySubPath(subPath string) (memoryPath, error) {
	parts := SplitPath(subPath)
	if len(parts) == 0 {
		return memoryPath{}, nil
	}
	mp := memoryPath{memoryID: strings.TrimSpace(parts[0])}
	if mp.memoryID == "" || strings.ContainsAny(mp.memoryID, ":\r\n\t") {
		return memoryPath{}, fmt.Errorf("%s: invalid memory id", ErrInvalidPath)
	}
	mp.dir = strings.Join(parts[1:], "/")
	switch mp.dir {
	case "", "facts", "sessions", "sessions/messages":
		return mp, nil
	}
	mp.dir = strings.Join(parts[1:len(parts)-1], "/")
	mp.recordID = parts[len(parts)-1]
	if (mp.dir != "facts" && mp.dir != "sessions/messages") || !validMemoryRecordID(mp.recordID) {
		return memoryPath{}, fmt.Errorf("%s: invalid memory record path", ErrInvalidPath)
	}
	return mp, nil
}

func validMemoryRecordID(raw string) bool {
	id, err := strconv.ParseInt(raw, 10, 64)
	if strings.HasPrefix(raw, "+") {
		return false
	}
	return err == nil && id > 0
}

func (p *MemoryProvider) checkMemoryAccess(ctx stdctx.Context, memoryID string) error {
	var data map[string]any
	path := "/memories/" + url.PathEscape(memoryID) + "/config"
	if err := p.request(ctx, "GET", path, nil, &data); err != nil {
		return err
	}
	if data == nil {
		return fmt.Errorf("malformed memory config response")
	}
	if got, _ := data["id"].(string); strings.TrimSpace(got) != "" && strings.TrimSpace(got) != memoryID {
		return fmt.Errorf("memory config id mismatch")
	}
	return nil
}

func (p *MemoryProvider) request(ctx stdctx.Context, method, path string, body map[string]any, out any) error {
	resp, err := p.httpClient.Request(method, path, "auto", nil, body)
	if err != nil {
		return err
	}
	if resp == nil {
		return fmt.Errorf("memory request failed: empty response")
	}
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	decodeErr := json.Unmarshal(resp.Body, &envelope)
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		if decodeErr == nil && strings.TrimSpace(envelope.Message) != "" {
			return fmt.Errorf("memory request unauthorized: %s", strings.TrimSpace(envelope.Message))
		}
		return fmt.Errorf("memory request unauthorized: HTTP %d", resp.StatusCode)
	}
	if decodeErr != nil {
		if resp.StatusCode >= 400 {
			return fmt.Errorf("memory request failed: HTTP %d", resp.StatusCode)
		}
		return fmt.Errorf("memory request failed: invalid response: %w", decodeErr)
	}
	if resp.StatusCode >= 400 || envelope.Code != 0 {
		message := strings.TrimSpace(envelope.Message)
		if message == "" {
			message = fmt.Sprintf("HTTP %d (code %d)", resp.StatusCode, envelope.Code)
		}
		return fmt.Errorf("memory request failed: %s", message)
	}
	if len(envelope.Data) == 0 || string(envelope.Data) == "null" {
		return nil
	}
	dataDec := json.NewDecoder(bytes.NewReader(envelope.Data))
	dataDec.UseNumber()
	if err := dataDec.Decode(out); err != nil {
		return fmt.Errorf("memory response invalid: %w", err)
	}
	return nil
}

func (p *MemoryProvider) List(ctx stdctx.Context, subPath string, opts *ListOptions) (*Result, error) {
	mp, err := parseMemorySubPath(subPath)
	if err != nil {
		return nil, err
	}
	if mp.memoryID == "" {
		return p.listMemories(ctx, opts)
	}
	if mp.recordID != "" {
		return nil, fmt.Errorf("%s: memory record is not a directory", ErrInvalidPath)
	}
	if err := p.checkMemoryAccess(ctx, mp.memoryID); err != nil {
		return nil, err
	}
	switch mp.dir {
	case "":
		nodes := []*Node{
			{
				Name: "facts", Path: memoryPathFor(mp.memoryID, "facts"), Type: NodeTypeDirectory,
				Metadata: map[string]interface{}{"description": "facts and observations"},
			},
			{
				Name: "sessions", Path: memoryPathFor(mp.memoryID, "sessions"), Type: NodeTypeDirectory,
				Metadata: map[string]interface{}{"description": "raw sessions"},
			},
		}
		return limitMemoryNodes(nodes, opts), nil
	case "sessions":
		nodes := []*Node{{
			Name: "messages", Path: memoryPathFor(mp.memoryID, "sessions/messages"), Type: NodeTypeDirectory,
			Metadata: map[string]interface{}{"description": "raw session messages"},
		}}
		return limitMemoryNodes(nodes, opts), nil
	default:
		if opts == nil {
			opts = &ListOptions{}
		}
		return p.retrieve(ctx, mp.memoryID, mp.dir, "", opts.Limit, opts.Offset)
	}
}

func (p *MemoryProvider) listMemories(ctx stdctx.Context, opts *ListOptions) (*Result, error) {
	limit := 10
	offset := 0
	if opts != nil {
		if opts.Limit > 0 {
			limit = opts.Limit
		}
		if opts.Offset > 0 {
			offset = opts.Offset
		}
	}
	pageSize := limit
	if pageSize > 100 {
		pageSize = 100
	}
	collect := offset + limit
	page := 1
	var (
		nodes      []*Node
		totalCount int64
	)
	for len(nodes) < collect {
		var data struct {
			MemoryList []map[string]any `json:"memory_list"`
			TotalCount int64            `json:"total_count"`
		}
		path := "/memories?" + utils.APIQuery(
			"page", strconv.Itoa(page), "page_size", strconv.Itoa(pageSize),
		)
		if err := p.request(ctx, "GET", path, nil, &data); err != nil {
			return nil, err
		}
		totalCount = data.TotalCount
		for _, row := range data.MemoryList {
			id := strings.TrimSpace(memoryString(row["id"]))
			if id == "" {
				continue
			}
			name := strings.TrimSpace(memoryString(row["name"]))
			if name == "" {
				name = id
			}
			metadata := map[string]interface{}{"id": id, "name": name}
			if desc := strings.TrimSpace(memoryString(row["description"])); desc != "" {
				metadata["description"] = desc
			}
			node := &Node{
				Name: name, Path: "memories/" + id, Type: NodeTypeDirectory,
				Metadata: metadata,
			}
			node.CreatedAt = parseTime(memoryString(row["create_time"]))
			nodes = append(nodes, node)
		}
		if len(data.MemoryList) == 0 || int64(page*pageSize) >= totalCount {
			break
		}
		page++
		if page > 10000 {
			break
		}
	}
	if offset >= len(nodes) {
		nodes = nil
	} else {
		nodes = nodes[offset:]
	}
	if limit > 0 && len(nodes) > limit {
		nodes = nodes[:limit]
	}
	return &Result{Nodes: nodes, Total: int(totalCount)}, nil
}

func (p *MemoryProvider) Search(ctx stdctx.Context, subPath string, opts *SearchOptions) (*Result, error) {
	mp, err := parseMemorySubPath(subPath)
	if err != nil {
		return nil, err
	}
	if mp.memoryID == "" {
		return nil, fmt.Errorf("%s: searching all memories is not supported; specify memories/<id>", ErrInvalidPath)
	}
	if mp.recordID != "" {
		return nil, fmt.Errorf("%s: memory record is not a directory", ErrInvalidPath)
	}
	if mp.dir == "sessions" {
		return nil, fmt.Errorf("%s: invalid memory search path", ErrInvalidPath)
	}
	if err := p.checkMemoryAccess(ctx, mp.memoryID); err != nil {
		return nil, err
	}
	if opts == nil {
		return nil, fmt.Errorf("query is required")
	}
	limit := opts.TopK
	if limit <= 0 {
		limit = opts.Limit
	}
	return p.retrieve(ctx, mp.memoryID, mp.dir, opts.Query, limit, opts.Offset)
}

func (p *MemoryProvider) retrieve(ctx stdctx.Context, memoryID, kind, query string, limit, offset int) (*Result, error) {
	if limit <= 0 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	body := map[string]interface{}{
		"query":  query,
		"limit":  limit,
		"offset": offset,
	}
	switch kind {
	case "facts":
		body["types"] = []string{"memory_facts", "observation"}
	case "sessions/messages":
		body["types"] = []string{"raw"}
	}
	var rows []map[string]any
	path := "/memories/" + url.PathEscape(memoryID) + "/retrieve"
	if err := p.request(ctx, "POST", path, body, &rows); err != nil {
		return nil, err
	}
	nodes := make([]*Node, 0, len(rows))
	for _, row := range rows {
		recordType := strings.ToLower(strings.TrimSpace(memoryString(row["message_type"])))
		recordID := memoryRecordID(row)
		if recordID == "" {
			return nil, fmt.Errorf("malformed memory record: missing id")
		}
		kindPath := "facts"
		if recordType == "raw" {
			kindPath = "sessions/messages"
		}
		content := memoryString(row["content"])
		node := &Node{
			Name: memoryPreview(content),
			Path: memoryPathFor(memoryID, kindPath+"/"+recordID),
			Type: NodeTypeFile,
		}
		if score, ok := memoryScore(row); ok {
			node.Metadata = map[string]interface{}{"similarity": score}
		}
		node.CreatedAt = parseTime(memoryString(row["valid_at"]))
		nodes = append(nodes, node)
	}
	if limit > 0 && len(nodes) > limit {
		nodes = nodes[:limit]
	}
	return &Result{Nodes: nodes, Total: len(nodes)}, nil
}

func (p *MemoryProvider) Cat(ctx stdctx.Context, subPath string) ([]byte, error) {
	mp, err := parseMemorySubPath(subPath)
	if err != nil {
		return nil, err
	}
	if mp.memoryID == "" {
		return nil, fmt.Errorf("%s: memories is a directory", ErrInvalidPath)
	}
	recordID := mp.recordID
	if recordID == "" {
		return nil, fmt.Errorf("%s: not a memory record", ErrInvalidPath)
	}
	var data map[string]any
	path := "/messages/" + url.PathEscape(mp.memoryID+":"+recordID) + "/content"
	if err := p.request(ctx, "GET", path, nil, &data); err != nil {
		return nil, err
	}
	if data == nil {
		return nil, fmt.Errorf("malformed memory record response")
	}
	if gotID := memoryRecordID(data); gotID == "" || gotID != recordID {
		return nil, fmt.Errorf("memory record id mismatch")
	}
	if gotMemory := strings.TrimSpace(memoryString(data["memory_id"])); gotMemory != "" && gotMemory != mp.memoryID {
		return nil, fmt.Errorf("memory record memory id mismatch")
	}
	recordType := strings.ToLower(strings.TrimSpace(memoryString(data["message_type"])))
	switch mp.dir {
	case "facts":
		if recordType != "memory_facts" && recordType != "observation" {
			return nil, fmt.Errorf("memory record type mismatch: expected fact, got %q", recordType)
		}
	case "sessions/messages":
		if recordType != "raw" {
			return nil, fmt.Errorf("memory record type mismatch: expected raw, got %q", recordType)
		}
	}
	content, ok := data["content"].(string)
	if !ok {
		return nil, fmt.Errorf("malformed memory record: missing content")
	}
	return []byte(content), nil
}

func memoryPathFor(memoryID, suffix string) string {
	base := "memories/" + memoryID
	if suffix == "" {
		return base
	}
	return base + "/" + suffix
}

func limitMemoryNodes(nodes []*Node, opts *ListOptions) *Result {
	total := len(nodes)
	if opts != nil {
		if opts.Offset > 0 {
			if opts.Offset >= len(nodes) {
				nodes = nil
			} else {
				nodes = nodes[opts.Offset:]
			}
		}
		if opts.Limit > 0 && len(nodes) > opts.Limit {
			nodes = nodes[:opts.Limit]
		}
	}
	return &Result{Nodes: nodes, Total: total}
}

func memoryString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	}
	return ""
}

func memoryRecordID(row map[string]any) string {
	for _, key := range []string{"message_id", "id"} {
		if id := strings.TrimSpace(memoryString(row[key])); validMemoryRecordID(id) {
			return id
		}
	}
	return ""
}

func memoryScore(row map[string]any) (float64, bool) {
	for _, key := range []string{"similarity", "_score", "score"} {
		switch typed := row[key].(type) {
		case json.Number:
			if value, err := typed.Float64(); err == nil {
				return value, true
			}
		}
	}
	return 0, false
}

func memoryPreview(content string) string {
	content = strings.TrimSpace(content)
	if utf8.RuneCountInString(content) <= memoryPreviewRunes {
		return content
	}
	runes := []rune(content)
	return string(runes[:memoryPreviewRunes]) + "…"
}
