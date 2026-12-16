package service

import (
	"encoding/json"
	"ragflow/internal/entity"
	"ragflow/internal/entity/models"
	"strings"
	"testing"
)

func TestRawWriteValidationAndReadBudgets(t *testing.T) {
	for _, body := range []string{
		`{"memory_id":"m","origin":"agent","content":"x"}`,
		`{"memory_id":["m","n"],"origin":"agent","idempotency_key":"k","content":"x"}`,
		`{"memory_id":"m","origin":"agent","idempotency_key":"","content":"x"}`,
		`{"memory_id":"m","origin":"agent","idempotency_key":"k","content":"x","unknown":true}`,
	} {
		if _, e := DecodeMemoryRawWriteRequest([]byte(body)); e == nil {
			t.Fatalf("accepted %s", body)
		}
	}
	for _, turn := range []MemoryRawWriteTurn{{UserInput: "u", ConversationAt: "2026-12-01T00:00:00Z"}, {AgentResponse: "a", ConversationAt: "2026-12-01T00:00:00Z"}} {
		if e := validateMemoryRawWrite(&MemoryRawWriteRequest{Origin: "hook", AgentID: "hook", SessionID: "s", Messages: []MemoryRawWriteTurn{turn}}); e == nil {
			t.Fatal("accepted a partial turn")
		}
	}
	blank := " \n\t"
	text := "  # Raw\n\n```go\nconst s = \"quoted\\text\"\n```\n "
	for _, req := range []*MemoryRawWriteRequest{
		{Origin: "agent", Content: &blank},
		{Origin: "agent", Content: &text, Messages: []MemoryRawWriteTurn{{}}},
		{Origin: "hook", AgentID: "hook", SessionID: "s", Messages: []MemoryRawWriteTurn{{UserInput: "u", AgentResponse: "a"}}},
		{Origin: "hook", AgentID: "hook", Messages: []MemoryRawWriteTurn{{UserInput: "u", AgentResponse: "a", ConversationAt: "2026-12-01T08:00:00+08:00"}}},
	} {
		if e := validateMemoryRawWrite(req); e == nil {
			t.Fatalf("accepted %+v", req)
		}
	}
	for _, key := range []string{" ", "key with space", strings.Repeat("a", 129), "中"} {
		if ValidateMemoryOperationKey(key) == nil {
			t.Fatalf("accepted key %q", key)
		}
	}
	req := &MemoryRawWriteRequest{Origin: "hook", AgentID: "hook", SessionID: "s", Messages: []MemoryRawWriteTurn{
		{UserInput: "late", AgentResponse: "ok", ConversationAt: "2026-12-01T03:00:00-04:00"},
		{UserInput: "early", AgentResponse: "ok", ConversationAt: "2026-12-01T10:00:00+08:00"},
	}}
	if e := validateMemoryRawWrite(req); e != nil {
		t.Fatal(e)
	}
	m := memoryWriteMessage(req, &entity.MemoryWriteOperation{Origin: "hook"})
	if m.CreatedAt != "2026-12-01T03:00:00-04:00" {
		t.Fatalf("batch anchor=%s", m.CreatedAt)
	}
	if e := checkMemoryRawReadBudget(1, MemoryMessage{Content: text, Origin: "agent", CreatedAt: "2026-12-01T00:00:00Z"}); e != nil {
		t.Fatal(e)
	}
	if e := checkMemoryRawReadBudget(1, MemoryMessage{Content: strings.Repeat("\\\"", 3<<20), Origin: "agent"}); e == nil {
		t.Fatal("accepted an unreadable MCP body")
	}
	a := map[string]any{"content": text, "time": "2026-12-01T00:00:00+00:00"}
	b := map[string]any{"time": "2026-12-01T00:00:00+00:00", "content": text}
	if memoryWriteHash(a) != memoryWriteHash(b) {
		t.Fatal("JSON member order affects payload digest")
	}
	encoded, _ := json.Marshal(MemoryRawWriteReceipt{ID: "1", Type: "raw", Origin: "agent", Status: "saved"})
	if !strings.Contains(string(encoded), `"deduplicated":false`) {
		t.Fatal("missing first-write receipt")
	}
}

func TestRawVectorSize(t *testing.T) {
	size, zero := 1024, 0
	for _, tc := range []struct {
		model *models.Model
		want  int
	}{
		{nil, 0},
		{&models.Model{MaxDimension: &zero}, 0},
		{&models.Model{Dimensions: []int{-1}}, 0},
		{&models.Model{Dimensions: []int{768}}, 768},
		{&models.Model{Dimensions: []int{256, 1024, 512}}, 1024},
		{&models.Model{MaxDimension: &size, Dimensions: []int{256, 1024}}, 1024},
	} {
		got, err := rawVectorSize(&models.ModelInfo{Catalog: tc.model})
		if got != tc.want || (err == nil) != (tc.want > 0) {
			t.Fatalf("model=%+v got %d, %v", tc.model, got, err)
		}
	}
}
