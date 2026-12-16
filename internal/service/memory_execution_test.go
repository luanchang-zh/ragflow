package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"ragflow/internal/engine"
	"ragflow/internal/engine/types"
	"ragflow/internal/entity"
)

func intPtr(v int) *int { return &v }

func TestExecutionValidationAndLegacyHashCompatibility(t *testing.T) {
	// A11: Legacy PR3 hook request keeps the exact canonical JSON and payload hash.
	legacyReq := MemoryRawWriteRequest{
		MemoryID:  "m1",
		UserID:    "u1",
		AgentID:   "codex",
		SessionID: "s1",
		Origin:    "hook",
		Messages: []MemoryRawWriteTurn{
			{UserInput: "hello", AgentResponse: "world", ConversationAt: "2026-12-16T10:00:00+08:00"},
		},
	}
	rawJSON, err := json.Marshal(legacyReq)
	if err != nil {
		t.Fatal(err)
	}
	wantLegacyJSON := `{"memory_id":"m1","user_id":"u1","agent_id":"codex","session_id":"s1","origin":"hook","messages":[{"user_input":"hello","agent_response":"world","conversation_at":"2026-12-16T10:00:00+08:00"}]}`
	if string(rawJSON) != wantLegacyJSON {
		t.Fatalf("legacy canonical JSON changed:\ngot:  %s\nwant: %s", rawJSON, wantLegacyJSON)
	}

	// Same key with changed execution must change the payload hash -> IDEMPOTENCY_CONFLICT.
	withExec := legacyReq
	withExec.Messages = []MemoryRawWriteTurn{{
		UserInput:      "hello",
		AgentResponse:  "world",
		ConversationAt: "2026-12-16T10:00:00+08:00",
		Execution:      []MemoryExecutionItem{{Type: "read", Paths: []string{"a.go"}}},
	}}
	if memoryWriteHash(legacyReq) == memoryWriteHash(withExec) {
		t.Fatal("adding execution did not change payload hash")
	}

	// Valid enhanced batch matching brief.md protocol example (normal + interrupted).
	req, ae := DecodeMemoryRawWriteRequest([]byte(`{
		"memory_id": "m1",
		"user_id": "u1",
		"agent_id": "codex",
		"session_id": "session-7",
		"origin": "hook",
		"idempotency_key": "session-7-batch-01",
		"messages": [
			{
				"conversation_at": "2026-12-16T10:00:00+08:00",
				"user_input": "检查时区测试，先不要修改代码。",
				"execution": [
					{"type": "read", "paths": ["internal/service/memory_search.go"]},
					{"type": "test", "command": "bash build.sh --test ./internal/service", "status": "failed", "exit_code": 1, "error": "TestMemorySearchTimeZone"}
				],
				"agent_response": "已复现时区问题，未修改代码。"
			},
			{
				"conversation_at": "2026-12-16T10:03:00+08:00",
				"user_input": "现在修改并复测。",
				"execution": [
					{"type": "edit", "path": "internal/service/memory_search.go", "added": 3, "removed": 1}
				],
				"turn_status": "interrupted"
			}
		]
	}`))
	if ae != nil {
		t.Fatalf("DecodeMemoryRawWriteRequest failed: %+v", ae)
	}
	if ae := validateMemoryRawWrite(req); ae != nil {
		t.Fatalf("validateMemoryRawWrite failed: %+v", ae)
	}

	// A15: Reject interrupted turn with NO execution, normal missing response, invalid turn_status.
	invalidTurns := []struct {
		name string
		turn MemoryRawWriteTurn
	}{
		{
			name: "interrupted without execution",
			turn: MemoryRawWriteTurn{UserInput: "stop", ConversationAt: "2026-12-16T10:00:00+08:00", TurnStatus: "interrupted"},
		},
		{
			name: "normal missing response",
			turn: MemoryRawWriteTurn{UserInput: "hi", ConversationAt: "2026-12-16T10:00:00+08:00", Execution: []MemoryExecutionItem{{Type: "read", Path: "a.go"}}},
		},
		{
			name: "invalid turn_status",
			turn: MemoryRawWriteTurn{UserInput: "hi", AgentResponse: "ok", ConversationAt: "2026-12-16T10:00:00+08:00", TurnStatus: "aborted"},
		},
		{
			name: "empty user input without attachments",
			turn: MemoryRawWriteTurn{UserInput: "   ", AgentResponse: "ok", ConversationAt: "2026-12-16T10:00:00+08:00"},
		},
		{
			name: "disallowed field on read",
			turn: MemoryRawWriteTurn{
				UserInput: "hi", AgentResponse: "ok", ConversationAt: "2026-12-16T10:00:00+08:00",
				Execution: []MemoryExecutionItem{{Type: "read", Path: "a.go", Command: "cat a.go"}},
			},
		},
		{
			name: "disallowed field on unknown tool",
			turn: MemoryRawWriteTurn{
				UserInput: "hi", AgentResponse: "ok", ConversationAt: "2026-12-16T10:00:00+08:00",
				Execution: []MemoryExecutionItem{{Type: "tool", Tool: "custom", Status: "ok", Output: "not allowed"}},
			},
		},
		{
			name: "output exceeds 512 Unicode code points",
			turn: MemoryRawWriteTurn{
				UserInput: "hi", AgentResponse: "ok", ConversationAt: "2026-12-16T10:00:00+08:00",
				Execution: []MemoryExecutionItem{{Type: "test", Command: "go test", Status: "failed", Output: strings.Repeat("错", 513)}},
			},
		},
		{
			name: "attachment with base64 data URI",
			turn: MemoryRawWriteTurn{
				AgentResponse: "seen", ConversationAt: "2026-12-16T10:00:00+08:00",
				Attachments: []MemoryTurnAttachment{{Count: 1, Filename: "img.png", MimeType: "image/png", Note: "data:image/png;base64,AAAA"}},
			},
		},
		{
			name: "attachment with signed URL",
			turn: MemoryRawWriteTurn{
				AgentResponse: "seen", ConversationAt: "2026-12-16T10:00:00+08:00",
				Attachments: []MemoryTurnAttachment{{Count: 1, Filename: "img.png", Note: "https://s3.example.com/a.png?X-Amz-Signature=deadbeef"}},
			},
		},
	}
	for _, tc := range invalidTurns {
		r := &MemoryRawWriteRequest{Origin: "hook", AgentID: "codex", SessionID: "s1", Messages: []MemoryRawWriteTurn{tc.turn}}
		if e := validateMemoryRawWrite(r); e == nil {
			t.Fatalf("%s: expected validation error, got nil", tc.name)
		}
	}

	// A14: Exactly 512 Unicode code points (multi-byte CJK) passes!
	valid512 := &MemoryRawWriteRequest{
		Origin: "hook", AgentID: "codex", SessionID: "s1",
		Messages: []MemoryRawWriteTurn{{
			UserInput: "test", AgentResponse: "failed", ConversationAt: "2026-12-16T10:00:00+08:00",
			Execution: []MemoryExecutionItem{{Type: "test", Command: "go test", Status: "failed", Output: strings.Repeat("错", 512)}},
		}},
	}
	if e := validateMemoryRawWrite(valid512); e != nil {
		t.Fatalf("512-rune output rejected: %+v", e)
	}

	// A18: Pure attachment turn without user text passes when metadata is reliable.
	pureAtt := &MemoryRawWriteRequest{
		Origin: "hook", AgentID: "codex", SessionID: "s1",
		Messages: []MemoryRawWriteTurn{{
			AgentResponse:  "Checked the architecture diagram.",
			ConversationAt: "2026-12-16T10:05:00+08:00",
			Attachments:    []MemoryTurnAttachment{{Count: 1, Filename: "arch.png", MimeType: "image/png"}},
		}},
	}
	if e := validateMemoryRawWrite(pureAtt); e != nil {
		t.Fatalf("pure attachment turn rejected: %+v", e)
	}
}

func TestRenderTranscriptRawVsFactsFilteringAndCompaction(t *testing.T) {
	turns := []MemoryTurn{
		{
			CreatedAt: "2026-12-16T10:00:00+08:00",
			UserInput: "Investigate timezone bug.",
			Attachments: []MemoryTurnAttachment{
				{Count: 1, Filename: "trace_ONLY_RAW_ATT.png", MimeType: "image/png"},
			},
			Execution: []MemoryExecutionItem{
				{Type: "read", Paths: []string{"internal/service/ONLY_RAW_READ.go"}},
				{Type: "search", Queries: []string{"ONLY_RAW_SEARCH_TOKEN"}, Scope: "internal/service"},
				{Type: "web_search", Queries: []string{"ONLY_RAW_WEB_QUERY"}, URLs: []string{"https://example.com/tz"}},
				{Type: "mcp", Tool: "mcp__ext__ONLY_RAW_MCP", Status: "ok", Summary: "lookup"},
				{Type: "subagent", AgentType: "research", Status: "completed", Task: "ONLY_RAW_SUBAGENT", Summary: "done"},
				{Type: "tool", Tool: "ONLY_RAW_UNKNOWN_TOOL", Status: "ok"},
				{Type: "git", Action: "status", Status: "ok", Summary: "ONLY_RAW_GIT_STATUS"},
				{Type: "test", Command: "bash build.sh --test ./internal/service", Status: "failed", ExitCode: intPtr(1), Error: "TestMemorySearchTimeZone_FACTS_KEEP", RepeatCount: 2},
				{Type: "edit", Path: "internal/service/memory_search_FACTS_KEEP.go", Added: intPtr(3), Removed: intPtr(1), Symbols: []string{"NormalizeTime"}},
				{Type: "move", FromPath: "old_FACTS_KEEP.go", ToPath: "new_FACTS_KEEP.go"},
				{Type: "delete", Path: "obsolete_FACTS_KEEP.go"},
				{Type: "git", Action: "commit", Branch: "feat/tz", Commit: "abc1234_FACTS_KEEP", Status: "ok"},
				{Type: "dependency", Command: "go get example.com/tz@v1.2.3", Status: "ok"},
				{Type: "env_issue", Status: "failed", Error: "MISSING_ENV_FACTS_KEEP"},
				{Type: "user_decision", Question: "Use UTC or offset?", Decision: "Preserve original RFC3339 offset FACTS_KEEP"},
			},
			ExecutionOmitted: 2,
			AgentResponse:    "Fixed and confirmed. " + strings.Repeat("Detailed assistant explanation. ", 30),
		},
		{
			CreatedAt: "2026-12-16T10:03:00+08:00",
			UserInput: "Now run full suite.",
			Execution: []MemoryExecutionItem{
				{Type: "edit", Path: "internal/service/second_turn.go", Added: intPtr(1), Removed: intPtr(0)},
			},
			TurnStatus: MemoryTurnStatusInterrupted,
		},
	}

	raw := renderTranscript(turns)
	// Raw MUST contain all Raw-only and Facts-kept tokens, omission marker, and interrupted status without placeholder reply.
	for _, want := range []string{
		"Conversation time: 2026-12-16T10:00:00+08:00",
		"User Attachments: count=1, trace_ONLY_RAW_ATT.png, image/png",
		"Execution:",
		"ONLY_RAW_READ.go",
		"ONLY_RAW_SEARCH_TOKEN",
		"ONLY_RAW_WEB_QUERY",
		"ONLY_RAW_MCP",
		"ONLY_RAW_SUBAGENT",
		"ONLY_RAW_UNKNOWN_TOOL",
		"ONLY_RAW_GIT_STATUS",
		"TestMemorySearchTimeZone_FACTS_KEEP",
		"repeated x2",
		"[omitted] 2 execution item(s) omitted",
		"Turn Status: interrupted",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("raw transcript missing %q:\n%s", want, raw)
		}
	}
	// Interrupted second turn has no Agent Response line!
	if strings.Count(raw, "Agent Response: ") != 1 {
		t.Fatalf("expected exactly 1 Agent Response line (interrupted turn must not emit placeholder), got:\n%s", raw)
	}

	// Facts filtered transcript MUST keep durable evidence and EXCLUDE Raw-only items.
	facts := renderFactsTranscript(turns)
	for _, keep := range []string{
		"Tool Evidence:",
		"TestMemorySearchTimeZone_FACTS_KEEP",
		"memory_search_FACTS_KEEP.go (+3/-1)",
		"old_FACTS_KEEP.go -> new_FACTS_KEEP.go",
		"obsolete_FACTS_KEEP.go",
		"abc1234_FACTS_KEEP",
		"go get example.com/tz@v1.2.3",
		"MISSING_ENV_FACTS_KEEP",
		"Preserve original RFC3339 offset FACTS_KEEP",
		"Turn Status: interrupted",
	} {
		if !strings.Contains(facts, keep) {
			t.Fatalf("facts transcript missing %q:\n%s", keep, facts)
		}
	}
	for _, drop := range []string{
		"ONLY_RAW_ATT",
		"ONLY_RAW_READ",
		"ONLY_RAW_SEARCH_TOKEN",
		"ONLY_RAW_WEB_QUERY",
		"ONLY_RAW_MCP",
		"ONLY_RAW_SUBAGENT",
		"ONLY_RAW_UNKNOWN_TOOL",
		"ONLY_RAW_GIT_STATUS",
		"[omitted]",
		"User Attachments:",
	} {
		if strings.Contains(facts, drop) {
			t.Fatalf("facts transcript leaked raw-only token %q:\n%s", drop, facts)
		}
	}

	// A12: Long-reply compaction must compact ONLY Agent Response and never swallow Execution lines.
	compacted := compactMemoryTranscript(raw, 80)
	if !strings.Contains(compacted, "[omitted ") {
		t.Fatalf("expected long Agent Response to be compacted:\n%s", compacted)
	}
	if !strings.Contains(compacted, "- [test] failed (exit 1): bash build.sh --test ./internal/service") {
		t.Fatalf("compaction damaged execution lines:\n%s", compacted)
	}
	if !strings.Contains(compacted, "Turn Status: interrupted") {
		t.Fatalf("compaction dropped interrupted turn:\n%s", compacted)
	}
	// Verify execution lines stay before Agent Response and aren't merged into it.
	execIdx := strings.Index(compacted, "Execution:")
	agentIdx := strings.Index(compacted, "Agent Response:")
	if execIdx < 0 || agentIdx < 0 || execIdx > agentIdx {
		t.Fatalf("execution section misplaced relative to Agent Response:\n%s", compacted)
	}
}

func TestFactsWindowSourcesAndSessionContextFiltering(t *testing.T) {
	// A13: Multi-window evidence alignment points to exact filtered turn numbers.
	turns := []MemoryTurn{
		{
			CreatedAt: "2026-12-16T10:00:00+08:00",
			UserInput: "Turn 1 instruction: " + strings.Repeat("alpha ", 600),
			Execution: []MemoryExecutionItem{
				{Type: "read", Paths: []string{"turn1_raw_only.go"}},
				{Type: "edit", Path: "turn1_edit.go", Added: intPtr(2), Removed: intPtr(0)},
			},
			AgentResponse: "Turn 1 reply.",
		},
		{
			CreatedAt: "2026-12-16T10:02:00+08:00",
			UserInput: "Turn 2 decision: switch parser to strict mode.",
			Execution: []MemoryExecutionItem{
				{Type: "search", Queries: []string{"turn2_raw_only_search"}},
				{Type: "test", Command: "go test ./...", Status: "passed", ExitCode: intPtr(0)},
			},
			AgentResponse: "Turn 2 strict mode verified.",
		},
	}
	factsConv := renderFactsTranscript(turns)
	sources := memoryWindowSources("task-1", factsConv, turns)
	if len(sources) < 2 {
		t.Fatalf("expected >=2 windows for multi-turn test, got %d", len(sources))
	}
	foundTurn2 := false
	for _, src := range sources {
		if strings.Contains(src.windowText, "Turn 2 strict mode verified.") {
			foundTurn2 = true
			has2 := false
			for _, tn := range src.TurnNumbers {
				if tn == 2 {
					has2 = true
				}
			}
			if !has2 {
				t.Fatalf("window containing turn 2 evidence did not include turn number 2: %+v", src.TurnNumbers)
			}
			if strings.Contains(src.windowText, "turn2_raw_only_search") || strings.Contains(src.windowText, "turn1_raw_only.go") {
				t.Fatalf("window leaked raw-only execution into Facts: %s", src.windowText)
			}
		}
	}
	if !foundTurn2 {
		t.Fatal("did not locate turn 2 window in memoryWindowSources")
	}

	// A13: Same-session history context filters prior batch via raw_input_json AND fallback.
	priorMsg := MemoryMessage{
		Origin:    MemoryAgentOriginHook,
		SessionID: "sess-ctx",
		Turns: []MemoryTurn{{
			CreatedAt: "2026-12-16T10:00:00+08:00",
			UserInput: "Prior turn",
			Execution: []MemoryExecutionItem{
				{Type: "read", Paths: []string{"PRIOR_RAW_ONLY_FILE.go"}},
				{Type: "search", Queries: []string{"PRIOR_RAW_ONLY_QUERY"}},
				{Type: "edit", Path: "PRIOR_FACTS_EDIT.go", Added: intPtr(5), Removed: intPtr(1)},
			},
			AgentResponse: "Prior done.",
		}},
	}
	rawInputBytes, _ := json.Marshal(storedRawInput{MemoryMessage: priorMsg, VectorSize: 8})
	stubEngine := &fakeSessionContextDocEngine{
		chunks: []map[string]interface{}{
			{
				"message_id":     int64(101),
				"content":        renderTranscript(priorMsg.Turns),
				"valid_at":       "2026-12-16 10:00:00",
				"raw_input_json": string(rawInputBytes),
			},
			{
				// Second prior row without raw_input_json exercises fallback filter.
				"message_id": int64(100),
				"content":    "Conversation time: 2026-12-16T09:55:00+08:00\nUser Input: Older\nUser Attachments: count=1, FALLBACK_RAW_ATT.png\nExecution:\n- [search] FALLBACK_RAW_SEARCH\n- [test] failed (exit 1): go test | error: FALLBACK_FACTS_ERR\nAgent Response: Older done.",
				"valid_at":   "2026-12-16 09:55:00",
			},
		},
	}
	svc := &MemoryMessageService{memories: &MemoryService{docEngine: stubEngine}}
	mem := &CreateMemoryResponse{Memory: entity.Memory{ID: "m1", TenantID: "t1"}}
	curMsg := MemoryMessage{
		Origin:    MemoryAgentOriginHook,
		SessionID: "sess-ctx",
		CreatedAt: "2026-12-16T10:05:00+08:00",
		Turns:     []MemoryTurn{{CreatedAt: "2026-12-16T10:05:00+08:00", UserInput: "Current", AgentResponse: "Now"}},
	}
	hist := svc.memorySessionContext(context.Background(), mem, curMsg, 102)
	if !strings.Contains(hist, "PRIOR_FACTS_EDIT.go") || !strings.Contains(hist, "FALLBACK_FACTS_ERR") {
		t.Fatalf("session history missing Facts-eligible evidence:\n%s", hist)
	}
	for _, forbidden := range []string{"PRIOR_RAW_ONLY_FILE.go", "PRIOR_RAW_ONLY_QUERY", "FALLBACK_RAW_ATT.png", "FALLBACK_RAW_SEARCH"} {
		if strings.Contains(hist, forbidden) {
			t.Fatalf("session history leaked raw-only token %q:\n%s", forbidden, hist)
		}
	}

	// A13: storeSessionTopics sends filtered transcript (without raw-only read/search tokens).
	var topicPromptSent string
	topicSvc := &MemoryMessageService{
		memories: &MemoryService{},
		consolidationChat: func(_ context.Context, _ *CreateMemoryResponse, _, userPrompt string) (string, error) {
			topicPromptSent = userPrompt
			return `{"headline":"Fix timezone","topics":["Fixed memory_search.go"]}`, nil
		},
		saveMessages: func(_ context.Context, _ *CreateMemoryResponse, _ []map[string]any) error { return nil },
	}
	factsMem := &CreateMemoryResponse{
		Memory:     entity.Memory{ID: "m1", TenantID: "t1"},
		MemoryType: []string{"raw", "memory_facts"},
	}
	topicSvc.storeSessionTopics(context.Background(), factsMem, priorMsg, &entity.MemoryTask{TaskID: "t1", MemoryID: "m1", SourceID: 101})
	if !strings.Contains(topicPromptSent, "PRIOR_FACTS_EDIT.go") {
		t.Fatalf("topic prompt missing durable edit evidence:\n%s", topicPromptSent)
	}
	if strings.Contains(topicPromptSent, "PRIOR_RAW_ONLY_FILE.go") || strings.Contains(topicPromptSent, "PRIOR_RAW_ONLY_QUERY") {
		t.Fatalf("topic prompt leaked raw-only execution tokens:\n%s", topicPromptSent)
	}
}

type fakeSessionContextDocEngine struct {
	engine.DocEngine
	chunks []map[string]interface{}
}

func (f *fakeSessionContextDocEngine) GetType() string { return "elasticsearch" }

func (f *fakeSessionContextDocEngine) Search(_ context.Context, _ *types.SearchRequest) (*types.SearchResult, error) {
	return &types.SearchResult{Chunks: f.chunks, Total: int64(len(f.chunks))}, nil
}
