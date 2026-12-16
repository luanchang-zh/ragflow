package service

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
)

type agentMemoryTestDocEngine struct {
	memoryMessageDocEngine
	engineType string
	searchReqs []*enginetypes.SearchRequest
	searchFn   func(ctx context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error)
	getChunkFn func(ctx context.Context, indexName, chunkID string, datasetIDs []string) (interface{}, error)
}

func (e *agentMemoryTestDocEngine) GetType() string {
	if e.engineType != "" {
		return e.engineType
	}
	return string(engine.EngineElasticsearch)
}

func (e *agentMemoryTestDocEngine) Search(ctx context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
	e.searchReqs = append(e.searchReqs, req)
	if e.searchFn != nil {
		return e.searchFn(ctx, req)
	}
	return &enginetypes.SearchResult{}, nil
}

func (e *agentMemoryTestDocEngine) GetChunk(ctx context.Context, indexName, chunkID string, datasetIDs []string) (interface{}, error) {
	if e.getChunkFn != nil {
		return e.getChunkFn(ctx, indexName, chunkID, datasetIDs)
	}
	return nil, enginetypes.ErrDocumentNotFound
}

func seedAgentTestMemory(t *testing.T, id, tenantID string, memType int64) {
	t.Helper()
	if err := dao.DB.Create(&entity.Memory{
		ID:          id,
		Name:        "Agent Memory " + id,
		TenantID:    tenantID,
		UserID:      tenantID,
		MemoryType:  memType,
		StorageType: "table",
		EmbdID:      "embd-1",
		LLMID:       "llm-1",
		Permissions: string(entity.TenantPermissionMe),
		MemorySize:  MemorySizeLimit,
	}).Error; err != nil {
		t.Fatalf("seed memory %s: %v", id, err)
	}
}

func TestDecodeMemoryAgentSearchRequestStrictValidation(t *testing.T) {
	// Valid defaults.
	req, err := DecodeMemoryAgentSearchRequest([]byte(`{}`), true)
	if err != nil {
		t.Fatalf("empty object failed: %v", err)
	}
	if req.Scope != MemoryAgentScopeFacts || req.Limit != 10 || req.PreviewChars != 500 || req.Query != "" || req.FactOptions != nil {
		t.Fatalf("defaults = %+v", req)
	}

	// Valid non-empty facts query preserving explicit 0 in fact_options.
	req, err = DecodeMemoryAgentSearchRequest([]byte(`{"scope":"facts","query":"hello","limit":5,"preview_chars":40,"fact_options":{"similarity_threshold":0,"keywords_similarity_weight":0}}`), true)
	if err != nil {
		t.Fatalf("explicit zero fact_options failed: %v", err)
	}
	if req.FactOptions == nil || req.FactOptions.SimilarityThreshold == nil || *req.FactOptions.SimilarityThreshold != 0 ||
		req.FactOptions.KeywordsSimilarityWeight == nil || *req.FactOptions.KeywordsSimilarityWeight != 0 {
		t.Fatalf("explicit zero not preserved: %+v", req.FactOptions)
	}

	// Raw + fact_options returns canonical INVALID_ARGUMENT.
	_, err = DecodeMemoryAgentSearchRequest([]byte(`{"scope":"raw","query":"SearchFacts","fact_options":{"similarity_threshold":0.2}}`), true)
	if err == nil || err.Code != MemoryAgentErrInvalidArgument || err.Retryable {
		t.Fatalf("raw + fact_options err = %+v, want INVALID_ARGUMENT", err)
	}

	// Invalid cases (HTTP allowFactOptions=true).
	invalidBodies := []string{
		``,
		`[]`,
		`null`,
		`{"scope":"wiki"}`,
		`{"scope":123}`,
		`{"scope":null}`,
		`{"query":123}`,
		`{"limit":0}`,
		`{"limit":101}`,
		`{"limit":1.5}`,
		`{"limit":"10"}`,
		`{"limit":null}`,
		`{"preview_chars":0}`,
		`{"preview_chars":-5}`,
		`{"preview_chars":2.5}`,
		`{"unknown_field":1}`,
		`{"scope":"raw"} {"trailing":true}`,
		`{"scope":"facts","fact_options":{"similarity_threshold":0.2}}`,
		`{"scope":"facts","query":"   ","fact_options":{"similarity_threshold":0.2}}`,
		`{"scope":"facts","query":"hi","fact_options":null}`,
		`{"scope":"facts","query":"hi","fact_options":{"similarity_threshold":-0.1}}`,
		`{"scope":"facts","query":"hi","fact_options":{"keywords_similarity_weight":1.1}}`,
		`{"scope":"facts","query":"hi","fact_options":{"extra":0.5}}`,
	}
	for _, body := range invalidBodies {
		_, decErr := DecodeMemoryAgentSearchRequest([]byte(body), true)
		if decErr == nil || decErr.Code != MemoryAgentErrInvalidArgument || decErr.Retryable {
			t.Fatalf("body=%q -> err=%+v, want INVALID_ARGUMENT", body, decErr)
		}
		for _, r := range decErr.Message {
			if unicode.Is(unicode.Han, r) {
				t.Fatalf("error message contains non-English CJK for body=%q: %q", body, decErr.Message)
			}
		}
	}

	// MCP mode rejects fact_options as unknown even for non-empty facts query.
	_, err = DecodeMemoryAgentSearchRequest([]byte(`{"scope":"facts","query":"hi","fact_options":{"similarity_threshold":0.2}}`), false)
	if err == nil || err.Code != MemoryAgentErrInvalidArgument {
		t.Fatalf("MCP fact_options err = %+v, want INVALID_ARGUMENT", err)
	}
}

func TestSearchAgentRawEmptyQueryOrderingFilteringAndFormat(t *testing.T) {
	setupMemoryMessageTestDB(t)
	seedAgentTestMemory(t, "mem-raw", "user-1", int64(dao.MemoryTypeRaw))

	docEngine := &agentMemoryTestDocEngine{
		searchFn: func(_ context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
			if len(req.MatchExprs) != 0 {
				t.Fatalf("empty raw query must not build MatchExprs, got %#v", req.MatchExprs)
			}
			if !reflect.DeepEqual(req.Filter["message_type"], []string{"raw"}) {
				t.Fatalf("message_type filter = %#v, want [raw]", req.Filter["message_type"])
			}
			if !slices.Contains(req.SelectFields, "origin") {
				t.Fatalf("ES select fields missing origin: %v", req.SelectFields)
			}
			return &enginetypes.SearchResult{
				Total: 6,
				Chunks: []map[string]interface{}{
					// Same timestamp as 10002, lower numeric ID -> must come AFTER 10002.
					{
						"message_id":   9,
						"message_type": "raw",
						"memory_id":    "mem-raw",
						"origin":       "hook",
						"content":      "Conversation time: 2026-12-15 10:03:00\nUser Input: hello\nAgent Response: world",
						"valid_at":     "2026-12-15 10:03:00",
						"invalid_at":   nil,
						"status":       true,
					},
					// Same timestamp as 9, higher numeric ID (10 > 9 numerically, even though "10" < "9" lexicographically!).
					{
						"message_id":   "10",
						"message_type": "raw",
						"memory_id":    "mem-raw",
						"origin":       "agent",
						"content":      "你好世界这是一个按Unicode码点截断的测试文本",
						"valid_at":     "2026-12-15 10:03:00",
						"invalid_at":   nil,
						"status":       true,
					},
					// Newer timestamp with explicit timezone offset preserved; invalid origin falls back to unknown.
					{
						"message_id":   2,
						"message_type": "raw",
						"memory_id":    "mem-raw",
						"origin":       "legacy_import",
						"content":      "User Input: should NOT infer hook from content",
						"valid_at":     "2026-12-15T12:00:00+02:00",
						"invalid_at":   nil,
						"status":       true,
					},
					// Derived transcript row -> must be excluded.
					{
						"message_id":   99,
						"message_type": memoryTranscriptMessageType,
						"memory_id":    "mem-raw",
						"content":      "derived chunk",
						"valid_at":     "2026-12-16 00:00:00",
						"status":       true,
					},
					// Forgotten row -> must be excluded.
					{
						"message_id":   100,
						"message_type": "raw",
						"memory_id":    "mem-raw",
						"content":      "forgotten",
						"valid_at":     "2026-12-16 00:00:00",
						"forget_at":    "2026-12-16 01:00:00",
						"status":       true,
					},
					// Disabled row -> must be excluded.
					{
						"message_id":   101,
						"message_type": "raw",
						"memory_id":    "mem-raw",
						"content":      "disabled",
						"valid_at":     "2026-12-16 00:00:00",
						"status":       false,
					},
				},
			}, nil
		},
	}

	svc := &MemoryService{memoryDAO: dao.NewMemoryDAO(), db: dao.DB, docEngine: docEngine}
	ctx := serviceTestContext(t, "user-1", "user-1")

	resp, agentErr := svc.SearchAgentMemory(ctx, "mem-raw", &MemoryAgentSearchRequest{
		Scope:        MemoryAgentScopeRaw,
		Query:        "   ",
		Limit:        10,
		PreviewChars: 10,
	})
	if agentErr != nil {
		t.Fatalf("SearchAgentMemory error: %+v", agentErr)
	}
	if len(resp.Results) != 3 {
		t.Fatalf("results len = %d, want 3; results=%+v", len(resp.Results), resp.Results)
	}

	// Verify real instant order: check offset-less 2026-12-15 10:03:00 in time.Local vs 2026-12-15T12:00:00+02:00.
	tLocal, _ := time.ParseInLocation(memoryTimeLayout, "2026-12-15 10:03:00", time.Local)
	tPlus2, _ := time.Parse(time.RFC3339, "2026-12-15T12:00:00+02:00")
	var wantOrder []string
	if tPlus2.After(tLocal) {
		wantOrder = []string{"2", "10", "9"}
	} else {
		wantOrder = []string{"10", "9", "2"}
	}
	gotOrder := []string{resp.Results[0].ID, resp.Results[1].ID, resp.Results[2].ID}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("order = %v, want %v", gotOrder, wantOrder)
	}

	byID := map[string]MemoryAgentSearchItem{}
	for _, item := range resp.Results {
		byID[item.ID] = item
	}
	if byID["2"].Origin != MemoryAgentOriginUnknown {
		t.Fatalf("invalid origin = %q, want unknown (must never infer hook)", byID["2"].Origin)
	}
	if byID["2"].ValidAt != "2026-12-15T12:00:00+02:00" {
		t.Fatalf("explicit offset not preserved: %q", byID["2"].ValidAt)
	}
	if byID["10"].Origin != MemoryAgentOriginAgent || byID["10"].Content != "你好世界这是一个按U" || !byID["10"].Truncated {
		t.Fatalf("unicode rune truncation = %+v", byID["10"])
	}
	if !strings.HasPrefix(byID["9"].ValidAt, "2026-12-15T10:03:00") || len(byID["9"].ValidAt) <= len("2026-12-15T10:03:00") {
		t.Fatalf("local timestamp missing RFC3339 offset: %q", byID["9"].ValidAt)
	}
	if byID["9"].InvalidAt != nil {
		t.Fatalf("invalid_at = %v, want nil", byID["9"].InvalidAt)
	}

	// Verify JSON serialization omits fact/observation fields and includes invalid_at: null.
	rawJSON, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawJSON), `"source_ids"`) || strings.Contains(string(rawJSON), `"sources"`) {
		t.Fatalf("raw JSON must not include source_ids/sources: %s", rawJSON)
	}
	if !strings.Contains(string(rawJSON), `"invalid_at":null`) {
		t.Fatalf("raw JSON missing invalid_at:null: %s", rawJSON)
	}
}

func TestSearchAgentRawKeywordQueryUsesNoEmbeddingAndBuildsContiguousPreview(t *testing.T) {
	setupMemoryMessageTestDB(t)
	seedAgentTestMemory(t, "mem-kw", "user-1", int64(dao.MemoryTypeRaw))

	docEngine := &agentMemoryTestDocEngine{
		searchFn: func(_ context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
			if len(req.MatchExprs) != 1 {
				t.Fatalf("keyword raw query must emit exactly 1 MatchTextExpr, got %d: %#v", len(req.MatchExprs), req.MatchExprs)
			}
			matchText, ok := req.MatchExprs[0].(*enginetypes.MatchTextExpr)
			if !ok {
				t.Fatalf("MatchExprs[0] = %T, want *MatchTextExpr (no MatchDenseExpr/FusionExpr)", req.MatchExprs[0])
			}
			if !strings.Contains(matchText.MatchingText, "OR") {
				t.Fatalf("multi-term raw query should use OR, got %q", matchText.MatchingText)
			}
			return &enginetypes.SearchResult{
				Total: 4,
				Chunks: []map[string]interface{}{
					// Score tie (5.0) with 20 -> 20 has newer valid_at so 20 wins.
					{
						"message_id":   10,
						"message_type": "raw",
						"memory_id":    "mem-kw",
						"content":      "0123456789abcdefghijSearchFactsXYZ",
						"valid_at":     "2026-12-15 09:00:00",
						"status":       true,
						"_score":       5.0,
					},
					{
						"message_id":   20,
						"message_type": "raw",
						"memory_id":    "mem-kw",
						"content":      "prefix text before SearchFacts and trailing text after",
						"valid_at":     "2026-12-15 10:00:00",
						"status":       true,
						"_score":       5.0,
					},
					// Duplicate batch ID 20 -> must occupy only ONE result slot.
					{
						"message_id":   20,
						"message_type": "raw",
						"memory_id":    "mem-kw",
						"content":      "duplicate row",
						"valid_at":     "2026-12-15 10:00:00",
						"status":       true,
						"_score":       4.0,
					},
					// Higher score (9.0) -> must be first despite older timestamp.
					{
						"message_id":   5,
						"message_type": "raw",
						"memory_id":    "mem-kw",
						"content":      "alpha beta SearchFacts gamma",
						"valid_at":     "2026-12-14 08:00:00",
						"status":       true,
						"_score":       9.0,
					},
				},
			}, nil
		},
	}

	svc := &MemoryService{memoryDAO: dao.NewMemoryDAO(), db: dao.DB, docEngine: docEngine}
	ctx := serviceTestContext(t, "user-1", "user-1")

	resp, agentErr := svc.SearchAgentMemory(ctx, "mem-kw", &MemoryAgentSearchRequest{
		Scope:        MemoryAgentScopeRaw,
		Query:        "SearchFacts error",
		Limit:        10,
		PreviewChars: 20,
	})
	if agentErr != nil {
		t.Fatalf("keyword raw search failed: %+v", agentErr)
	}
	gotIDs := make([]string, 0, len(resp.Results))
	for _, r := range resp.Results {
		gotIDs = append(gotIDs, r.ID)
	}
	if !reflect.DeepEqual(gotIDs, []string{"5", "20", "10"}) {
		t.Fatalf("ranked IDs = %v, want [5 20 10]", gotIDs)
	}
	// Check end-of-text backfill on ID 10: total 34 runes, SearchFacts at 20..31, budget 20 -> last 20 runes!
	if got := resp.Results[2].Content; got != "efghijSearchFactsXYZ" || !resp.Results[2].Truncated {
		t.Fatalf("end backfill preview = %q (truncated=%v), want efghijSearchFactsXYZ", got, resp.Results[2].Truncated)
	}
	if strings.Contains(resp.Results[2].Content, "...") || strings.Contains(resp.Results[2].Content, "…") {
		t.Fatalf("preview must not add ellipsis: %q", resp.Results[2].Content)
	}
}

func TestBuildMemoryAgentPreviewRules(t *testing.T) {
	// Match longer than budget starts right at the match position.
	content := "prefix-SuperLongIdentifierNameHere-suffix"
	preview, truncated := buildMemoryAgentPreview(content, "SuperLongIdentifierNameHere", 10)
	if !truncated || preview != "SuperLongI" {
		t.Fatalf("over-budget match = (%q, %v), want (SuperLongI, true)", preview, truncated)
	}

	// Hit near end backfills backward to full budget.
	preview, truncated = buildMemoryAgentPreview("0123456789tail", "tail", 8)
	if !truncated || preview != "6789tail" {
		t.Fatalf("end backfill = (%q, %v), want (6789tail, true)", preview, truncated)
	}

	// No match falls back to start.
	preview, truncated = buildMemoryAgentPreview("abcdefghijkl", "missing", 5)
	if !truncated || preview != "abcde" {
		t.Fatalf("fallback start = (%q, %v), want (abcde, true)", preview, truncated)
	}

	// Content within budget is not truncated.
	preview, truncated = buildMemoryAgentPreview("short", "short", 10)
	if truncated || preview != "short" {
		t.Fatalf("within budget = (%q, %v), want (short, false)", preview, truncated)
	}
}

func TestSearchAgentFactsDisabledAndObservationEvidenceAdaptation(t *testing.T) {
	setupMemoryMessageTestDB(t)
	seedAgentTestMemory(t, "mem-raw-only", "user-1", int64(dao.MemoryTypeRaw))
	seedAgentTestMemory(t, "mem-facts-on", "user-1", int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts))

	docEngine := &agentMemoryTestDocEngine{
		searchFn: func(_ context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
			// Batch hydration by message_id (for Observation meta and supporting Facts).
			if ids, ok := req.Filter["message_id"]; ok {
				_ = ids
				return &enginetypes.SearchResult{
					Total: 4,
					Chunks: []map[string]interface{}{
						{
							"message_id":   10021,
							"message_type": memoryObservationType,
							"memory_id":    "mem-facts-on",
							"status":       true,
							"meta":         encodeMemoryRowMeta(memoryRowMeta{SourceMessageIDs: []int64{10012, 10015, 10012, 10099}}),
						},
						{
							"message_id":   10012,
							"message_type": "memory_facts",
							"memory_id":    "mem-facts-on",
							"source_id":    10001,
							"invalid_at":   nil,
							"status":       true,
						},
						{
							// Different Fact pointing to the SAME Raw 10001 -> must retain BOTH pairs!
							"message_id":   10015,
							"message_type": "memory_facts",
							"memory_id":    "mem-facts-on",
							"source_id":    10001,
							"invalid_at":   "2026-12-16 00:00:00",
							"status":       true,
						},
						{
							// Incomplete Fact (source_id=0) -> omitted from Observation sources!
							"message_id":   10099,
							"message_type": "memory_facts",
							"memory_id":    "mem-facts-on",
							"source_id":    0,
							"status":       true,
						},
					},
				}, nil
			}
			// Main empty-query SearchFacts call.
			return &enginetypes.SearchResult{
				Total: 2,
				Chunks: []map[string]interface{}{
					{
						"message_id":   10012,
						"message_type": "memory_facts",
						"memory_id":    "mem-facts-on",
						"source_id":    0, // missing source -> empty array [], never fabricated
						"content":      "A long fact content for preview testing",
						"valid_at":     "2026-12-15 10:03:00",
						"invalid_at":   nil,
						"status":       true,
					},
					{
						"message_id":   10021,
						"message_type": memoryObservationType,
						"memory_id":    "mem-facts-on",
						"content":      "Consolidated observation summary",
						"valid_at":     "2026-12-15 10:05:00",
						"invalid_at":   nil,
						"status":       true,
					},
				},
			}, nil
		},
	}

	svc := &MemoryService{memoryDAO: dao.NewMemoryDAO(), db: dao.DB, docEngine: docEngine}
	ctx := serviceTestContext(t, "user-1", "user-1")

	// Facts disabled -> PIPELINE_DISABLED on default scope and explicit scope=facts.
	for _, scope := range []string{"", MemoryAgentScopeFacts} {
		_, agentErr := svc.SearchAgentMemory(ctx, "mem-raw-only", &MemoryAgentSearchRequest{Scope: scope})
		if agentErr == nil || agentErr.Code != MemoryAgentErrPipelineDisabled {
			t.Fatalf("facts disabled scope=%q err=%+v, want PIPELINE_DISABLED", scope, agentErr)
		}
	}

	// Facts enabled -> returns adapted Observation (with 2 distinct pairs for same Raw, incomplete omitted) and Fact (with empty source_ids []).
	resp, agentErr := svc.SearchAgentMemory(ctx, "mem-facts-on", &MemoryAgentSearchRequest{
		Scope:        MemoryAgentScopeFacts,
		Limit:        10,
		PreviewChars: 12,
	})
	if agentErr != nil {
		t.Fatalf("facts search error: %+v", agentErr)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("results len = %d, want 2", len(resp.Results))
	}
	obs := resp.Results[0]
	if obs.ID != "10021" || obs.Type != MemoryAgentRecordTypeObservation || !obs.Truncated || len([]rune(obs.Content)) != 12 {
		t.Fatalf("obs = %+v", obs)
	}
	if len(obs.Sources) != 2 || obs.Sources[0].FactID != "10012" || obs.Sources[0].RawID != "10001" ||
		obs.Sources[1].FactID != "10015" || obs.Sources[1].RawID != "10001" || obs.Sources[1].InvalidAt == nil {
		t.Fatalf("obs.Sources = %+v, want two pairs for raw 10001 with incomplete 10099 omitted", obs.Sources)
	}
	fact := resp.Results[1]
	if fact.ID != "10012" || fact.Type != MemoryAgentRecordTypeFact || len(fact.SourceIDs) != 0 {
		t.Fatalf("fact = %+v, want empty source_ids", fact)
	}
	rawJSON, _ := json.Marshal(fact)
	if !strings.Contains(string(rawJSON), `"source_ids":[]`) {
		t.Fatalf("fact JSON must encode empty source_ids as []: %s", rawJSON)
	}
}

func TestBreakExactScoreTiesDeterministicallyPreservesRecallOrder(t *testing.T) {
	rows := []map[string]interface{}{
		{"message_id": 1, "valid_at": "2026-12-10 10:00:00", "score": 0.9},
		// Tie run at 0.5: 10 (newer) should sort before 20 (older), and same-time higher ID wins.
		{"message_id": 5, "valid_at": "2026-12-12 10:00:00", "score": 0.5},
		{"message_id": 12, "valid_at": "2026-12-12 10:00:00", "score": 0.5},
		{"message_id": 3, "valid_at": "2026-12-13 10:00:00", "score": 0.5},
		// Higher score placed later by channel interleaving MUST stay in place!
		{"message_id": 2, "valid_at": "2026-12-09 10:00:00", "score": 0.8},
	}
	breakExactScoreTiesDeterministically(rows)
	got := []int{
		rows[0]["message_id"].(int),
		rows[1]["message_id"].(int),
		rows[2]["message_id"].(int),
		rows[3]["message_id"].(int),
		rows[4]["message_id"].(int),
	}
	if !reflect.DeepEqual(got, []int{1, 3, 12, 5, 2}) {
		t.Fatalf("tie-broken order = %v, want [1 3 12 5 2]", got)
	}
}

func TestGetAgentMemoryMessageVisibilityAuthAndOriginFallback(t *testing.T) {
	setupMemoryMessageTestDB(t)
	seedAgentTestMemory(t, "mem-disabled", "user-1", int64(dao.MemoryTypeRaw))
	seedAgentTestMemory(t, "mem-other", "user-2", int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts))

	chunks := map[string]map[string]interface{}{
		"mem-disabled_10001": {
			"message_id":   10001,
			"message_type": "raw",
			"memory_id":    "mem-disabled",
			"content":      "Conversation time: 2026-12-15 10:03:00\nUser Input: exact words\nAgent Response: verbatim",
			"valid_at":     "2026-12-15 10:03:00",
			"invalid_at":   nil,
			"status":       true,
		},
		"mem-disabled_10012": {
			"message_id":   10012,
			"message_type": "memory_facts",
			"memory_id":    "mem-disabled",
			"source_id":    10001,
			"content":      "A fact in a facts-disabled memory",
			"valid_at":     "2026-12-15 10:03:00",
			"status":       true,
		},
		"mem-disabled_10050": {
			"message_id":   10050,
			"message_type": "raw",
			"memory_id":    "mem-disabled",
			"content":      "forgotten raw",
			"valid_at":     "2026-12-15 10:03:00",
			"forget_at":    "2026-12-15 11:00:00",
			"status":       true,
		},
		"mem-disabled_10051": {
			"message_id":   10051,
			"message_type": memoryTranscriptMessageType,
			"memory_id":    "mem-disabled",
			"content":      "derived transcript",
			"valid_at":     "2026-12-15 10:03:00",
			"status":       true,
		},
	}

	docEngine := &agentMemoryTestDocEngine{
		engineType: string(engine.EngineInfinity),
		getChunkFn: func(_ context.Context, _, chunkID string, _ []string) (interface{}, error) {
			if row, ok := chunks[chunkID]; ok {
				return row, nil
			}
			return nil, enginetypes.ErrDocumentNotFound
		},
	}

	svc := &MemoryService{memoryDAO: dao.NewMemoryDAO(), db: dao.DB, docEngine: docEngine}
	ctx := serviceTestContext(t, "user-1", "user-1")

	// Visible Raw succeeds even when Facts is disabled; missing origin falls back to unknown.
	rec, agentErr := svc.GetAgentMemoryMessage(ctx, "mem-disabled", "10001")
	if agentErr != nil {
		t.Fatalf("get raw error: %+v", agentErr)
	}
	if rec.ID != "10001" || rec.Type != MemoryAgentRecordTypeRaw || rec.Origin != MemoryAgentOriginUnknown {
		t.Fatalf("rec = %+v", rec)
	}
	if !strings.Contains(rec.Content, "User Input: exact words\nAgent Response: verbatim") {
		t.Fatalf("raw content not verbatim: %q", rec.Content)
	}
	rawJSON, _ := json.Marshal(rec)
	if strings.Contains(string(rawJSON), `"truncated"`) {
		t.Fatalf("memory_get must not emit truncated: %s", rawJSON)
	}

	// Visible Fact when Facts disabled -> PIPELINE_DISABLED.
	_, agentErr = svc.GetAgentMemoryMessage(ctx, "mem-disabled", "10012")
	if agentErr == nil || agentErr.Code != MemoryAgentErrPipelineDisabled {
		t.Fatalf("fact when disabled err = %+v, want PIPELINE_DISABLED", agentErr)
	}

	// Forgotten, derived, unauthorized memory, missing, and invalid ID -> unified NOT_FOUND.
	for _, tc := range []struct{ memID, msgID string }{
		{"mem-disabled", "10050"},
		{"mem-disabled", "10051"},
		{"mem-disabled", "99999"},
		{"mem-disabled", "not-an-int"},
		{"mem-disabled", "-5"},
		{"mem-other", "10001"},
		{"mem-missing", "10001"},
	} {
		_, err := svc.GetAgentMemoryMessage(ctx, tc.memID, tc.msgID)
		if err == nil || err.Code != MemoryAgentErrNotFound {
			t.Fatalf("GetAgentMemoryMessage(%q, %q) err = %+v, want NOT_FOUND", tc.memID, tc.msgID, err)
		}
	}

	// Verify non-ES engine (Infinity) does NOT request origin column in SelectFields,
	// and legacy memoryMessageSelectFields does NOT include origin.
	if slices.Contains(memoryAgentRawSelectFields(docEngine), "origin") {
		t.Fatal("Infinity engine must not select origin column")
	}
	if slices.Contains(memoryMessageSelectFields(), "origin") {
		t.Fatal("legacy memoryMessageSelectFields must not add origin")
	}
}

func TestCheckMemoryAgentResponseSizeEnforces16MiBDefault(t *testing.T) {
	if DefaultMemoryAgentMaxResponseBytes != 16<<20 {
		t.Fatalf("DefaultMemoryAgentMaxResponseBytes = %d, want %d", DefaultMemoryAgentMaxResponseBytes, 16<<20)
	}
	if err := CheckMemoryAgentResponseSize(make([]byte, 100), 100); err != nil {
		t.Fatalf("exact boundary should pass, got %+v", err)
	}
	err := CheckMemoryAgentResponseSize(make([]byte, 101), 100)
	if err == nil || err.Code != MemoryAgentErrPayloadTooLarge || err.Retryable {
		t.Fatalf("over-limit err = %+v, want PAYLOAD_TOO_LARGE retryable=false", err)
	}
}

func TestSearchAgentFactsHandlesPyFloat64FromSearchFacts(t *testing.T) {
	setupMemoryMessageTestDB(t)
	seedAgentTestMemory(t, "mem-pyfloat", "user-1", int64(dao.MemoryTypeRaw|dao.MemoryTypeFacts))

	// Simulate ES/OpenSearch decoding JSON numbers as float64, which SearchFacts
	// converts into common.PyFloat64 via common.ConvertFloatsToPyFormat.
	docEngine := &agentMemoryTestDocEngine{
		searchFn: func(_ context.Context, req *enginetypes.SearchRequest) (*enginetypes.SearchResult, error) {
			if _, ok := req.Filter["message_id"]; ok {
				return &enginetypes.SearchResult{
					Total: 2,
					Chunks: []map[string]interface{}{
						{
							"message_id":   float64(1000021),
							"message_type": memoryObservationType,
							"memory_id":    "mem-pyfloat",
							"status":       float64(1),
							"meta":         encodeMemoryRowMeta(memoryRowMeta{SourceMessageIDs: []int64{1000012}}),
						},
						{
							"message_id":   float64(1000012),
							"message_type": "memory_facts",
							"memory_id":    "mem-pyfloat",
							"source_id":    float64(1000001),
							"status":       float64(1),
						},
					},
				}, nil
			}
			return &enginetypes.SearchResult{
				Total: 2,
				Chunks: []map[string]interface{}{
					{
						"message_id":   float64(1000012),
						"message_type": "memory_facts",
						"memory_id":    "mem-pyfloat",
						"source_id":    float64(1000001),
						"content":      "Fact with float64 IDs >= 1e6",
						"valid_at":     "2026-12-15 10:03:00",
						"invalid_at":   nil,
						"status":       float64(1),
					},
					{
						"message_id":   float64(1000021),
						"message_type": memoryObservationType,
						"memory_id":    "mem-pyfloat",
						"content":      "Observation with float64 ID >= 1e6",
						"valid_at":     "2026-12-15 10:03:00",
						"invalid_at":   nil,
						"status":       float64(1),
					},
				},
			}, nil
		},
	}

	svc := &MemoryService{memoryDAO: dao.NewMemoryDAO(), db: dao.DB, docEngine: docEngine}
	ctx := serviceTestContext(t, "user-1", "user-1")

	resp, agentErr := svc.SearchAgentMemory(ctx, "mem-pyfloat", &MemoryAgentSearchRequest{
		Scope: MemoryAgentScopeFacts,
		Limit: 10,
	})
	if agentErr != nil {
		t.Fatalf("SearchAgentMemory error: %+v", agentErr)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("results len = %d, want 2", len(resp.Results))
	}
	// Same valid_at -> numeric ID 1000021 must sort ahead of 1000012 without scientific notation.
	obs := resp.Results[0]
	if obs.ID != "1000021" || obs.Type != MemoryAgentRecordTypeObservation {
		t.Fatalf("obs = %+v, want ID 1000021", obs)
	}
	if len(obs.Sources) != 1 || obs.Sources[0].FactID != "1000012" || obs.Sources[0].RawID != "1000001" {
		t.Fatalf("obs.Sources = %+v, want hydrated pair (1000012, 1000001)", obs.Sources)
	}
	fact := resp.Results[1]
	if fact.ID != "1000012" || !reflect.DeepEqual(fact.SourceIDs, []string{"1000001"}) {
		t.Fatalf("fact = %+v, want ID 1000012 with source_ids [1000001]", fact)
	}

	// Verify exact-score tie-breaking works on common.PyFloat64 scores and message_ids.
	tiedRows := []map[string]interface{}{
		{"message_id": common.PyFloat64(1000005), "valid_at": "2026-12-15 10:00:00", "score": common.PyFloat64(0.5)},
		{"message_id": common.PyFloat64(1000012), "valid_at": "2026-12-15 10:00:00", "score": common.PyFloat64(0.5)},
		{"message_id": common.PyFloat64(1000003), "valid_at": "2026-12-15 11:00:00", "score": common.PyFloat64(0.5)},
	}
	breakExactScoreTiesDeterministically(tiedRows)
	gotOrder := []string{
		memoryAgentRowIDString(tiedRows[0], -1),
		memoryAgentRowIDString(tiedRows[1], -1),
		memoryAgentRowIDString(tiedRows[2], -1),
	}
	if !reflect.DeepEqual(gotOrder, []string{"1000003", "1000012", "1000005"}) {
		t.Fatalf("PyFloat64 tie-broken order = %v, want [1000003 1000012 1000005]", gotOrder)
	}

	// Verify PyFloat64 epoch millis timestamp parsing.
	if formatted, ok := formatMemoryAgentTimestamp(common.PyFloat64(1765764180000)); !ok || formatted == "" {
		t.Fatalf("PyFloat64 epoch millis parse failed: formatted=%q ok=%v", formatted, ok)
	}
}
