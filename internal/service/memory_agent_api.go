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

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	"ragflow/internal/tokenizer"
)

const (
	// DefaultMemoryAgentMaxResponseBytes is the centralized 16 MiB cap applied
	// to serialized UTF-8 HTTP and MCP Memory Agent responses.
	DefaultMemoryAgentMaxResponseBytes = 16 << 20

	MemoryAgentScopeFacts = "facts"
	MemoryAgentScopeRaw   = "raw"

	MemoryAgentRecordTypeRaw         = "raw"
	MemoryAgentRecordTypeFact        = "fact"
	MemoryAgentRecordTypeObservation = "observation"

	MemoryAgentOriginHook    = "hook"
	MemoryAgentOriginAgent   = "agent"
	MemoryAgentOriginUnknown = "unknown"

	MemoryAgentDefaultLimit        = 10
	MemoryAgentMaxLimit            = 100
	MemoryAgentDefaultPreviewChars = 500

	MemoryAgentErrInvalidArgument  = "INVALID_ARGUMENT"
	MemoryAgentErrNotFound         = "NOT_FOUND"
	MemoryAgentErrAccessDenied     = "ACCESS_DENIED"
	MemoryAgentErrPipelineDisabled = "PIPELINE_DISABLED"
	MemoryAgentErrScopeUnavailable = "SCOPE_UNAVAILABLE"
	MemoryAgentErrPayloadTooLarge  = "PAYLOAD_TOO_LARGE"
	MemoryAgentErrUnavailable      = "UNAVAILABLE"

	memoryAgentRFC3339NumericLayout = "2006-01-02T15:04:05-07:00"
)

// MemoryAgentErrorBody is the shared business error object returned by HTTP
// (`data.error`), MCP (`structuredContent.error`), and CLI stdout.
type MemoryAgentErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// MemoryAgentErrorEnvelope wraps a MemoryAgentErrorBody under the `error` key.
type MemoryAgentErrorEnvelope struct {
	Error MemoryAgentErrorBody `json:"error"`
}

// MemoryAgentError carries a structured Agent Memory error across service,
// HTTP handler, and MCP tool boundaries.
type MemoryAgentError struct {
	Code        string
	Message     string
	HTTPMessage string
	Retryable   bool
}

func (e *MemoryAgentError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Envelope returns the canonical `{"error": ...}` payload.
func (e *MemoryAgentError) Envelope() MemoryAgentErrorEnvelope {
	if e == nil {
		return MemoryAgentErrorEnvelope{}
	}
	return MemoryAgentErrorEnvelope{
		Error: MemoryAgentErrorBody{
			Code:      e.Code,
			Message:   e.Message,
			Retryable: e.Retryable,
		},
	}
}

// OuterMessage returns the outer RAGFlow HTTP envelope message.
func (e *MemoryAgentError) OuterMessage() string {
	if e == nil {
		return ""
	}
	if strings.TrimSpace(e.HTTPMessage) != "" {
		return e.HTTPMessage
	}
	return e.Message
}

// CommonErrorCode maps the business error code to RAGFlow's numeric envelope code.
func (e *MemoryAgentError) CommonErrorCode() common.ErrorCode {
	if e == nil {
		return common.CodeServerError
	}
	switch e.Code {
	case MemoryAgentErrInvalidArgument:
		return common.CodeArgumentError
	case MemoryAgentErrNotFound:
		return common.CodeNotFound
	case MemoryAgentErrAccessDenied:
		return common.CodeForbidden
	case MemoryAgentErrPipelineDisabled, MemoryAgentErrScopeUnavailable, MemoryAgentErrIdempotencyConflict:
		return common.CodeConflict
	case MemoryAgentErrPayloadTooLarge:
		return common.CodeBadRequest
	default:
		return common.CodeServerError
	}
}

func NewMemoryAgentError(code, message string, retryable bool) *MemoryAgentError {
	return &MemoryAgentError{
		Code:      code,
		Message:   message,
		Retryable: retryable,
	}
}

func NewMemoryAgentInvalidArgumentError(message string) *MemoryAgentError {
	return NewMemoryAgentError(MemoryAgentErrInvalidArgument, message, false)
}

func NewMemoryAgentRawFactOptionsError() *MemoryAgentError {
	return &MemoryAgentError{
		Code:        MemoryAgentErrInvalidArgument,
		Message:     "fact_options is only allowed when scope is facts.",
		HTTPMessage: "fact_options is only allowed when scope is facts",
		Retryable:   false,
	}
}

func NewMemoryAgentPipelineDisabledError() *MemoryAgentError {
	return NewMemoryAgentError(MemoryAgentErrPipelineDisabled, "Facts pipeline is disabled; query scope=raw explicitly to read raw records.", false)
}

func NewMemoryAgentNotFoundError() *MemoryAgentError {
	return NewMemoryAgentError(MemoryAgentErrNotFound, "Record not found.", false)
}

func NewMemoryAgentScopeUnavailableError() *MemoryAgentError {
	return NewMemoryAgentError(MemoryAgentErrScopeUnavailable, "No target memory is configured for this endpoint.", false)
}

func NewMemoryAgentPayloadTooLargeError() *MemoryAgentError {
	return NewMemoryAgentError(MemoryAgentErrPayloadTooLarge, "Response payload exceeds the maximum allowed size.", false)
}

// CheckMemoryAgentResponseSize enforces the serialized UTF-8 byte ceiling
// without truncating payload contents.
func CheckMemoryAgentResponseSize(encoded []byte, maxBytes int) *MemoryAgentError {
	limit := maxBytes
	if limit <= 0 {
		limit = DefaultMemoryAgentMaxResponseBytes
	}
	if len(encoded) > limit {
		return NewMemoryAgentPayloadTooLargeError()
	}
	return nil
}

// MemoryAgentFactOptions carries optional client-supplied recall tuning for
// non-empty facts searches.
type MemoryAgentFactOptions struct {
	SimilarityThreshold      *float64 `json:"similarity_threshold,omitempty"`
	KeywordsSimilarityWeight *float64 `json:"keywords_similarity_weight,omitempty"`
}

// MemoryAgentSearchRequest is the validated input for POST /api/v1/memories/:memory_id/search
// and MCP `memory_search`.
type MemoryAgentSearchRequest struct {
	Scope        string                  `json:"scope"`
	Query        string                  `json:"query"`
	Limit        int                     `json:"limit"`
	PreviewChars int                     `json:"preview_chars"`
	FactOptions  *MemoryAgentFactOptions `json:"fact_options,omitempty"`
}

// MemoryAgentObservationSource is one Fact -> Raw evidence pair for an Observation.
type MemoryAgentObservationSource struct {
	FactID    string  `json:"fact_id"`
	RawID     string  `json:"raw_id"`
	InvalidAt *string `json:"invalid_at"`
}

// MemoryAgentSearchItem represents one Raw, Fact, or Observation preview item.
type MemoryAgentSearchItem struct {
	ID        string                         `json:"id"`
	Type      string                         `json:"type"`
	Origin    string                         `json:"origin,omitempty"`
	Content   string                         `json:"content"`
	ValidAt   string                         `json:"valid_at"`
	InvalidAt *string                        `json:"invalid_at"`
	Truncated bool                           `json:"truncated"`
	SourceIDs []string                       `json:"source_ids,omitempty"`
	Sources   []MemoryAgentObservationSource `json:"sources,omitempty"`
}

func (item MemoryAgentSearchItem) MarshalJSON() ([]byte, error) {
	switch item.Type {
	case MemoryAgentRecordTypeRaw:
		origin := normalizeMemoryAgentOrigin(item.Origin)
		return json.Marshal(struct {
			ID        string  `json:"id"`
			Type      string  `json:"type"`
			Origin    string  `json:"origin"`
			Content   string  `json:"content"`
			ValidAt   string  `json:"valid_at"`
			InvalidAt *string `json:"invalid_at"`
			Truncated bool    `json:"truncated"`
		}{
			ID:        item.ID,
			Type:      MemoryAgentRecordTypeRaw,
			Origin:    origin,
			Content:   item.Content,
			ValidAt:   item.ValidAt,
			InvalidAt: item.InvalidAt,
			Truncated: item.Truncated,
		})
	case MemoryAgentRecordTypeFact:
		sourceIDs := item.SourceIDs
		if sourceIDs == nil {
			sourceIDs = []string{}
		}
		return json.Marshal(struct {
			ID        string   `json:"id"`
			Type      string   `json:"type"`
			Content   string   `json:"content"`
			ValidAt   string   `json:"valid_at"`
			InvalidAt *string  `json:"invalid_at"`
			SourceIDs []string `json:"source_ids"`
			Truncated bool     `json:"truncated"`
		}{
			ID:        item.ID,
			Type:      MemoryAgentRecordTypeFact,
			Content:   item.Content,
			ValidAt:   item.ValidAt,
			InvalidAt: item.InvalidAt,
			SourceIDs: sourceIDs,
			Truncated: item.Truncated,
		})
	case MemoryAgentRecordTypeObservation:
		sources := item.Sources
		if sources == nil {
			sources = []MemoryAgentObservationSource{}
		}
		return json.Marshal(struct {
			ID        string                         `json:"id"`
			Type      string                         `json:"type"`
			Content   string                         `json:"content"`
			ValidAt   string                         `json:"valid_at"`
			InvalidAt *string                        `json:"invalid_at"`
			Truncated bool                           `json:"truncated"`
			Sources   []MemoryAgentObservationSource `json:"sources"`
		}{
			ID:        item.ID,
			Type:      MemoryAgentRecordTypeObservation,
			Content:   item.Content,
			ValidAt:   item.ValidAt,
			InvalidAt: item.InvalidAt,
			Truncated: item.Truncated,
			Sources:   sources,
		})
	default:
		return nil, fmt.Errorf("unsupported memory agent search item type %q", item.Type)
	}
}

// MemoryAgentSearchResponse is the business JSON payload for memory search.
type MemoryAgentSearchResponse struct {
	Results []MemoryAgentSearchItem `json:"results"`
}

func (resp MemoryAgentSearchResponse) MarshalJSON() ([]byte, error) {
	results := resp.Results
	if results == nil {
		results = []MemoryAgentSearchItem{}
	}
	return json.Marshal(struct {
		Results []MemoryAgentSearchItem `json:"results"`
	}{
		Results: results,
	})
}

// MemoryAgentRecord represents one full Raw, Fact, or Observation returned by memory_get.
type MemoryAgentRecord struct {
	ID        string                         `json:"id"`
	Type      string                         `json:"type"`
	Origin    string                         `json:"origin,omitempty"`
	Content   string                         `json:"content"`
	ValidAt   string                         `json:"valid_at"`
	InvalidAt *string                        `json:"invalid_at"`
	SourceIDs []string                       `json:"source_ids,omitempty"`
	Sources   []MemoryAgentObservationSource `json:"sources,omitempty"`
}

func (rec MemoryAgentRecord) MarshalJSON() ([]byte, error) {
	switch rec.Type {
	case MemoryAgentRecordTypeRaw:
		origin := normalizeMemoryAgentOrigin(rec.Origin)
		return json.Marshal(struct {
			ID        string  `json:"id"`
			Type      string  `json:"type"`
			Origin    string  `json:"origin"`
			Content   string  `json:"content"`
			ValidAt   string  `json:"valid_at"`
			InvalidAt *string `json:"invalid_at"`
		}{
			ID:        rec.ID,
			Type:      MemoryAgentRecordTypeRaw,
			Origin:    origin,
			Content:   rec.Content,
			ValidAt:   rec.ValidAt,
			InvalidAt: rec.InvalidAt,
		})
	case MemoryAgentRecordTypeFact:
		sourceIDs := rec.SourceIDs
		if sourceIDs == nil {
			sourceIDs = []string{}
		}
		return json.Marshal(struct {
			ID        string   `json:"id"`
			Type      string   `json:"type"`
			Content   string   `json:"content"`
			ValidAt   string   `json:"valid_at"`
			InvalidAt *string  `json:"invalid_at"`
			SourceIDs []string `json:"source_ids"`
		}{
			ID:        rec.ID,
			Type:      MemoryAgentRecordTypeFact,
			Content:   rec.Content,
			ValidAt:   rec.ValidAt,
			InvalidAt: rec.InvalidAt,
			SourceIDs: sourceIDs,
		})
	case MemoryAgentRecordTypeObservation:
		sources := rec.Sources
		if sources == nil {
			sources = []MemoryAgentObservationSource{}
		}
		return json.Marshal(struct {
			ID        string                         `json:"id"`
			Type      string                         `json:"type"`
			Content   string                         `json:"content"`
			ValidAt   string                         `json:"valid_at"`
			InvalidAt *string                        `json:"invalid_at"`
			Sources   []MemoryAgentObservationSource `json:"sources"`
		}{
			ID:        rec.ID,
			Type:      MemoryAgentRecordTypeObservation,
			Content:   rec.Content,
			ValidAt:   rec.ValidAt,
			InvalidAt: rec.InvalidAt,
			Sources:   sources,
		})
	default:
		return nil, fmt.Errorf("unsupported memory agent record type %q", rec.Type)
	}
}

// DecodeMemoryAgentSearchRequest strictly parses and validates a JSON search body.
// When allowFactOptions is false (MCP tool input), any `fact_options` key is rejected as unknown.
func DecodeMemoryAgentSearchRequest(body []byte, allowFactOptions bool) (*MemoryAgentSearchRequest, *MemoryAgentError) {
	fields, err := decodeStrictJSONObject(body)
	if err != nil {
		return nil, err
	}

	req := &MemoryAgentSearchRequest{
		Scope:        MemoryAgentScopeFacts,
		Limit:        MemoryAgentDefaultLimit,
		PreviewChars: MemoryAgentDefaultPreviewChars,
	}

	var factOptionsRaw json.RawMessage
	hasFactOptions := false

	for key, raw := range fields {
		switch key {
		case "scope":
			val, parseErr := decodeStrictJSONString(raw, "scope")
			if parseErr != nil {
				return nil, parseErr
			}
			if val != MemoryAgentScopeFacts && val != MemoryAgentScopeRaw {
				return nil, NewMemoryAgentInvalidArgumentError("scope must be one of facts, raw")
			}
			req.Scope = val
		case "query":
			val, parseErr := decodeStrictJSONString(raw, "query")
			if parseErr != nil {
				return nil, parseErr
			}
			req.Query = val
		case "limit":
			val, parseErr := decodeStrictJSONInt(raw, "limit")
			if parseErr != nil {
				return nil, parseErr
			}
			if val < 1 || val > MemoryAgentMaxLimit {
				return nil, NewMemoryAgentInvalidArgumentError("limit must be between 1 and 100")
			}
			req.Limit = val
		case "preview_chars":
			val, parseErr := decodeStrictJSONInt(raw, "preview_chars")
			if parseErr != nil {
				return nil, parseErr
			}
			if val < 1 {
				return nil, NewMemoryAgentInvalidArgumentError("preview_chars must be a positive integer")
			}
			req.PreviewChars = val
		case "fact_options":
			if !allowFactOptions {
				return nil, NewMemoryAgentInvalidArgumentError("unknown field: fact_options")
			}
			hasFactOptions = true
			factOptionsRaw = raw
		default:
			return nil, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("unknown field: %s", key))
		}
	}

	if hasFactOptions {
		if req.Scope == MemoryAgentScopeRaw {
			return nil, NewMemoryAgentRawFactOptionsError()
		}
		factOpts, parseErr := decodeStrictFactOptions(factOptionsRaw)
		if parseErr != nil {
			return nil, parseErr
		}
		if strings.TrimSpace(req.Query) == "" {
			return nil, NewMemoryAgentInvalidArgumentError("fact_options is only allowed when query is non-empty")
		}
		req.FactOptions = factOpts
	}

	return req, nil
}

func decodeStrictJSONObject(body []byte) (map[string]json.RawMessage, *MemoryAgentError) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, NewMemoryAgentInvalidArgumentError("request body must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, NewMemoryAgentInvalidArgumentError("invalid JSON request body")
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, NewMemoryAgentInvalidArgumentError("request body must be a JSON object")
	}

	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, NewMemoryAgentInvalidArgumentError("invalid JSON object key")
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, NewMemoryAgentInvalidArgumentError("invalid JSON object key")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("invalid JSON value for field %s", key))
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, NewMemoryAgentInvalidArgumentError("invalid JSON request body")
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return nil, NewMemoryAgentInvalidArgumentError("invalid JSON request body")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, NewMemoryAgentInvalidArgumentError("unexpected trailing JSON data")
	}
	return fields, nil
}

func decodeStrictJSONString(raw json.RawMessage, field string) (string, *MemoryAgentError) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be a string", field))
	}
	var out string
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return "", NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be a string", field))
	}
	return out, nil
}

func decodeStrictJSONInt(raw json.RawMessage, field string) (int, *MemoryAgentError) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be an integer", field))
	}
	if trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("true")) || bytes.Equal(trimmed, []byte("false")) {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be an integer", field))
	}
	// Reject floats (e.g. 1.5 or 1.0) and exponents to keep integer validation strict.
	if bytes.ContainsAny(trimmed, ".eE") {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be an integer", field))
	}
	val, err := strconv.Atoi(string(trimmed))
	if err != nil {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be an integer", field))
	}
	return val, nil
}

func decodeStrictJSONUnitFloat(raw json.RawMessage, field string) (float64, *MemoryAgentError) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("true")) || bytes.Equal(trimmed, []byte("false")) {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be a number between 0 and 1", field))
	}
	var val float64
	if err := json.Unmarshal(trimmed, &val); err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0 || val > 1 {
		return 0, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("%s must be a finite number between 0 and 1", field))
	}
	return val, nil
}

func decodeStrictFactOptions(raw json.RawMessage) (*MemoryAgentFactOptions, *MemoryAgentError) {
	fields, err := decodeStrictJSONObject(raw)
	if err != nil {
		return nil, NewMemoryAgentInvalidArgumentError("fact_options must be a JSON object")
	}
	opts := &MemoryAgentFactOptions{}
	for key, valRaw := range fields {
		switch key {
		case "similarity_threshold":
			v, parseErr := decodeStrictJSONUnitFloat(valRaw, "fact_options.similarity_threshold")
			if parseErr != nil {
				return nil, parseErr
			}
			opts.SimilarityThreshold = &v
		case "keywords_similarity_weight":
			v, parseErr := decodeStrictJSONUnitFloat(valRaw, "fact_options.keywords_similarity_weight")
			if parseErr != nil {
				return nil, parseErr
			}
			opts.KeywordsSimilarityWeight = &v
		default:
			return nil, NewMemoryAgentInvalidArgumentError(fmt.Sprintf("unknown field: fact_options.%s", key))
		}
	}
	return opts, nil
}

// ValidateMemoryAgentSearchRequest validates a Go-constructed request struct.
func ValidateMemoryAgentSearchRequest(req *MemoryAgentSearchRequest) *MemoryAgentError {
	if req == nil {
		return NewMemoryAgentInvalidArgumentError("request is required")
	}
	if req.Scope == "" {
		req.Scope = MemoryAgentScopeFacts
	}
	if req.Scope != MemoryAgentScopeFacts && req.Scope != MemoryAgentScopeRaw {
		return NewMemoryAgentInvalidArgumentError("scope must be one of facts, raw")
	}
	if req.Limit == 0 {
		req.Limit = MemoryAgentDefaultLimit
	}
	if req.Limit < 1 || req.Limit > MemoryAgentMaxLimit {
		return NewMemoryAgentInvalidArgumentError("limit must be between 1 and 100")
	}
	if req.PreviewChars == 0 {
		req.PreviewChars = MemoryAgentDefaultPreviewChars
	}
	if req.PreviewChars < 1 {
		return NewMemoryAgentInvalidArgumentError("preview_chars must be a positive integer")
	}
	if req.FactOptions != nil {
		if req.Scope == MemoryAgentScopeRaw {
			return NewMemoryAgentRawFactOptionsError()
		}
		if strings.TrimSpace(req.Query) == "" {
			return NewMemoryAgentInvalidArgumentError("fact_options is only allowed when query is non-empty")
		}
		if req.FactOptions.SimilarityThreshold != nil {
			v := *req.FactOptions.SimilarityThreshold
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
				return NewMemoryAgentInvalidArgumentError("fact_options.similarity_threshold must be a finite number between 0 and 1")
			}
		}
		if req.FactOptions.KeywordsSimilarityWeight != nil {
			v := *req.FactOptions.KeywordsSimilarityWeight
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
				return NewMemoryAgentInvalidArgumentError("fact_options.keywords_similarity_weight must be a finite number between 0 and 1")
			}
		}
	}
	return nil
}

// SearchAgentMemory serves POST /api/v1/memories/:memory_id/search and MCP `memory_search`.
func (s *MemoryService) SearchAgentMemory(ctx context.Context, memoryID string, req *MemoryAgentSearchRequest) (*MemoryAgentSearchResponse, *MemoryAgentError) {
	if validationErr := ValidateMemoryAgentSearchRequest(req); validationErr != nil {
		return nil, validationErr
	}
	memoryID = strings.TrimSpace(memoryID)
	if memoryID == "" {
		return nil, NewMemoryAgentNotFoundError()
	}

	memory, accessErr := s.resolveAccessibleAgentMemory(ctx, memoryID)
	if accessErr != nil {
		return nil, accessErr
	}

	if req.Scope == MemoryAgentScopeRaw {
		return s.searchAgentRawMemory(ctx, memory, req)
	}
	return s.searchAgentFactsMemory(ctx, memory, req)
}

// GetAgentMemoryMessage serves GET /api/v1/messages/:memory_id:message_id/content?view=agent
// and MCP `memory_get`.
func (s *MemoryService) GetAgentMemoryMessage(ctx context.Context, memoryID, rawMessageID string) (*MemoryAgentRecord, *MemoryAgentError) {
	memoryID = strings.TrimSpace(memoryID)
	if memoryID == "" {
		return nil, NewMemoryAgentNotFoundError()
	}

	memory, accessErr := s.resolveAccessibleAgentMemory(ctx, memoryID)
	if accessErr != nil {
		return nil, accessErr
	}

	messageID, ok := parseMemoryAgentMessageID(rawMessageID)
	if !ok {
		return nil, NewMemoryAgentNotFoundError()
	}
	if s.docEngine == nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "message store is not initialized", true)
	}

	if readable, err := s.rawSourceReadable(ctx, memory.ID, messageID); err != nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to check source visibility.", true)
	} else if !readable {
		return nil, NewMemoryAgentNotFoundError()
	}
	indexName := MemoryIndexName(memory.TenantID)
	docID := fmt.Sprintf("%s_%d", memory.ID, messageID)
	res, err := s.docEngine.GetChunk(ctx, indexName, docID, []string{memory.ID})
	if err != nil {
		if isMessageDocumentNotFound(err) {
			return nil, NewMemoryAgentNotFoundError()
		}
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "failed to load memory record", true)
	}
	row, ok := res.(map[string]interface{})
	if !ok || row == nil {
		return nil, NewMemoryAgentNotFoundError()
	}
	if rowMemoryID := strings.TrimSpace(memoryStringParam(row["memory_id"])); rowMemoryID != "" && rowMemoryID != memory.ID {
		return nil, NewMemoryAgentNotFoundError()
	}
	if !memoryAgentRowVisible(row) {
		return nil, NewMemoryAgentNotFoundError()
	}

	msgType := strings.ToLower(strings.TrimSpace(memoryStringParam(row["message_type"])))
	idStr := memoryAgentRowIDString(row, messageID)
	content := memoryStringParam(row["content"])
	validAt, _ := formatMemoryAgentTimestamp(row["valid_at"])
	if validAt == "" {
		validAt, _ = formatMemoryAgentTimestamp(row["mentioned_at"])
	}
	invalidAt := formatMemoryAgentNullableTimestamp(row["invalid_at"])

	switch msgType {
	case "raw":
		return &MemoryAgentRecord{
			ID:        idStr,
			Type:      MemoryAgentRecordTypeRaw,
			Origin:    memoryAgentExtractOrigin(row),
			Content:   content,
			ValidAt:   validAt,
			InvalidAt: invalidAt,
		}, nil
	case "memory_facts":
		if !memoryHasFactsEnabled(memory) {
			return nil, NewMemoryAgentPipelineDisabledError()
		}
		return &MemoryAgentRecord{
			ID:        idStr,
			Type:      MemoryAgentRecordTypeFact,
			Content:   content,
			ValidAt:   validAt,
			InvalidAt: invalidAt,
			SourceIDs: memoryAgentFactSourceIDs(row),
		}, nil
	case memoryObservationType:
		if !memoryHasFactsEnabled(memory) {
			return nil, NewMemoryAgentPipelineDisabledError()
		}
		sources := s.resolveObservationSources(ctx, memory, []map[string]interface{}{row})
		return &MemoryAgentRecord{
			ID:        idStr,
			Type:      MemoryAgentRecordTypeObservation,
			Content:   content,
			ValidAt:   validAt,
			InvalidAt: invalidAt,
			Sources:   sources[idStr],
		}, nil
	default:
		return nil, NewMemoryAgentNotFoundError()
	}
}

func (s *MemoryService) resolveAccessibleAgentMemory(ctx context.Context, memoryID string) (*entity.Memory, *MemoryAgentError) {
	memory, err := s.memoryWithAccess(ctx, memoryID, permission.OperationRead)
	if err != nil {
		if errors.Is(err, permission.ErrUnauthenticated) {
			return nil, NewMemoryAgentError(MemoryAgentErrAccessDenied, "Authentication required.", false)
		}
		if errors.Is(err, permission.ErrPermissionDenied) ||
			errors.Is(err, permission.ErrMembershipNotFound) ||
			errors.Is(err, permission.ErrResourceNotFound) {
			return nil, NewMemoryAgentNotFoundError()
		}
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to load memory configuration.", true)
	}
	if memory == nil {
		return nil, NewMemoryAgentNotFoundError()
	}
	return memory, nil
}

func memoryHasFactsEnabled(memory *entity.Memory) bool {
	if memory == nil {
		return false
	}
	return memory.MemoryType&int64(dao.MemoryTypeFacts) != 0
}

func (s *MemoryService) searchAgentRawMemory(ctx context.Context, memory *entity.Memory, req *MemoryAgentSearchRequest) (*MemoryAgentSearchResponse, *MemoryAgentError) {
	if s.docEngine == nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "message store is not initialized", true)
	}

	query := strings.TrimSpace(req.Query)
	conditionDict := map[string]interface{}{
		"memory_id":    []string{memory.ID},
		"message_type": []string{"raw"},
		"status":       1,
		"must_not": []interface{}{
			map[string]interface{}{"exists": "forget_at"},
		},
	}

	searchReq := &enginetypes.SearchRequest{
		IndexNames:   memorySearchIndexNames([]*entity.Memory{memory}, s.docEngine),
		Offset:       0,
		Limit:        req.Limit,
		SelectFields: memoryAgentRawSelectFields(s.docEngine),
		Filter:       conditionDict,
		MatchExprs:   []interface{}{},
	}

	if query == "" {
		searchReq.OrderBy = (&enginetypes.OrderByExpr{}).Desc("valid_at").Desc("message_id")
	} else {
		tokens := tokenizeMemoryRawQuery(query)
		if len(tokens) == 0 {
			return &MemoryAgentSearchResponse{Results: []MemoryAgentSearchItem{}}, nil
		}
		fetchLimit := min(max(req.Limit*2, req.Limit+10), MemoryAgentMaxLimit)
		searchReq.Limit = fetchLimit
		searchReq.TrackScores = true
		searchReq.MatchExprs = []interface{}{buildMemoryRawMatchTextExpr(tokens, query, fetchLimit)}
	}

	searchResult, err := s.docEngine.Search(ctx, searchReq)
	if err != nil {
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to search raw memory records.", true)
	}
	if searchResult == nil || len(searchResult.Chunks) == 0 {
		return &MemoryAgentSearchResponse{Results: []MemoryAgentSearchItem{}}, nil
	}

	type rawCandidate struct {
		row      map[string]interface{}
		idNum    int64
		hasIDNum bool
		idStr    string
		validAt  time.Time
		hasValid bool
		score    float64
		hasScore bool
	}

	candidates := make([]rawCandidate, 0, len(searchResult.Chunks))
	for _, chunk := range searchResult.Chunks {
		if chunk == nil || !memoryAgentRowVisible(chunk) {
			continue
		}
		if strings.ToLower(strings.TrimSpace(memoryStringParam(chunk["message_type"]))) != "raw" {
			continue
		}
		if rowMemoryID := strings.TrimSpace(memoryStringParam(chunk["memory_id"])); rowMemoryID != "" && rowMemoryID != memory.ID {
			continue
		}
		idNum, hasIDNum := memoryAgentRowNumericID(chunk)
		if readable, err := s.rawSourceReadable(ctx, memory.ID, idNum); err != nil {
			return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to check raw source visibility.", true)
		} else if !readable {
			continue
		}
		idStr := memoryAgentRowIDString(chunk, idNum)
		if idStr == "" {
			continue
		}
		validTime, hasValid := memoryAgentParseTime(chunk["valid_at"])
		if !hasValid {
			validTime, hasValid = memoryAgentParseTime(chunk["mentioned_at"])
		}
		score, hasScore := memoryAgentRowScore(chunk)
		candidates = append(candidates, rawCandidate{
			row:      chunk,
			idNum:    idNum,
			hasIDNum: hasIDNum,
			idStr:    idStr,
			validAt:  validTime,
			hasValid: hasValid,
			score:    score,
			hasScore: hasScore,
		})
	}

	if query == "" {
		sort.SliceStable(candidates, func(i, j int) bool {
			return compareMemoryAgentTimeAndIDDesc(
				candidates[i].validAt, candidates[i].hasValid, candidates[i].idNum, candidates[i].hasIDNum, candidates[i].idStr,
				candidates[j].validAt, candidates[j].hasValid, candidates[j].idNum, candidates[j].hasIDNum, candidates[j].idStr,
			)
		})
	} else {
		sort.SliceStable(candidates, func(i, j int) bool {
			if candidates[i].hasScore && candidates[j].hasScore && candidates[i].score != candidates[j].score {
				return candidates[i].score > candidates[j].score
			}
			return compareMemoryAgentTimeAndIDDesc(
				candidates[i].validAt, candidates[i].hasValid, candidates[i].idNum, candidates[i].hasIDNum, candidates[i].idStr,
				candidates[j].validAt, candidates[j].hasValid, candidates[j].idNum, candidates[j].hasIDNum, candidates[j].idStr,
			)
		})
	}

	seen := make(map[string]struct{}, len(candidates))
	items := make([]MemoryAgentSearchItem, 0, min(len(candidates), req.Limit))
	for _, cand := range candidates {
		if _, dup := seen[cand.idStr]; dup {
			continue
		}
		seen[cand.idStr] = struct{}{}

		content := memoryStringParam(cand.row["content"])
		preview, truncated := buildMemoryAgentPreview(content, query, req.PreviewChars)
		validAt, _ := formatMemoryAgentTimestamp(cand.row["valid_at"])
		if validAt == "" {
			validAt, _ = formatMemoryAgentTimestamp(cand.row["mentioned_at"])
		}
		items = append(items, MemoryAgentSearchItem{
			ID:        cand.idStr,
			Type:      MemoryAgentRecordTypeRaw,
			Origin:    memoryAgentExtractOrigin(cand.row),
			Content:   preview,
			ValidAt:   validAt,
			InvalidAt: formatMemoryAgentNullableTimestamp(cand.row["invalid_at"]),
			Truncated: truncated,
		})
		if len(items) >= req.Limit {
			break
		}
	}

	return &MemoryAgentSearchResponse{Results: items}, nil
}

func (s *MemoryService) searchAgentFactsMemory(ctx context.Context, memory *entity.Memory, req *MemoryAgentSearchRequest) (*MemoryAgentSearchResponse, *MemoryAgentError) {
	if !memoryHasFactsEnabled(memory) {
		return nil, NewMemoryAgentPipelineDisabledError()
	}

	query := strings.TrimSpace(req.Query)
	params := map[string]interface{}{
		"query": query,
		"top_n": req.Limit,
	}
	if req.FactOptions != nil {
		if req.FactOptions.SimilarityThreshold != nil {
			params["similarity_threshold"] = *req.FactOptions.SimilarityThreshold
		}
		if req.FactOptions.KeywordsSimilarityWeight != nil {
			params["keywords_similarity_weight"] = *req.FactOptions.KeywordsSimilarityWeight
		}
	}

	rows, code, err := s.SearchFacts(ctx, memory.ID, map[string]interface{}{}, params)
	if err != nil {
		if code == common.CodeArgumentError {
			return nil, NewMemoryAgentInvalidArgumentError(err.Error())
		}
		return nil, NewMemoryAgentError(MemoryAgentErrUnavailable, "Failed to search memory facts.", true)
	}

	filtered := make([]map[string]interface{}, 0, len(rows))
	for _, row := range rows {
		if row == nil || !memoryAgentRowVisible(row) {
			continue
		}
		msgType := strings.ToLower(strings.TrimSpace(memoryStringParam(row["message_type"])))
		if msgType != "memory_facts" && msgType != memoryObservationType {
			continue
		}
		filtered = append(filtered, row)
	}

	if query == "" {
		sortMemoryAgentRowsByTimeAndIDDesc(filtered)
	} else {
		breakExactScoreTiesDeterministically(filtered)
	}

	if len(filtered) > req.Limit {
		filtered = filtered[:req.Limit]
	}

	obsRows := make([]map[string]interface{}, 0)
	for _, row := range filtered {
		if strings.ToLower(strings.TrimSpace(memoryStringParam(row["message_type"]))) == memoryObservationType {
			obsRows = append(obsRows, row)
		}
	}
	obsSources := s.resolveObservationSources(ctx, memory, obsRows)

	items := make([]MemoryAgentSearchItem, 0, len(filtered))
	seen := make(map[string]struct{}, len(filtered))
	for _, row := range filtered {
		idNum, _ := memoryAgentRowNumericID(row)
		idStr := memoryAgentRowIDString(row, idNum)
		if idStr == "" {
			continue
		}
		if _, dup := seen[idStr]; dup {
			continue
		}
		seen[idStr] = struct{}{}

		msgType := strings.ToLower(strings.TrimSpace(memoryStringParam(row["message_type"])))
		content := memoryStringParam(row["content"])
		preview, truncated := buildMemoryAgentPreview(content, query, req.PreviewChars)
		validAt, _ := formatMemoryAgentTimestamp(row["valid_at"])
		if validAt == "" {
			validAt, _ = formatMemoryAgentTimestamp(row["mentioned_at"])
		}
		invalidAt := formatMemoryAgentNullableTimestamp(row["invalid_at"])

		if msgType == memoryObservationType {
			sources := obsSources[idStr]
			if sources == nil {
				sources = []MemoryAgentObservationSource{}
			}
			items = append(items, MemoryAgentSearchItem{
				ID:        idStr,
				Type:      MemoryAgentRecordTypeObservation,
				Content:   preview,
				ValidAt:   validAt,
				InvalidAt: invalidAt,
				Truncated: truncated,
				Sources:   sources,
			})
		} else {
			items = append(items, MemoryAgentSearchItem{
				ID:        idStr,
				Type:      MemoryAgentRecordTypeFact,
				Content:   preview,
				ValidAt:   validAt,
				InvalidAt: invalidAt,
				Truncated: truncated,
				SourceIDs: memoryAgentFactSourceIDs(row),
			})
		}
	}

	return &MemoryAgentSearchResponse{Results: items}, nil
}

func (s *MemoryService) resolveObservationSources(ctx context.Context, memory *entity.Memory, obsRows []map[string]interface{}) map[string][]MemoryAgentObservationSource {
	result := make(map[string][]MemoryAgentObservationSource, len(obsRows))
	if len(obsRows) == 0 {
		return result
	}

	// Collect observation IDs that lack projected meta so we can hydrate their
	// SourceMessageIDs from the store in one batch.
	missingMetaIDs := make([]int64, 0)
	obsFactIDs := make(map[string][]int64, len(obsRows))
	for _, row := range obsRows {
		idNum, hasID := memoryAgentRowNumericID(row)
		idStr := memoryAgentRowIDString(row, idNum)
		if idStr == "" {
			continue
		}
		result[idStr] = []MemoryAgentObservationSource{}
		if rawMeta, ok := row["meta"]; ok && strings.TrimSpace(memoryStringParam(rawMeta)) != "" {
			meta := decodeMemoryRowMeta(rawMeta)
			obsFactIDs[idStr] = meta.SourceMessageIDs
		} else if hasID {
			missingMetaIDs = append(missingMetaIDs, idNum)
		}
	}

	if len(missingMetaIDs) > 0 && s.docEngine != nil {
		hydrated := s.fetchMemoryRowsByIDs(ctx, memory, missingMetaIDs)
		for _, id := range missingMetaIDs {
			idStr := strconv.FormatInt(id, 10)
			if row, ok := hydrated[id]; ok {
				meta := decodeMemoryRowMeta(row["meta"])
				obsFactIDs[idStr] = meta.SourceMessageIDs
			}
		}
	}

	// Batch-load all supporting Fact rows in the same memory.
	factIDSet := make(map[int64]struct{})
	factIDList := make([]int64, 0)
	for _, ids := range obsFactIDs {
		for _, id := range ids {
			if id <= 0 {
				continue
			}
			if _, exists := factIDSet[id]; exists {
				continue
			}
			factIDSet[id] = struct{}{}
			factIDList = append(factIDList, id)
		}
	}
	if len(factIDList) == 0 || s.docEngine == nil {
		return result
	}

	factRows := s.fetchMemoryRowsByIDs(ctx, memory, factIDList)
	for obsID, factIDs := range obsFactIDs {
		type pairKey struct {
			factID string
			rawID  string
		}
		seenPairs := make(map[pairKey]struct{})
		sources := make([]MemoryAgentObservationSource, 0, len(factIDs))
		for _, factID := range factIDs {
			if factID <= 0 {
				continue
			}
			factRow, ok := factRows[factID]
			if !ok || !memoryAgentRowVisible(factRow) {
				continue
			}
			factIDStr := strconv.FormatInt(factID, 10)
			rawIDs := memoryAgentFactSourceIDs(factRow)
			if len(rawIDs) == 0 {
				continue
			}
			factInvalidAt := formatMemoryAgentNullableTimestamp(factRow["invalid_at"])
			for _, rawID := range rawIDs {
				if strings.TrimSpace(rawID) == "" {
					continue
				}
				pk := pairKey{factID: factIDStr, rawID: rawID}
				if _, dup := seenPairs[pk]; dup {
					continue
				}
				seenPairs[pk] = struct{}{}
				sources = append(sources, MemoryAgentObservationSource{
					FactID:    factIDStr,
					RawID:     rawID,
					InvalidAt: factInvalidAt,
				})
			}
		}
		result[obsID] = sources
	}
	return result
}

func (s *MemoryService) fetchMemoryRowsByIDs(ctx context.Context, memory *entity.Memory, ids []int64) map[int64]map[string]interface{} {
	out := make(map[int64]map[string]interface{}, len(ids))
	if s.docEngine == nil || memory == nil || len(ids) == 0 {
		return out
	}
	idVals := make([]interface{}, 0, len(ids))
	for _, id := range ids {
		idVals = append(idVals, id)
	}
	req := &enginetypes.SearchRequest{
		IndexNames:   memorySearchIndexNames([]*entity.Memory{memory}, s.docEngine),
		Limit:        max(len(ids), 1),
		SelectFields: []string{"message_id", "message_type", "source_id", "memory_id", "invalid_at", "forget_at", "status", "meta"},
		Filter: map[string]interface{}{
			"memory_id":  []string{memory.ID},
			"message_id": idVals,
			"status":     1,
			"must_not": []interface{}{
				map[string]interface{}{"exists": "forget_at"},
			},
		},
		MatchExprs: []interface{}{},
	}
	res, err := s.docEngine.Search(ctx, req)
	if err != nil || res == nil {
		return out
	}
	for _, chunk := range res.Chunks {
		if chunk == nil || !memoryAgentRowVisible(chunk) {
			continue
		}
		if rowMemoryID := strings.TrimSpace(memoryStringParam(chunk["memory_id"])); rowMemoryID != "" && rowMemoryID != memory.ID {
			continue
		}
		if id, ok := memoryAgentRowNumericID(chunk); ok && id > 0 {
			out[id] = chunk
		}
	}
	return out
}

func memoryAgentFactSourceIDs(row map[string]interface{}) []string {
	if row == nil {
		return []string{}
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, 2)
	addID := func(candidate string) {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" || candidate == "0" {
			return
		}
		if _, dup := seen[candidate]; dup {
			return
		}
		seen[candidate] = struct{}{}
		out = append(out, candidate)
	}

	if rawSourceID, ok := row["source_id"]; ok && rawSourceID != nil {
		if num, ok := memoryAgentParsePositiveInt64(rawSourceID); ok {
			addID(strconv.FormatInt(num, 10))
		} else if s, ok := rawSourceID.(string); ok {
			addID(s)
		}
	}

	if rawMeta, ok := row["meta"]; ok {
		meta := decodeMemoryRowMeta(rawMeta)
		for _, src := range meta.Sources {
			addID(src.RawMessageID)
		}
	}

	// SearchFacts / projectMemoryRow may also project `sources` as []memoryFactSource.
	if projected, ok := row["sources"]; ok && projected != nil {
		switch typed := projected.(type) {
		case []memoryFactSource:
			for _, src := range typed {
				addID(src.RawMessageID)
			}
		case []interface{}:
			for _, item := range typed {
				if m, ok := item.(map[string]interface{}); ok {
					addID(memoryStringParam(m["raw_message_id"]))
				}
			}
		}
	}

	return out
}

func memoryAgentRawSelectFields(docEngine engine.DocEngine) []string {
	fields := []string{
		"message_id", "message_type", "source_id", "memory_id",
		"valid_at", "mentioned_at", "invalid_at", "forget_at", "status", "content",
	}
	switch engine.Type(docEngine) {
	case engine.EngineInfinity:
		return append(fields, "origin_kwd")
	case engine.EngineOceanBase, engine.EngineSeekDB, engine.EngineSereneDB, engine.EngineVastbase, engine.EngineOpenGauss:
		return fields
	default:
		return append(fields, "origin")
	}
}

func tokenizeMemoryRawQuery(query string) []string {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return nil
	}
	var tokenText string
	tokenized, err := tokenizer.Tokenize(trimmed)
	if err != nil {
		tokenText = strings.ToLower(strings.Join(strings.Fields(trimmed), " "))
	} else if fine, fineErr := tokenizer.FineGrainedTokenize(tokenized); fineErr == nil {
		tokenText = fine
	} else {
		tokenText = tokenized
	}

	fields := strings.Fields(strings.ToLower(tokenText))
	if len(fields) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(fields))
	tokens := make([]string, 0, len(fields))
	for _, tok := range fields {
		if tok == "" {
			continue
		}
		if _, dup := seen[tok]; dup {
			continue
		}
		seen[tok] = struct{}{}
		tokens = append(tokens, tok)
	}
	return tokens
}

func buildMemoryRawMatchTextExpr(tokens []string, originalQuery string, topN int) *enginetypes.MatchTextExpr {
	quoted := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		quoted = append(quoted, quoteMemoryRawQueryLiteral(tok))
	}
	return &enginetypes.MatchTextExpr{
		Fields:       []string{"content"},
		MatchingText: strings.Join(quoted, " OR "),
		TopN:         topN,
		ExtraOptions: map[string]interface{}{
			"original_query": originalQuery,
		},
	}
}

func quoteMemoryRawQueryLiteral(token string) string {
	escaped := strings.ReplaceAll(token, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func memoryAgentExtractOrigin(row map[string]interface{}) string {
	if row == nil {
		return MemoryAgentOriginUnknown
	}
	if val, ok := row["origin"]; ok {
		if origin := normalizeMemoryAgentOrigin(memoryStringParam(val)); origin != MemoryAgentOriginUnknown {
			return origin
		}
	}
	if val, ok := row["origin_kwd"]; ok {
		if origin := normalizeMemoryAgentOrigin(memoryStringParam(val)); origin != MemoryAgentOriginUnknown {
			return origin
		}
	}
	return MemoryAgentOriginUnknown
}

func normalizeMemoryAgentOrigin(raw string) string {
	switch strings.TrimSpace(raw) {
	case MemoryAgentOriginHook:
		return MemoryAgentOriginHook
	case MemoryAgentOriginAgent:
		return MemoryAgentOriginAgent
	default:
		return MemoryAgentOriginUnknown
	}
}

func memoryAgentRowVisible(row map[string]interface{}) bool {
	if row == nil {
		return false
	}
	if forgetAt, ok := row["forget_at"]; ok && forgetAt != nil {
		if strings.TrimSpace(memoryStringParam(forgetAt)) != "" {
			return false
		}
	}
	if status, ok := row["status"]; ok && status != nil {
		if !memoryAgentStatusEnabled(status) {
			return false
		}
	}
	return true
}

func memoryAgentStatusEnabled(value interface{}) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case int32:
		return v != 0
	case int64:
		return v != 0
	case float32:
		return v != 0
	case float64:
		return v != 0
	case common.PyFloat64:
		return v != 0
	case json.Number:
		n, err := v.Int64()
		return err == nil && n != 0
	case string:
		trimmed := strings.TrimSpace(v)
		return trimmed != "" && trimmed != "0" && !strings.EqualFold(trimmed, "false")
	default:
		return false
	}
}

func parseMemoryAgentMessageID(raw string) (int64, bool) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return 0, false
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id < 0 {
		return 0, false
	}
	return id, true
}

func memoryAgentParsePositiveInt64(val interface{}) (int64, bool) {
	n, ok := memoryAgentParseInt64(val)
	return n, ok && n > 0
}

func memoryAgentParseInt64(val interface{}) (int64, bool) {
	switch typed := val.(type) {
	case int:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case float32:
		f := float64(typed)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, false
		}
		return int64(f), true
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || math.Trunc(typed) != typed {
			return 0, false
		}
		return int64(typed), true
	case common.PyFloat64:
		f := float64(typed)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, false
		}
		return int64(f), true
	case json.Number:
		n, err := typed.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func memoryAgentRowNumericID(row map[string]interface{}) (int64, bool) {
	if row == nil {
		return 0, false
	}
	if raw, ok := row["message_id"]; ok && raw != nil {
		if id, ok := memoryAgentParseInt64(raw); ok {
			return id, true
		}
	}
	if rawID, ok := row["id"]; ok && rawID != nil {
		idStr := strings.TrimSpace(memoryStringParam(rawID))
		if _, suffix, found := strings.Cut(idStr, "_"); found {
			if id, err := strconv.ParseInt(suffix, 10, 64); err == nil {
				return id, true
			}
		}
		if id, err := strconv.ParseInt(idStr, 10, 64); err == nil {
			return id, true
		}
	}
	return 0, false
}

func memoryAgentRowIDString(row map[string]interface{}, fallback int64) string {
	if id, ok := memoryAgentRowNumericID(row); ok {
		return strconv.FormatInt(id, 10)
	}
	if row != nil {
		if raw := strings.TrimSpace(memoryStringParam(row["message_id"])); raw != "" {
			return raw
		}
	}
	if fallback >= 0 {
		return strconv.FormatInt(fallback, 10)
	}
	return ""
}

func memoryAgentRowScore(row map[string]interface{}) (float64, bool) {
	for _, key := range []string{"_score", "score", "SCORE", "SIMILARITY"} {
		if val, ok := row[key]; ok && val != nil {
			if f, ok := memoryAgentFloat(val); ok {
				return f, true
			}
		}
	}
	return 0, false
}

func memoryAgentFloat(val interface{}) (float64, bool) {
	switch typed := val.(type) {
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return 0, false
		}
		return typed, true
	case common.PyFloat64:
		f := float64(typed)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case float32:
		f := float64(typed)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(typed), true
	case int32:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case json.Number:
		f, err := typed.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func memoryAgentParseTime(value interface{}) (time.Time, bool) {
	_, parsed, ok := parseMemoryAgentTimeValue(value)
	return parsed, ok
}

func formatMemoryAgentTimestamp(value interface{}) (string, bool) {
	formatted, _, ok := parseMemoryAgentTimeValue(value)
	return formatted, ok
}

func formatMemoryAgentNullableTimestamp(value interface{}) *string {
	formatted, ok := formatMemoryAgentTimestamp(value)
	if !ok || formatted == "" {
		return nil
	}
	return &formatted
}

// parseMemoryAgentTimeValue parses a stored timestamp and returns its RFC 3339
// string representation plus the parsed instant:
//   - Timestamps with an explicit offset keep their original offset.
//   - Offset-less timestamps are interpreted in time.Local, keeping the original
//     wall clock and attaching a numeric offset (e.g. +08:00 or +00:00).
func parseMemoryAgentTimeValue(value interface{}) (string, time.Time, bool) {
	if value == nil {
		return "", time.Time{}, false
	}
	switch typed := value.(type) {
	case time.Time:
		if typed.IsZero() {
			return "", time.Time{}, false
		}
		return typed.Format(memoryAgentRFC3339NumericLayout), typed, true
	case int64:
		if typed <= 0 {
			return "", time.Time{}, false
		}
		t := time.UnixMilli(typed).In(time.Local)
		return t.Format(memoryAgentRFC3339NumericLayout), t, true
	case float64:
		if typed <= 0 || math.IsNaN(typed) || math.IsInf(typed, 0) {
			return "", time.Time{}, false
		}
		t := time.UnixMilli(int64(typed)).In(time.Local)
		return t.Format(memoryAgentRFC3339NumericLayout), t, true
	case common.PyFloat64:
		f := float64(typed)
		if f <= 0 || math.IsNaN(f) || math.IsInf(f, 0) {
			return "", time.Time{}, false
		}
		t := time.UnixMilli(int64(f)).In(time.Local)
		return t.Format(memoryAgentRFC3339NumericLayout), t, true
	}

	text := strings.TrimSpace(memoryStringParam(value))
	if text == "" {
		return "", time.Time{}, false
	}

	// Explicit timezone / RFC 3339 formats first (preserve original offset).
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05-07:00"} {
		if parsed, err := time.Parse(layout, text); err == nil {
			if strings.HasSuffix(text, "Z") || strings.HasSuffix(text, "z") {
				return parsed.Format(time.RFC3339), parsed, true
			}
			return parsed.Format(memoryAgentRFC3339NumericLayout), parsed, true
		}
	}

	// Offset-less stored timestamps: interpret in time.Local, preserve wall clock,
	// and format with numeric offset.
	for _, layout := range []string{memoryTimeLayout, "2006-01-02T15:04:05", "2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"} {
		if parsed, err := time.ParseInLocation(layout, text, time.Local); err == nil {
			return parsed.Format(memoryAgentRFC3339NumericLayout), parsed, true
		}
	}

	// Numeric epoch millis as string.
	if ms, err := strconv.ParseInt(text, 10, 64); err == nil && ms > 0 {
		t := time.UnixMilli(ms).In(time.Local)
		return t.Format(memoryAgentRFC3339NumericLayout), t, true
	}
	return "", time.Time{}, false
}

func compareMemoryAgentTimeAndIDDesc(
	timeA time.Time, hasTimeA bool, idA int64, hasIDA bool, idStrA string,
	timeB time.Time, hasTimeB bool, idB int64, hasIDB bool, idStrB string,
) bool {
	if hasTimeA != hasTimeB {
		return hasTimeA
	}
	if hasTimeA && hasTimeB && !timeA.Equal(timeB) {
		return timeA.After(timeB)
	}
	if hasIDA != hasIDB {
		return hasIDA
	}
	if hasIDA && hasIDB && idA != idB {
		return idA > idB
	}
	return idStrA > idStrB
}

func sortMemoryAgentRowsByTimeAndIDDesc(rows []map[string]interface{}) {
	sort.SliceStable(rows, func(i, j int) bool {
		tI, okTI := memoryAgentParseTime(rows[i]["valid_at"])
		if !okTI {
			tI, okTI = memoryAgentParseTime(rows[i]["mentioned_at"])
		}
		tJ, okTJ := memoryAgentParseTime(rows[j]["valid_at"])
		if !okTJ {
			tJ, okTJ = memoryAgentParseTime(rows[j]["mentioned_at"])
		}
		idI, okIDI := memoryAgentRowNumericID(rows[i])
		idJ, okIDJ := memoryAgentRowNumericID(rows[j])
		return compareMemoryAgentTimeAndIDDesc(
			tI, okTI, idI, okIDI, memoryAgentRowIDString(rows[i], idI),
			tJ, okTJ, idJ, okIDJ, memoryAgentRowIDString(rows[j], idJ),
		)
	})
}

// breakExactScoreTiesDeterministically preserves existing recall order and
// only sorts contiguous runs of rows that have identical effective recall scores.
func breakExactScoreTiesDeterministically(rows []map[string]interface{}) {
	type scoreKey struct {
		hasRerank bool
		rerank    float64
		hasScore  bool
		score     float64
	}
	keyOf := func(row map[string]interface{}) (scoreKey, bool) {
		var k scoreKey
		if r, ok := memoryAgentFloat(row["rerank_score"]); ok {
			k.hasRerank = true
			k.rerank = r
		}
		if sc, ok := memoryAgentRowScore(row); ok {
			k.hasScore = true
			k.score = sc
		}
		return k, k.hasRerank || k.hasScore
	}

	for start := 0; start < len(rows); {
		kStart, hasStart := keyOf(rows[start])
		if !hasStart {
			start++
			continue
		}
		end := start + 1
		for end < len(rows) {
			kEnd, hasEnd := keyOf(rows[end])
			if !hasEnd || kEnd != kStart {
				break
			}
			end++
		}
		if end-start > 1 {
			sortMemoryAgentRowsByTimeAndIDDesc(rows[start:end])
		}
		start = end
	}
}

// buildMemoryAgentPreview returns a contiguous Unicode rune substring of
// content of at most maxRunes runes without adding ellipsis.
func buildMemoryAgentPreview(content, query string, maxRunes int) (string, bool) {
	if maxRunes <= 0 {
		maxRunes = MemoryAgentDefaultPreviewChars
	}
	runes := []rune(content)
	total := len(runes)
	if total <= maxRunes {
		return content, false
	}

	trimmedQuery := strings.TrimSpace(query)
	if trimmedQuery == "" {
		return string(runes[:maxRunes]), true
	}

	hitStart, hitLen, found := findEarliestPreviewHit(runes, trimmedQuery)
	if !found {
		return string(runes[:maxRunes]), true
	}

	var start int
	if hitLen >= maxRunes {
		// Match itself exceeds or equals budget: begin at the match start.
		start = hitStart
	} else {
		lead := (maxRunes - hitLen) / 4
		start = hitStart - lead
		if start < 0 {
			start = 0
		}
		if start+maxRunes > total {
			start = total - maxRunes
		}
	}
	if start < 0 {
		start = 0
	}
	end := start + maxRunes
	if end > total {
		end = total
	}
	return string(runes[start:end]), true
}

func findEarliestPreviewHit(haystack []rune, query string) (int, int, bool) {
	lowerHaystack := make([]rune, len(haystack))
	for i, r := range haystack {
		lowerHaystack[i] = unicode.ToLower(r)
	}

	// 1. Earliest literal match of the full trimmed query.
	if pos, length, ok := findEarliestRuneNeedle(lowerHaystack, []string{query}); ok {
		return pos, length, true
	}

	// 2. Earliest literal match among whitespace-separated query words.
	words := strings.Fields(query)
	if len(words) > 1 {
		if pos, length, ok := findEarliestRuneNeedle(lowerHaystack, words); ok {
			return pos, length, true
		}
	}

	// 3. Fallback: earliest match among tokenized query terms.
	tokens := tokenizeMemoryRawQuery(query)
	if len(tokens) > 0 {
		if pos, length, ok := findEarliestRuneNeedle(lowerHaystack, tokens); ok {
			return pos, length, true
		}
	}

	return 0, 0, false
}

func findEarliestRuneNeedle(lowerHaystack []rune, needles []string) (int, int, bool) {
	bestPos := -1
	bestLen := 0
	for _, needle := range needles {
		needleRunes := []rune(needle)
		if len(needleRunes) == 0 || len(needleRunes) > len(lowerHaystack) {
			continue
		}
		lowerNeedle := make([]rune, len(needleRunes))
		for i, r := range needleRunes {
			lowerNeedle[i] = unicode.ToLower(r)
		}
		limit := len(lowerHaystack) - len(lowerNeedle)
		for i := 0; i <= limit; i++ {
			if bestPos >= 0 && i > bestPos {
				break
			}
			matched := true
			for j := range lowerNeedle {
				if lowerHaystack[i+j] != lowerNeedle[j] {
					matched = false
					break
				}
			}
			if matched {
				if bestPos < 0 || i < bestPos || (i == bestPos && len(lowerNeedle) > bestLen) {
					bestPos = i
					bestLen = len(lowerNeedle)
				}
				break
			}
		}
	}
	if bestPos < 0 {
		return 0, 0, false
	}
	return bestPos, bestLen, true
}
