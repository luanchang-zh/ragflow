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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"ragflow/internal/engine"
	enginetypes "ragflow/internal/engine/types"
	"ragflow/internal/entity"
	kccommon "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/wiki"
	"ragflow/internal/ingestion/component/progress"
	memorypkg "ragflow/internal/memory"
	"ragflow/internal/permission"
)

const (
	memoryWikiTemplateID       = "memory_wiki"
	memoryWikiChunkTokenBudget = 1800
	memoryWikiContextTokenCap  = 420
	memoryWikiMaxSourceRows    = 10000
	memoryWikiHeaderReserve    = 32
)

var (
	// ErrMemoryWikiSourceUnavailable reports a missing, unreadable or empty
	// session source scope. It is never used for a normal zero-page compile.
	ErrMemoryWikiSourceUnavailable = errors.New("memory wiki: source unavailable")
	// ErrMemoryWikiInputInvalid reports malformed stored Hook Raw or invalid
	// scope arguments. It is never treated as a normal empty result.
	ErrMemoryWikiInputInvalid = errors.New("memory wiki: invalid source input")
	// ErrMemoryWikiCompileFailed reports model, embedding or native compiler
	// failures. It is distinguishable from a successful zero-page compile.
	ErrMemoryWikiCompileFailed = errors.New("memory wiki: compile failed")
	// ErrMemoryWikiModelUnavailable reports model dependency resolution failures.
	ErrMemoryWikiModelUnavailable = errors.New("memory wiki: model unavailable")
)

// MemoryWikiCompileResult is the Phase 1 single-session candidate delivery.
// It is returned only to the caller; it does not publish pages or persist
// candidates, and all document/chunk identities map back to saved Raw turns.
type MemoryWikiCompileResult struct {
	MemoryID                string                    `json:"memory_id"`
	Host                    string                    `json:"host"`
	SessionID               string                    `json:"session_id"`
	DocumentID              string                    `json:"document_id"`
	Language                string                    `json:"language,omitempty"`
	LanguageSource          string                    `json:"language_source,omitempty"`
	ZeroOutput              bool                      `json:"zero_output"`
	Pages                   []MemoryWikiPageCandidate `json:"pages"`
	RawSources              []MemoryWikiRawSource     `json:"raw_sources"`
	Chunks                  []MemoryWikiChunk         `json:"chunks"`
	TurnCount               int                       `json:"turn_count"`
	ChunkCount              int                       `json:"chunk_count"`
	ExcludedSelfRecallItems int                       `json:"excluded_self_recall_items"`
	AmbiguousReferenceCount int                       `json:"ambiguous_reference_count"`
}

// MemoryWikiPageCandidate is one candidate page from the final native Wiki
// products. MarkdownRaw is the writer's original Markdown; Markdown is the
// rendered form with resolved links. Sections preserve native order and source
// chunk associations.
type MemoryWikiPageCandidate struct {
	ProductID        string                       `json:"product_id,omitempty"`
	Slug             string                       `json:"slug"`
	Title            string                       `json:"title"`
	PageType         string                       `json:"page_type"`
	Topic            string                       `json:"topic,omitempty"`
	Summary          string                       `json:"summary,omitempty"`
	Markdown         string                       `json:"markdown"`
	MarkdownRaw      string                       `json:"markdown_raw"`
	Outlinks         []string                     `json:"outlinks,omitempty"`
	RelatedKBPages   []string                     `json:"related_kb_pages,omitempty"`
	EntityNames      []string                     `json:"entity_names,omitempty"`
	PlanGroup        string                       `json:"plan_group,omitempty"`
	Sections         []MemoryWikiSectionCandidate `json:"sections,omitempty"`
	Sources          []MemoryWikiSourceRef        `json:"sources,omitempty"`
	Vector           []float32                    `json:"-"`
	VectorDimensions int                          `json:"vector_dimensions,omitempty"`
}

// MemoryWikiSectionCandidate is one section product of a candidate page.
type MemoryWikiSectionCandidate struct {
	ProductID        string                `json:"product_id,omitempty"`
	Slug             string                `json:"slug"`
	Title            string                `json:"title"`
	Content          string                `json:"content"`
	Level            int                   `json:"level"`
	Index            int                   `json:"index"`
	PageSlug         string                `json:"page_slug,omitempty"`
	PageTitle        string                `json:"page_title,omitempty"`
	PageType         string                `json:"page_type,omitempty"`
	Sources          []MemoryWikiSourceRef `json:"sources,omitempty"`
	Vector           []float32             `json:"-"`
	VectorDimensions int                   `json:"vector_dimensions,omitempty"`
}

// MemoryWikiSourceRef maps a candidate's cited chunk id back to the saved
// session, Raw record and original turn position. Relation is "evidence" for
// a directly cited turn chunk and "context_dependency" for prior context
// attached to another turn's chunk (never a second independent evidence item).
type MemoryWikiSourceRef struct {
	MemoryID       string   `json:"memory_id"`
	Host           string   `json:"host"`
	SessionID      string   `json:"session_id"`
	AgentID        string   `json:"agent_id,omitempty"`
	RawID          string   `json:"raw_id"`
	TurnIndex      int      `json:"turn_index"`
	SegmentIndex   int      `json:"segment_index,omitempty"`
	SegmentCount   int      `json:"segment_count,omitempty"`
	Relation       string   `json:"relation"`
	SourceChunkIDs []string `json:"source_chunk_ids,omitempty"`
	ConversationAt string   `json:"conversation_at,omitempty"`
	RawValidAt     string   `json:"raw_valid_at,omitempty"`
}

// MemoryWikiRawSource describes one saved Hook Raw that contributed turns.
type MemoryWikiRawSource struct {
	RawID       string `json:"raw_id"`
	Host        string `json:"host"`
	SessionID   string `json:"session_id"`
	AgentID     string `json:"agent_id,omitempty"`
	ValidAt     string `json:"valid_at,omitempty"`
	TurnCount   int    `json:"turn_count"`
	TurnIndexes []int  `json:"turn_indexes,omitempty"`
}

// MemoryWikiChunk is one redacted slice passed to the native Wiki compiler.
type MemoryWikiChunk struct {
	ID                 string                      `json:"id"`
	RawID              string                      `json:"raw_id"`
	TurnIndex          int                         `json:"turn_index"`
	PartIndex          int                         `json:"part_index"`
	PartCount          int                         `json:"part_count"`
	ConversationAt     string                      `json:"conversation_at,omitempty"`
	Text               string                      `json:"text"`
	Dependencies       []MemoryWikiChunkDependency `json:"dependencies,omitempty"`
	AmbiguousReference string                      `json:"ambiguous_reference,omitempty"`
}

// MemoryWikiChunkDependency ties an attached prior-context excerpt to its
// original Raw record and turn position.
type MemoryWikiChunkDependency struct {
	RawID          string `json:"raw_id"`
	TurnIndex      int    `json:"turn_index"`
	ConversationAt string `json:"conversation_at,omitempty"`
}

type memoryWikiRawRecord struct {
	RawID       string
	RawIDNum    int64
	Message     MemoryMessage
	ValidAt     string
	ValidAtTime time.Time
	HasValid    bool
}

type memoryWikiTurn struct {
	Raw            memoryWikiRawRecord
	TurnIndex      int
	Original       MemoryTurn
	At             time.Time
	HasTime        bool
	ConversationAt string
	Text           string
	Context        string
	Dependencies   []MemoryWikiChunkDependency
	AmbiguousRef   string
	ExcludedSelf   int
}

type memoryWikiLanguage struct {
	Code      string
	Source    string
	Directive string
}

var memoryWikiContextWindow = 12

// CompileMemorySessionWiki is the explicit Phase 1 internal entry point: it
// reads one saved Hook session for a trusted Memory/host scope, organizes its
// turns as evidence, calls the native Wiki compiler with the memory_wiki
// template (kind=wiki, mode=topic), and returns candidate pages with source
// mappings. It does not create tasks, upload sessions, write Facts, publish
// pages, or write any search index.
func (s *MemoryService) CompileMemorySessionWiki(ctx context.Context, memoryID, host, sessionID string) (*MemoryWikiCompileResult, error) {
	if s == nil || s.db == nil || s.docEngine == nil {
		return nil, fmt.Errorf("%w: memory storage is unavailable", ErrMemoryWikiSourceUnavailable)
	}
	memoryID = strings.TrimSpace(memoryID)
	sessionID = strings.TrimSpace(sessionID)
	rawHost := strings.TrimSpace(host)
	if memoryID == "" || rawHost == "" || sessionID == "" {
		return nil, fmt.Errorf("%w: memory_id, host and session_id are required", ErrMemoryWikiInputInvalid)
	}
	if len(memoryID) > 128 || len(rawHost) > 128 || len(sessionID) > 128 {
		return nil, fmt.Errorf("%w: scope identifiers must not exceed 128 bytes", ErrMemoryWikiInputInvalid)
	}
	canonicalHost := strings.ToLower(rawHost)
	if normalized, hostErr := memorypkg.NormalizeHost(rawHost); hostErr == nil {
		canonicalHost = normalized
	} else if canonicalHost != memorypkg.OriginUnknown {
		return nil, fmt.Errorf("%w: %v", ErrMemoryWikiInputInvalid, hostErr)
	}
	mem, err := s.memoryWithAccess(ctx, memoryID, permission.OperationRead)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMemoryWikiSourceUnavailable, mapMemoryReadAccessError(err))
	}
	runCtx := permission.WithTenantID(ctx, mem.TenantID)
	records, err := s.loadMemoryWikiRawRecords(runCtx, mem, canonicalHost, sessionID)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("%w: no saved Hook Raw found for the requested session scope", ErrMemoryWikiSourceUnavailable)
	}
	turns := memoryWikiTurnsFromRecords(records)
	if len(turns) == 0 {
		return nil, fmt.Errorf("%w: session contains no turns", ErrMemoryWikiInputInvalid)
	}

	deps, err := kccommon.ResolveDeps(runCtx, mem.TenantID, mem.LLMID, mem.EmbdID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w: resolve model dependencies: %v", ErrMemoryWikiCompileFailed, ErrMemoryWikiModelUnavailable, err)
	}
	if deps.Chat == nil || deps.Embed == nil {
		return nil, fmt.Errorf("%w: %w: chat and embedding models are required", ErrMemoryWikiCompileFailed, ErrMemoryWikiModelUnavailable)
	}
	// Memory Wiki Phase 1 must not persist MAP state, reconcile against formal
	// pages, or touch any index. Keep only model/runtime capabilities.
	deps.WikiPages = nil
	deps.WikiMapVersions = nil
	deps.HistoricalKNN = nil
	deps.MapCheckpoints = nil
	deps.TenantID = mem.TenantID
	deps.DatasetID = memoryCompileScope(mem.ID)
	deps.Progress = progress.Window{Span: 1}
	if deps.ModelContextLen <= 0 {
		deps.ModelContextLen = kccommon.DefaultLLMContextLength
	}

	for i := range turns {
		text, excluded := memoryWikiRenderTurn(turns[i])
		turns[i].Text = text
		turns[i].ExcludedSelf = excluded
	}
	language := resolveMemoryWikiLanguage(turns)
	ambiguous := prepareMemoryWikiContext(turns, deps.Tokenizer)
	docID := memoryWikiDocumentID(mem.ID, canonicalHost, sessionID)
	chunks, chunkRecords, err := buildMemoryWikiChunks(turns, deps.Tokenizer)
	if err != nil {
		return nil, err
	}
	if len(chunks) == 0 {
		return nil, fmt.Errorf("%w: session produced no evidence chunks", ErrMemoryWikiInputInvalid)
	}

	template, err := builtinMemoryTemplate(memoryWikiTemplateID)
	if err != nil {
		return nil, fmt.Errorf("%w: load memory wiki template: %v", ErrMemoryWikiCompileFailed, err)
	}
	templateConfig := memoryWikiTemplateConfig(map[string]any(template.Config), language)
	param := kccommon.Param{
		LLMID:          mem.LLMID,
		EmbeddingModel: mem.EmbdID,
		TemplateID:     template.ID,
		TemplateConfig: templateConfig,
		Variant:        kccommon.VariantWiki,
		Plan:           true,
	}.Defaults()
	param.Plan = true
	inputs := kccommon.Inputs{
		Chunks:         chunks,
		DocID:          docID,
		LLMID:          mem.LLMID,
		EmbeddingModel: mem.EmbdID,
		VariantSpecific: map[string]any{
			"parser_config": templateConfig,
		},
	}
	outputs, err := wiki.Run(runCtx, deps, param, inputs)
	if err != nil {
		return nil, fmt.Errorf("%w: native wiki compile: %v", ErrMemoryWikiCompileFailed, err)
	}
	if err := runCtx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMemoryWikiCompileFailed, err)
	}

	rawByID := make(map[string]memoryWikiRawRecord, len(records))
	for _, record := range records {
		rawByID[record.RawID] = record
	}
	rawSources := make([]MemoryWikiRawSource, 0, len(records))
	rawInfo := make(map[string]MemoryWikiRawSource, len(records))
	addRawSource := func(record memoryWikiRawRecord) {
		if _, exists := rawInfo[record.RawID]; exists {
			return
		}
		source := MemoryWikiRawSource{
			RawID: record.RawID, Host: canonicalHost, SessionID: sessionID,
			AgentID: record.Message.AgentID, ValidAt: record.ValidAt,
			TurnCount: len(record.Message.turns()),
		}
		for i := 1; i <= source.TurnCount; i++ {
			source.TurnIndexes = append(source.TurnIndexes, i)
		}
		rawSources = append(rawSources, source)
		rawInfo[record.RawID] = source
	}
	for _, turn := range turns {
		if record, ok := rawByID[turn.Raw.RawID]; ok {
			addRawSource(record)
		}
	}
	for _, record := range records {
		addRawSource(record)
	}
	excludedSelf := 0
	for _, turn := range turns {
		excludedSelf += turn.ExcludedSelf
	}
	result := &MemoryWikiCompileResult{
		MemoryID:                mem.ID,
		Host:                    canonicalHost,
		SessionID:               sessionID,
		DocumentID:              docID,
		Language:                language.Code,
		LanguageSource:          language.Source,
		Pages:                   []MemoryWikiPageCandidate{},
		RawSources:              rawSources,
		Chunks:                  chunkRecords,
		TurnCount:               len(turns),
		ChunkCount:              len(chunks),
		ExcludedSelfRecallItems: excludedSelf,
		AmbiguousReferenceCount: ambiguous,
	}
	chunkLookup := make(map[string]*MemoryWikiChunk, len(chunkRecords))
	for i := range chunkRecords {
		chunkLookup[chunkRecords[i].ID] = &chunkRecords[i]
	}
	type pendingSection struct {
		candidate MemoryWikiSectionCandidate
		parentID  string
		pageSlug  string
	}
	var pendingSections []pendingSection
	pageIndexBySlug := map[string]int{}
	pageIndexByProduct := map[string]int{}
	for i := range outputs.Products {
		product := &outputs.Products[i]
		product.Kind = template.Kind
		product.TemplateID = template.ID
		product.Variant = kccommon.VariantWiki
		if len(product.Vector) == 0 {
			return nil, fmt.Errorf("%w: product %s is missing its vector", ErrMemoryWikiCompileFailed, product.ID)
		}
		kind := memoryWikiMetaString(product.Meta, "kind")
		sourceChunks := kccommon.MetaStringSlice(product.Meta, "source_chunk_ids")
		refs := memoryWikiSourceRefsForChunks(sourceChunks, chunkLookup, rawInfo, mem.ID, canonicalHost, sessionID)
		switch kind {
		case "page":
			slug := memoryWikiMetaString(product.Meta, "slug")
			if slug == "" {
				slug = product.ID
			}
			rawMarkdown := memoryWikiMetaString(product.Meta, "content_md_raw")
			if rawMarkdown == "" {
				rawMarkdown = product.Content
			}
			candidate := MemoryWikiPageCandidate{
				ProductID:        product.ID,
				Slug:             slug,
				Title:            memoryWikiMetaString(product.Meta, "title"),
				PageType:         memoryWikiMetaString(product.Meta, "page_type"),
				Topic:            memoryWikiMetaString(product.Meta, "topic"),
				Summary:          memoryWikiMetaString(product.Meta, "summary"),
				Markdown:         product.Content,
				MarkdownRaw:      rawMarkdown,
				Outlinks:         kccommon.MetaStringSlice(product.Meta, "outlinks"),
				RelatedKBPages:   kccommon.MetaStringSlice(product.Meta, "related_kb_pages"),
				EntityNames:      kccommon.MetaStringSlice(product.Meta, "entity_names"),
				PlanGroup:        memoryWikiMetaString(product.Meta, "plan_group"),
				Sources:          refs,
				Vector:           append([]float32(nil), product.Vector...),
				VectorDimensions: len(product.Vector),
			}
			index := len(result.Pages)
			result.Pages = append(result.Pages, candidate)
			pageIndexBySlug[slug] = index
			pageIndexByProduct[product.ID] = index
		case "section":
			candidate := MemoryWikiSectionCandidate{
				ProductID:        product.ID,
				Slug:             memoryWikiMetaString(product.Meta, "slug"),
				Title:            memoryWikiMetaString(product.Meta, "title"),
				Content:          product.Content,
				Level:            memoryWikiMetaInt(product.Meta, "section_level"),
				Index:            memoryWikiMetaInt(product.Meta, "section_index"),
				PageSlug:         memoryWikiMetaString(product.Meta, "page_slug"),
				PageTitle:        memoryWikiMetaString(product.Meta, "page_title"),
				PageType:         memoryWikiMetaString(product.Meta, "page_type"),
				Sources:          refs,
				Vector:           append([]float32(nil), product.Vector...),
				VectorDimensions: len(product.Vector),
			}
			pendingSections = append(pendingSections, pendingSection{
				candidate: candidate,
				parentID:  product.ParentID,
				pageSlug:  candidate.PageSlug,
			})
		}
	}
	for _, pending := range pendingSections {
		index, ok := pageIndexByProduct[pending.parentID]
		if !ok {
			index, ok = pageIndexBySlug[pending.pageSlug]
		}
		if !ok {
			continue
		}
		result.Pages[index].Sections = append(result.Pages[index].Sections, pending.candidate)
	}
	for i := range result.Pages {
		sort.SliceStable(result.Pages[i].Sections, func(a, b int) bool {
			if result.Pages[i].Sections[a].Index != result.Pages[i].Sections[b].Index {
				return result.Pages[i].Sections[a].Index < result.Pages[i].Sections[b].Index
			}
			return result.Pages[i].Sections[a].ProductID < result.Pages[i].Sections[b].ProductID
		})
	}
	result.ZeroOutput = len(result.Pages) == 0
	return result, nil
}

func memoryWikiDocumentID(memoryID, host, sessionID string) string {
	sum := sha256.Sum256([]byte(memoryID + "\x00" + host + "\x00" + sessionID))
	return "memory-wiki:" + hex.EncodeToString(sum[:8])
}

func (s *MemoryService) loadMemoryWikiRawRecords(ctx context.Context, mem *entity.Memory, host, sessionID string) ([]memoryWikiRawRecord, error) {
	filter := map[string]interface{}{
		"memory_id":    []string{mem.ID},
		"message_type": []string{"raw"},
		"session_id":   []string{sessionID},
		"host":         []string{host},
		"status":       1,
		"must_not": []interface{}{
			map[string]interface{}{"exists": "forget_at"},
		},
	}
	fields := []string{
		"message_id", "memory_id", "session_id", "message_type", "valid_at", "valid_at_flt",
		"mentioned_at", "forget_at", "status", "raw_input_json", "content",
	}
	switch engine.Type(s.docEngine) {
	case engine.EngineInfinity:
		fields = append(fields, "origin_kwd", "host_kwd")
	default:
		fields = append(fields, "origin", "host")
	}
	search := enginetypes.SearchRequest{
		IndexNames:   memorySearchIndexNames([]*entity.Memory{mem}, s.docEngine),
		Limit:        maxMessageLimit,
		SelectFields: fields,
		Filter:       filter,
		OrderBy:      (&enginetypes.OrderByExpr{}).Desc("valid_at").Desc("message_id"),
	}
	seenRaw := make(map[int64]struct{})
	var rawIDs []int64
	var records []memoryWikiRawRecord
	for offset := 0; ; offset += search.Limit {
		if offset > memoryWikiMaxSourceRows {
			return nil, fmt.Errorf("%w: session has too many Raw records", ErrMemoryWikiInputInvalid)
		}
		page := search
		page.Offset = offset
		result, err := s.docEngine.Search(ctx, &page)
		if err != nil {
			return nil, fmt.Errorf("%w: search saved Hook Raw: %v", ErrMemoryWikiSourceUnavailable, err)
		}
		if result == nil || len(result.Chunks) == 0 {
			break
		}
		for _, row := range result.Chunks {
			if row == nil || !memoryRecordVisible(row) {
				continue
			}
			if strings.ToLower(strings.TrimSpace(memoryStringParam(row["message_type"]))) != "raw" {
				continue
			}
			if mid := strings.TrimSpace(memoryStringParam(row["memory_id"])); mid != "" && mid != mem.ID {
				continue
			}
			if rowSession := strings.TrimSpace(memoryStringParam(row["session_id"])); rowSession != "" && rowSession != sessionID {
				continue
			}
			if rowHost := memoryWikiRowHost(row); rowHost != "" && !strings.EqualFold(rowHost, host) {
				continue
			}
			if memoryRecordOrigin(row) != memorypkg.OriginHook {
				continue
			}
			rawIDNum, ok := memoryRecordNumericID(row)
			if !ok || rawIDNum <= 0 {
				return nil, fmt.Errorf("%w: saved Hook Raw has no valid raw id", ErrMemoryWikiInputInvalid)
			}
			if _, dup := seenRaw[rawIDNum]; dup {
				continue
			}
			rawInput := strings.TrimSpace(memoryStringParam(row["raw_input_json"]))
			if rawInput == "" {
				return nil, fmt.Errorf("%w: saved Hook Raw %d is missing structured turn input", ErrMemoryWikiInputInvalid, rawIDNum)
			}
			var msg MemoryMessage
			if err := json.Unmarshal([]byte(rawInput), &msg); err != nil {
				return nil, fmt.Errorf("%w: decode saved Hook Raw %d: %v", ErrMemoryWikiInputInvalid, rawIDNum, err)
			}
			if strings.TrimSpace(msg.SessionID) != sessionID {
				return nil, fmt.Errorf("%w: saved Hook Raw %d session does not match scope", ErrMemoryWikiInputInvalid, rawIDNum)
			}
			if msg.Host != "" && !strings.EqualFold(strings.TrimSpace(msg.Host), host) {
				return nil, fmt.Errorf("%w: saved Hook Raw %d host does not match scope", ErrMemoryWikiInputInvalid, rawIDNum)
			}
			if msg.Origin != "" && !strings.EqualFold(strings.TrimSpace(msg.Origin), memorypkg.OriginHook) {
				return nil, fmt.Errorf("%w: saved Hook Raw %d is not hook origin", ErrMemoryWikiInputInvalid, rawIDNum)
			}
			if len(msg.turns()) == 0 {
				return nil, fmt.Errorf("%w: saved Hook Raw %d has no turns", ErrMemoryWikiInputInvalid, rawIDNum)
			}
			validAtTime, hasValid := memorySessionRowTime(row)
			record := memoryWikiRawRecord{
				RawID:       strconv.FormatInt(rawIDNum, 10),
				RawIDNum:    rawIDNum,
				Message:     msg,
				ValidAt:     strings.TrimSpace(memoryStringParam(row["valid_at"])),
				ValidAtTime: validAtTime,
				HasValid:    hasValid,
			}
			seenRaw[rawIDNum] = struct{}{}
			rawIDs = append(rawIDs, rawIDNum)
			records = append(records, record)
		}
		if len(result.Chunks) < page.Limit {
			break
		}
		if result.Total > 0 && int64(offset+len(result.Chunks)) >= result.Total {
			break
		}
	}
	if len(records) == 0 {
		return nil, nil
	}
	hidden, err := s.hiddenRawSources(ctx, mem.ID, rawIDs)
	if err != nil {
		return nil, fmt.Errorf("%w: check Raw visibility: %v", ErrMemoryWikiSourceUnavailable, err)
	}
	visible := records[:0]
	for _, record := range records {
		if hidden[record.RawIDNum] {
			continue
		}
		visible = append(visible, record)
	}
	return visible, nil
}

func memoryWikiRowHost(row map[string]interface{}) string {
	for _, key := range []string{"host", "host_kwd"} {
		if value, ok := row[key]; ok {
			if host := strings.TrimSpace(memoryStringParam(value)); host != "" {
				return host
			}
		}
	}
	return ""
}

func memoryWikiTurnsFromRecords(records []memoryWikiRawRecord) []memoryWikiTurn {
	seen := make(map[string]struct{})
	var turns []memoryWikiTurn
	for _, record := range records {
		for i, turn := range record.Message.turns() {
			turnIndex := i + 1
			key := record.RawID + "\x00" + strconv.Itoa(turnIndex)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			at, display, ok := memoryWikiTurnClock(turn, record)
			if !ok {
				at = record.ValidAtTime
				display = record.ValidAt
			}
			turns = append(turns, memoryWikiTurn{
				Raw:            record,
				TurnIndex:      turnIndex,
				Original:       turn,
				At:             at,
				HasTime:        ok || record.HasValid,
				ConversationAt: display,
			})
		}
	}
	sort.SliceStable(turns, func(i, j int) bool {
		a, b := turns[i], turns[j]
		if a.HasTime && b.HasTime {
			if !a.At.Equal(b.At) {
				return a.At.Before(b.At)
			}
		}
		if a.Raw.RawIDNum != b.Raw.RawIDNum {
			return a.Raw.RawIDNum < b.Raw.RawIDNum
		}
		return a.TurnIndex < b.TurnIndex
	})
	return turns
}

func memoryWikiTurnClock(turn MemoryTurn, record memoryWikiRawRecord) (time.Time, string, bool) {
	clock := parseMemoryConversationClock(turn.CreatedAt, turn.OriginalConversationAt)
	if clock.valid {
		display := strings.TrimSpace(turn.OriginalConversationAt)
		if display == "" {
			display = strings.TrimSpace(turn.CreatedAt)
		}
		if display == "" {
			display = clock.at.Format(time.RFC3339)
		}
		return clock.at, display, true
	}
	if record.HasValid {
		return record.ValidAtTime, record.ValidAt, true
	}
	return time.Time{}, "", false
}

func memoryWikiTurnToPkg(turn MemoryTurn) memorypkg.Turn {
	return memorypkg.Turn{
		UserInput:        turn.UserInput,
		AgentResponse:    turn.AgentResponse,
		Progress:         turn.Progress,
		ConversationAt:   firstMemoryWikiNonEmpty(turn.OriginalConversationAt, turn.CreatedAt),
		Execution:        turn.Execution,
		ExecutionOmitted: turn.ExecutionOmitted,
		Attachments:      turn.Attachments,
		TurnStatus:       turn.TurnStatus,
	}
}

func memoryWikiRenderTurn(turn memoryWikiTurn) (string, int) {
	redacted := memorypkg.RedactTurn(memoryWikiTurnToPkg(turn.Original))
	var lines []string
	if strings.TrimSpace(turn.ConversationAt) != "" {
		lines = append(lines, "Conversation time: "+strings.TrimSpace(turn.ConversationAt))
	}
	if strings.TrimSpace(turn.AmbiguousRef) != "" {
		lines = append(lines, "Reference Note: "+strings.TrimSpace(turn.AmbiguousRef))
	}
	if strings.TrimSpace(redacted.UserInput) != "" {
		lines = append(lines, "User Input: "+redacted.UserInput)
	}
	if attachments := memoryWikiRenderAttachments(redacted.Attachments); attachments != "" {
		lines = append(lines, "User Attachments: "+attachments)
	}
	excluded := 0
	selected := make([]memorypkg.ExecutionItem, 0, len(redacted.Execution))
	signatures := make([]string, 0, len(redacted.Execution))
	for _, item := range redacted.Execution {
		if memorypkg.IsSelfMemoryRecall(item) {
			excluded++
			continue
		}
		signature := memoryWikiExecutionSignature(item)
		if n := len(selected); n > 0 && signatures[n-1] == signature {
			count := max(1, selected[n-1].RepeatCount) + max(1, item.RepeatCount)
			selected[n-1].RepeatCount = count
			continue
		}
		selected = append(selected, item)
		signatures = append(signatures, signature)
	}
	if len(selected) > 0 || redacted.ExecutionOmitted > 0 || excluded > 0 {
		lines = append(lines, "Execution Evidence (actual tool/action results; trust status over Agent claims):")
		for _, item := range selected {
			lines = append(lines, "- "+memorypkg.RenderExecutionLine(item))
		}
		if redacted.ExecutionOmitted > 0 {
			lines = append(lines, fmt.Sprintf("- [omitted] %d execution item(s) omitted at capture", redacted.ExecutionOmitted))
		}
		if excluded > 0 {
			lines = append(lines, fmt.Sprintf("- [excluded] %d self-recall item(s) omitted (not independent evidence)", excluded))
		}
	}
	status := strings.TrimSpace(redacted.TurnStatus)
	if status == "" {
		status = memorypkg.TurnStatusCompleted
	}
	if status == memorypkg.TurnStatusInterrupted {
		if progress := memoryWikiProgressLines(redacted.Progress); len(progress) > 0 {
			lines = append(lines, "Assistant Progress:")
			for _, line := range progress {
				lines = append(lines, "- "+line)
			}
		}
	}
	lines = append(lines, "Turn Status: "+status)
	if strings.TrimSpace(redacted.AgentResponse) != "" {
		lines = append(lines, "Agent Response: "+redacted.AgentResponse)
	} else if status == memorypkg.TurnStatusInterrupted {
		lines = append(lines, "Agent Response: [not available — turn interrupted; outcome unknown]")
	} else {
		lines = append(lines, "Agent Response: [empty]")
	}
	return strings.Join(lines, "\n"), excluded
}

func memoryWikiExecutionSignature(item memorypkg.ExecutionItem) string {
	item.RepeatCount = 0
	encoded, _ := json.Marshal(item)
	return string(encoded)
}

func memoryWikiProgressLines(progress []string) []string {
	if len(progress) == 0 {
		return nil
	}
	lines := make([]string, 0, len(progress))
	for _, line := range progress {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if len(lines) > 0 && lines[len(lines)-1] == line {
			continue
		}
		lines = append(lines, line)
	}
	if len(lines) > 6 {
		lines = lines[len(lines)-6:]
	}
	return lines
}

func memoryWikiRenderAttachments(attachments []memorypkg.Attachment) string {
	parts := make([]string, 0, len(attachments))
	for _, att := range attachments {
		var details []string
		if att.Count > 0 {
			details = append(details, fmt.Sprintf("count=%d", att.Count))
		}
		if strings.TrimSpace(att.Filename) != "" {
			details = append(details, strings.TrimSpace(att.Filename))
		}
		if strings.TrimSpace(att.MimeType) != "" {
			details = append(details, strings.TrimSpace(att.MimeType))
		}
		if strings.TrimSpace(att.Note) != "" {
			details = append(details, "note: "+strings.TrimSpace(att.Note))
		}
		if len(details) > 0 {
			parts = append(parts, strings.Join(details, ", "))
		}
	}
	return strings.Join(parts, "; ")
}

func prepareMemoryWikiContext(turns []memoryWikiTurn, tok kccommon.Tokenizer) int {
	ambiguous := 0
	for i := range turns {
		turns[i].Context = ""
		turns[i].Dependencies = nil
		turns[i].AmbiguousRef = ""
		redacted := memorypkg.RedactTurn(memoryWikiTurnToPkg(turns[i].Original))
		ordinal, phrase := parseMemoryWikiOrdinalReference(redacted.UserInput)
		if ordinal <= 0 {
			continue
		}
		type candidate struct {
			items []string
			key   string
			turn  int
		}
		byKey := map[string]candidate{}
		var keys []string
		start := max(0, i-memoryWikiContextWindow)
		for j := i - 1; j >= start; j-- {
			prior := memorypkg.RedactTurn(memoryWikiTurnToPkg(turns[j].Original))
			for _, text := range []string{prior.UserInput, prior.AgentResponse} {
				for _, items := range parseMemoryWikiEnumeratedLists(text) {
					if len(items) < ordinal {
						continue
					}
					key := memoryWikiListKey(items)
					if _, exists := byKey[key]; exists {
						continue
					}
					byKey[key] = candidate{items: items, key: key, turn: j}
					keys = append(keys, key)
				}
			}
		}
		if len(keys) == 0 {
			turns[i].AmbiguousRef = fmt.Sprintf("The reference %q has no matching earlier candidate list in this session; do not guess what it refers to.", phrase)
			turns[i].Text, turns[i].ExcludedSelf = memoryWikiRenderTurn(turns[i])
			continue
		}
		if len(keys) > 1 {
			ambiguous++
			labels := make([]string, 0, len(keys))
			for _, key := range keys {
				cand := byKey[key]
				prior := turns[cand.turn]
				labels = append(labels, fmt.Sprintf("Raw %s Turn %d", prior.Raw.RawID, prior.TurnIndex))
			}
			turns[i].AmbiguousRef = fmt.Sprintf("The reference %q matches multiple earlier candidate lists (%s); the choice is unconfirmed. Do not assume which list or item was chosen.", phrase, strings.Join(labels, "; "))
			turns[i].Text, turns[i].ExcludedSelf = memoryWikiRenderTurn(turns[i])
			continue
		}
		cand := byKey[keys[0]]
		prior := &turns[cand.turn]
		prelude := buildMemoryWikiContextPrelude(*prior, phrase, tok)
		if prelude == "" {
			continue
		}
		turns[i].Context = prelude
		turns[i].Dependencies = []MemoryWikiChunkDependency{{
			RawID:          prior.Raw.RawID,
			TurnIndex:      prior.TurnIndex,
			ConversationAt: prior.ConversationAt,
		}}
	}
	return ambiguous
}

func buildMemoryWikiContextPrelude(prior memoryWikiTurn, phrase string, tok kccommon.Tokenizer) string {
	prefix := fmt.Sprintf("Earlier conversation context (dependency only — do not treat as new independent evidence):\nSource: Memory Raw %s · Host %s · Session %s · Turn %d · %s\nCurrent reference: %q\n",
		prior.Raw.RawID, prior.Raw.Message.Host, prior.Raw.Message.SessionID, prior.TurnIndex, prior.ConversationAt, phrase)
	prefixTokens := memoryWikiTokenCount(tok, prefix)
	available := memoryWikiContextTokenCap - prefixTokens
	if available < 80 {
		return ""
	}
	body := strings.TrimSpace(prior.Text)
	if body == "" {
		return ""
	}
	if memoryWikiTokenCount(tok, body) > available {
		body = memoryWikiContextExcerpt(body, available, tok)
	}
	body = strings.TrimSpace(body)
	if body == "" {
		return ""
	}
	prelude := prefix + body + "\n"
	if memoryWikiTokenCount(tok, prelude) > memoryWikiContextTokenCap {
		prelude = truncateMemoryWikiTextToTokens(prelude, memoryWikiContextTokenCap, tok)
	}
	return prelude
}

func memoryWikiContextExcerpt(text string, budget int, tok kccommon.Tokenizer) string {
	lines := strings.Split(text, "\n")
	var selected []string
	for _, line := range lines {
		if len(parseMemoryWikiMarkers(line)) > 0 || strings.HasPrefix(strings.TrimSpace(line), "User Input:") {
			selected = append(selected, line)
		}
	}
	if len(selected) == 0 {
		selected = lines
	}
	var out []string
	used := 0
	for _, line := range selected {
		lineTokens := memoryWikiTokenCount(tok, line+"\n")
		if used+lineTokens > budget {
			if len(out) == 0 {
				out = append(out, truncateMemoryWikiTextToTokens(line, budget, tok))
			}
			break
		}
		out = append(out, line)
		used += lineTokens
	}
	if len(out) < len(selected) {
		out = append(out, "[context excerpt truncated; the full prior turn remains in its own Raw chunk]")
	}
	return strings.Join(out, "\n")
}

func parseMemoryWikiOrdinalReference(text string) (int, string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, ""
	}
	for _, pattern := range []*regexp.Regexp{
		memoryWikiOrdinalZhRe,
		memoryWikiOrdinalZhSelectRe,
		memoryWikiOrdinalEnSelectRe,
		memoryWikiOrdinalEnOptionRe,
	} {
		match := pattern.FindStringSubmatch(text)
		if len(match) < 2 {
			if pattern == memoryWikiOrdinalZhRe && strings.Contains(text, "前者") {
				return 1, "前者"
			}
			if pattern == memoryWikiOrdinalZhRe && strings.Contains(text, "后者") {
				return 2, "后者"
			}
			continue
		}
		if ordinal := parseMemoryWikiOrdinalValue(match[1]); ordinal > 0 {
			return ordinal, match[0]
		}
	}
	return 0, ""
}

var (
	memoryWikiOrdinalZhRe       = regexp.MustCompile(`第\s*([0-9一二三四五六七八九十]+)\s*(?:个|项|位|号|条)`)
	memoryWikiOrdinalZhSelectRe = regexp.MustCompile(`(?:选择|选|挑|定|要|取)\s*第?\s*([0-9一二三四五六七八九十]+)(?:\s|$|[，,。.；;])`)
	memoryWikiOrdinalEnSelectRe = regexp.MustCompile(`(?i)\b(?:choose|pick|select|take|go with|use)\b[^\n.!?]{0,20}\b(?:the\s+)?(first|second|third|fourth|fifth|1st|2nd|3rd|4th|5th|option\s*[1-9]|number\s*[1-9])\b`)
	memoryWikiOrdinalEnOptionRe = regexp.MustCompile(`(?i)\b(?:the\s+)?(first|second|third|fourth|fifth|1st|2nd|3rd|4th|5th)\s+(?:one|option|item|choice)\b|\boption\s*([1-9])\b|\bnumber\s*([1-9])\b`)
	memoryWikiMarkerRe          = regexp.MustCompile(`(?:^|[\s，,;；:：（(])(?:(\d{1,2})[.、)）：:]|([①-⑳])|([一二三四五六七八九十])[、.)）：:]|\((\d{1,2})\))`)
	memoryWikiListDelimRe       = regexp.MustCompile(`[\s，,;；。.!?！？]+$`)
)

func parseMemoryWikiOrdinalValue(raw string) int {
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" {
		return 0
	}
	if ordinal, ok := memoryWikiWordOrdinal(raw); ok {
		return ordinal
	}
	raw = strings.TrimPrefix(raw, "option")
	raw = strings.TrimPrefix(raw, "number")
	raw = strings.TrimSpace(raw)
	if ordinal, err := strconv.Atoi(raw); err == nil && ordinal >= 1 && ordinal <= 20 {
		return ordinal
	}
	return memoryWikiChineseOrdinal(raw)
}

func memoryWikiWordOrdinal(raw string) (int, bool) {
	switch raw {
	case "first", "1st":
		return 1, true
	case "second", "2nd":
		return 2, true
	case "third", "3rd":
		return 3, true
	case "fourth", "4th":
		return 4, true
	case "fifth", "5th":
		return 5, true
	case "sixth", "6th":
		return 6, true
	case "seventh", "7th":
		return 7, true
	case "eighth", "8th":
		return 8, true
	case "ninth", "9th":
		return 9, true
	case "tenth", "10th":
		return 10, true
	default:
		return 0, false
	}
}

func memoryWikiChineseOrdinal(raw string) int {
	values := map[rune]int{'一': 1, '二': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
	runes := []rune(raw)
	if len(runes) == 1 {
		if runes[0] == '十' {
			return 10
		}
		return values[runes[0]]
	}
	if len(runes) == 2 && runes[0] == '十' {
		return 10 + values[runes[1]]
	}
	if len(runes) == 2 && runes[1] == '十' {
		return values[runes[0]] * 10
	}
	return 0
}

func parseMemoryWikiEnumeratedLists(text string) [][]string {
	markers := memoryWikiMarkerPositions(text)
	if len(markers) == 0 {
		return nil
	}
	var out [][]string
	var current []string
	lastValue := 0
	flush := func() {
		if len(current) >= 2 {
			out = append(out, append([]string(nil), current...))
		}
		current = nil
		lastValue = 0
	}
	for idx, marker := range markers {
		if marker.value == 1 {
			flush()
			current = nil
			lastValue = 1
		} else if marker.value == lastValue+1 {
			lastValue = marker.value
		} else {
			flush()
			lastValue = 0
			continue
		}
		end := len(text)
		if idx+1 < len(markers) {
			end = markers[idx+1].start
		}
		item := strings.TrimSpace(text[marker.end:end])
		item = strings.TrimSpace(memoryWikiListDelimRe.ReplaceAllString(item, ""))
		if item == "" {
			continue
		}
		current = append(current, item)
	}
	flush()
	return out
}

type memoryWikiMarker struct {
	start int
	end   int
	value int
}

func memoryWikiMarkerPositions(text string) []memoryWikiMarker {
	matches := memoryWikiMarkerRe.FindAllStringSubmatchIndex(text, -1)
	out := make([]memoryWikiMarker, 0, len(matches))
	for _, match := range matches {
		if len(match) < 10 {
			continue
		}
		value := 0
		if match[2] >= 0 {
			value, _ = strconv.Atoi(text[match[2]:match[3]])
		} else if match[4] >= 0 {
			value = memoryWikiCircledOrdinal(text[match[4]:match[5]])
		} else if match[6] >= 0 {
			value = memoryWikiChineseOrdinal(text[match[6]:match[7]])
		} else if match[8] >= 0 {
			value, _ = strconv.Atoi(text[match[8]:match[9]])
		}
		if value <= 0 {
			continue
		}
		out = append(out, memoryWikiMarker{start: match[0], end: match[1], value: value})
	}
	return out
}

func parseMemoryWikiMarkers(line string) []memoryWikiMarker {
	return memoryWikiMarkerPositions(line)
}

func memoryWikiCircledOrdinal(raw string) int {
	runes := []rune(raw)
	if len(runes) != 1 {
		return 0
	}
	return int(runes[0]-'①') + 1
}

func memoryWikiListKey(items []string) string {
	normalized := make([]string, len(items))
	for i, item := range items {
		normalized[i] = strings.ToLower(strings.Join(strings.Fields(item), " "))
	}
	return strings.Join(normalized, "\x00")
}

func resolveMemoryWikiLanguage(turns []memoryWikiTurn) memoryWikiLanguage {
	explicitCode := ""
	for _, turn := range turns {
		redacted := memorypkg.RedactTurn(memoryWikiTurnToPkg(turn.Original))
		if code := detectExplicitMemoryWikiLanguage(redacted.UserInput); code != "" {
			explicitCode = code
		}
	}
	if explicitCode != "" {
		return newMemoryWikiLanguage(explicitCode, "explicit_user")
	}
	var userTexts []string
	var sourceTexts []string
	userHasLetters := false
	for _, turn := range turns {
		redacted := memorypkg.RedactTurn(memoryWikiTurnToPkg(turn.Original))
		userTexts = append(userTexts, redacted.UserInput)
		if memoryWikiHasLetters(redacted.UserInput) {
			userHasLetters = true
		}
		sourceTexts = append(sourceTexts, memoryWikiTurnContentText(redacted))
	}
	if code := detectPrimaryMemoryWikiLanguage(strings.Join(userTexts, "\n")); code != "" {
		return newMemoryWikiLanguage(code, "user_primary")
	}
	// If the user wrote something but the small script heuristic cannot name
	// its language, do not guess English or jump over the user's language:
	// let the model judge from the conversation and source text.
	if !userHasLetters {
		if code := detectPrimaryMemoryWikiLanguage(strings.Join(sourceTexts, "\n")); code != "" {
			return newMemoryWikiLanguage(code, "source_primary")
		}
	}
	return newMemoryWikiLanguage("", "model_judgment")
}

func newMemoryWikiLanguage(code, source string) memoryWikiLanguage {
	return memoryWikiLanguage{
		Code:      code,
		Source:    source,
		Directive: memoryWikiLanguageDirective(code),
	}
}

func memoryWikiTurnContentText(turn memorypkg.Turn) string {
	var b strings.Builder
	b.WriteString(turn.UserInput)
	b.WriteByte('\n')
	b.WriteString(turn.AgentResponse)
	for _, line := range turn.Progress {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	for _, att := range turn.Attachments {
		b.WriteByte('\n')
		b.WriteString(att.Note)
	}
	for _, item := range turn.Execution {
		b.WriteByte('\n')
		b.WriteString(item.Summary)
		b.WriteByte(' ')
		b.WriteString(item.Output)
		b.WriteByte(' ')
		b.WriteString(item.Question)
		b.WriteByte(' ')
		b.WriteString(item.Decision)
	}
	return b.String()
}

func detectExplicitMemoryWikiLanguage(text string) string {
	bestEnd := -1
	bestCode := ""
	for _, rule := range memoryWikiExplicitLanguageRules {
		for _, match := range rule.re.FindAllStringSubmatchIndex(text, -1) {
			if len(match) < 4 || match[2] < 0 || match[3] < 0 {
				continue
			}
			label := cleanMemoryWikiLanguageLabel(text[match[2]:match[3]])
			if !looksLikeMemoryWikiLanguageLabel(label) {
				continue
			}
			if rule.checkArtifactFollow && memoryWikiArtifactFollows(text, match[1]) {
				continue
			}
			if rule.checkSegmentArtifact && memoryWikiSegmentLooksLikeArtifact(text[match[0]:match[1]]) {
				continue
			}
			code := normalizeMemoryWikiLanguageCode(label)
			if code == "" {
				continue
			}
			if match[1] >= bestEnd {
				bestEnd = match[1]
				bestCode = code
			}
		}
	}
	return bestCode
}

const memoryWikiLanguageTokenPattern = `(?:[\p{Han}]{1,8}(?:文|语|語|话|話)|[A-Za-z][A-Za-z\-]{0,20}(?:[ \t]+[A-Za-z][A-Za-z\-]{0,20}){0,3}|[\p{Hiragana}\p{Katakana}\p{Hangul}\p{Cyrillic}\p{Arabic}\p{Greek}\p{Hebrew}\p{Thai}\p{Devanagari}][\p{L}\p{M}\-]{0,20})`

const (
	memoryWikiZhOrganizeVerb  = `(?:整理|總結|总结|歸納|归纳|組織|组织|成文|彙編|汇编|記錄|记录)`
	memoryWikiZhWriteVerb     = `(?:寫|写|撰寫|撰写|編寫|编写|起草|生成|輸出|输出)`
	memoryWikiZhKnowledgeNoun = `(?:知識|知识|頁面|页面|Wiki|wiki|詞條|词条|條目|条目|筆記|笔记|知識庫|知识库|記憶頁|记忆页)`
	memoryWikiZhLanguageMeta  = `(?:知識整理|知识整理|整理|輸出|输出|成文|頁面|页面|知識|知识|Wiki|wiki)(?:語言|语言)`
	memoryWikiZhRewriteVerb   = `(?:整理|總結|总结|歸納|归纳|轉寫|转写|輸出|输出|寫成|写成|寫為|写为)`
)

type memoryWikiExplicitLanguageRule struct {
	re                   *regexp.Regexp
	checkArtifactFollow  bool
	checkSegmentArtifact bool
}

var memoryWikiExplicitLanguageRules = []memoryWikiExplicitLanguageRule{
	// Chinese knowledge-organization instructions. Write/draft verbs only count
	// when followed by a knowledge target (page/wiki/notes), so "用英文写邮件"
	// stays an artifact-language request.
	{re: regexp.MustCompile(`(?i)(?:用|以|按|使用)\s*(` + memoryWikiLanguageTokenPattern + `)\s*(?:來|来)?\s*` + memoryWikiZhOrganizeVerb), checkArtifactFollow: true},
	{re: regexp.MustCompile(`(?i)(?:用|以|按|使用)\s*(` + memoryWikiLanguageTokenPattern + `)\s*(?:來|来)?\s*` + memoryWikiZhWriteVerb + `\s*(?:這個|这个|這份|这份|該|该|這|这|本|一份)?\s*` + memoryWikiZhKnowledgeNoun)},
	{re: regexp.MustCompile(`(?i)` + memoryWikiZhRewriteVerb + `\s*(?:成|為|为|到)?\s*(` + memoryWikiLanguageTokenPattern + `)`), checkArtifactFollow: true},
	{re: regexp.MustCompile(`(?i)` + memoryWikiZhLanguageMeta + `\s*[:：=]\s*(` + memoryWikiLanguageTokenPattern + `)`)},
	{re: regexp.MustCompile(`(?i)(?:请|麻烦)?\s*(?:用|以|按|使用)\s*(` + memoryWikiLanguageTokenPattern + `)\s*(?:[，,。.;；!?！？]|$)`)},
	// English knowledge-organization instructions. Write-like verbs require an
	// explicit knowledge object, so "write an email in English" is ignored.
	{re: regexp.MustCompile(`(?i)\b(?:write|draft|compose|create|produce|generate|output)\s+(?:the\s+|this\s+|these\s+|all\s+)?(?:knowledge|wiki(?:\s+page)?|pages?|notes?|memory\s+pages?|knowledge\s+pages?|entries?)\b[^\n.!?]{0,60}?\b(?:in|using)\s+(` + memoryWikiLanguageTokenPattern + `)`)},
	{re: regexp.MustCompile(`(?i)\b(?:organize|organise|summarize|summarise|compile|record|format|structure)\b[^\n.!?]{0,60}?\b(?:in|using)\s+(` + memoryWikiLanguageTokenPattern + `)`), checkSegmentArtifact: true},
	{re: regexp.MustCompile(`(?i)\b(?:please\s+)?(?:write|organize|organise|summarize|summarise|compile)\s+(?:in|using)\s+(` + memoryWikiLanguageTokenPattern + `)`)},
	{re: regexp.MustCompile(`(?i)\b(?:use|using)\s+(` + memoryWikiLanguageTokenPattern + `)\s+(?:(?:for|to)\s+(?:the\s+)?(?:wiki|pages?|knowledge|notes?)|to\s+(?:organize|organise|summarize|summarise|compile|record))\b`)},
	{re: regexp.MustCompile(`(?i)\b(?:knowledge|wiki|page|note|output|writing)\s+language\s*[:=]\s*(` + memoryWikiLanguageTokenPattern + `)`)},
}

var memoryWikiNonLanguageLabelWords = map[string]struct{}{
	"way": {}, "ways": {}, "style": {}, "format": {}, "manner": {}, "form": {},
	"detail": {}, "details": {}, "clear": {}, "simple": {}, "short": {}, "brief": {},
	"plain": {}, "general": {}, "standard": {}, "better": {}, "good": {}, "fast": {},
	"order": {}, "quickly": {}, "properly": {}, "correctly": {}, "normal": {}, "nice": {},
	"neat": {}, "email": {}, "emails": {}, "mail": {}, "letter": {}, "letters": {},
	"report": {}, "reports": {}, "story": {}, "stories": {}, "article": {}, "articles": {},
	"essay": {}, "poem": {}, "message": {}, "messages": {}, "draft": {}, "drafts": {},
}

var memoryWikiArtifactEnglishWords = []string{
	"email", "e-mail", "letter", "story", "article", "report", "essay", "poem", "message", "draft",
}

var memoryWikiArtifactChineseWords = []string{
	"邮件", "信件", "文章", "故事", "小说", "诗歌", "报告", "短信", "贺卡", "演讲稿", "文案",
}

func cleanMemoryWikiLanguageLabel(label string) string {
	label = strings.TrimSpace(label)
	label = strings.Trim(label, " \t\r\n，,。.;；:：!?！？\"'“”‘’()（）[]【】")
	if strings.IndexFunc(label, func(r rune) bool {
		return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || unicode.Is(unicode.Latin, r)
	}) >= 0 {
		return cleanMemoryWikiEnglishLanguageLabel(label)
	}
	return strings.Join(strings.Fields(label), " ")
}

func cleanMemoryWikiEnglishLanguageLabel(label string) string {
	fields := strings.Fields(strings.TrimSpace(label))
	stopAt := map[string]bool{
		"and": true, "or": true, "but": true, "for": true, "to": true, "with": true,
		"while": true, "when": true, "then": true, "so": true, "if": true, "please": true,
		"in": true, "using": true, "by": true, "on": true, "at": true, "as": true,
		"that": true, "this": true, "these": true, "those": true,
	}
	articles := map[string]bool{"the": true, "a": true, "an": true}
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		cleaned := strings.Trim(field, ".,;:!?\"'“”‘’()（）[]【】")
		if cleaned == "" {
			continue
		}
		lower := strings.ToLower(cleaned)
		if len(out) == 0 && articles[lower] {
			continue
		}
		if stopAt[lower] {
			if len(out) > 0 {
				break
			}
			continue
		}
		out = append(out, cleaned)
	}
	for len(out) > 0 && strings.EqualFold(out[len(out)-1], "language") {
		out = out[:len(out)-1]
	}
	return strings.Join(out, " ")
}

func looksLikeMemoryWikiLanguageLabel(label string) bool {
	label = strings.TrimSpace(label)
	if label == "" || len([]rune(label)) > 30 {
		return false
	}
	hasHan, hasLatin, hasOther := false, false, false
	for _, r := range label {
		switch {
		case unicode.Is(unicode.Han, r):
			hasHan = true
		case unicode.Is(unicode.Latin, r):
			hasLatin = true
		case unicode.IsLetter(r):
			hasOther = true
		case r == ' ' || r == '-' || unicode.Is(unicode.Mark, r):
		default:
			return false
		}
	}
	if hasOther {
		return true
	}
	if hasHan && !hasLatin {
		last := []rune(label)[len([]rune(label))-1]
		switch last {
		case '文', '语', '語', '话', '話':
			return true
		default:
			return false
		}
	}
	if hasLatin {
		for _, word := range strings.Fields(strings.ToLower(label)) {
			if _, bad := memoryWikiNonLanguageLabelWords[word]; bad {
				return false
			}
		}
		return len(strings.Fields(label)) <= 4
	}
	return false
}

func normalizeMemoryWikiLanguageCode(label string) string {
	cleaned := cleanMemoryWikiLanguageLabel(label)
	if cleaned == "" {
		return ""
	}
	lower := strings.ToLower(cleaned)
	switch {
	case strings.Contains(cleaned, "繁") || strings.Contains(cleaned, "正體") ||
		strings.Contains(cleaned, "正体") || strings.Contains(lower, "traditional"):
		return "zh-Hant"
	case strings.Contains(cleaned, "简") || strings.Contains(cleaned, "簡") ||
		strings.Contains(lower, "simplified"):
		return "zh-Hans"
	case cleaned == "中文" || cleaned == "汉语" || cleaned == "漢語" ||
		cleaned == "华语" || cleaned == "華語" ||
		lower == "chinese" || lower == "mandarin" || lower == "zh":
		return "zh"
	case cleaned == "英文" || cleaned == "英语" || cleaned == "英語" ||
		lower == "english" || lower == "en":
		return "en"
	default:
		// Keep the user's own language label for other languages instead of
		// forcing a fixed English/Chinese allowlist.
		return cleaned
	}
}

func memoryWikiArtifactFollows(text string, end int) bool {
	if end < 0 || end > len(text) {
		return false
	}
	rest := strings.TrimLeft(text[end:], " \t\r\n，,。.;；:：!?！？\"'“”‘’")
	prefixes := []string{"这封", "这个", "这份", "这篇", "该", "本", "一封", "一份", "一篇", "的", "a ", "an ", "the ", "this ", "that ", "my ", "our "}
	changed := true
	for changed {
		changed = false
		for _, prefix := range prefixes {
			if strings.HasPrefix(rest, prefix) {
				rest = strings.TrimLeft(strings.TrimPrefix(rest, prefix), " \t\r\n，,。.;；:：!?！？\"'“”‘’")
				changed = true
				break
			}
		}
	}
	lower := strings.ToLower(rest)
	for _, word := range memoryWikiArtifactChineseWords {
		if strings.HasPrefix(rest, word) {
			return true
		}
	}
	if strings.HasPrefix(rest, "信") && !strings.HasPrefix(rest, "信息") {
		return true
	}
	for _, word := range memoryWikiArtifactEnglishWords {
		if memoryWikiHasASCIIWordPrefix(lower, word) {
			return true
		}
	}
	return false
}

func memoryWikiSegmentLooksLikeArtifact(segment string) bool {
	lower := strings.ToLower(segment)
	hasArtifact := false
	for _, word := range memoryWikiArtifactEnglishWords {
		if memoryWikiHasASCIIWord(lower, word) {
			hasArtifact = true
			break
		}
	}
	if !hasArtifact {
		return false
	}
	for _, word := range []string{"wiki", "page", "pages", "knowledge", "notes", "note", "entries", "entry", "memory"} {
		if memoryWikiHasASCIIWord(lower, word) {
			return false
		}
	}
	return true
}

func memoryWikiHasASCIIWordPrefix(text, word string) bool {
	if !strings.HasPrefix(text, word) {
		return false
	}
	if len(text) == len(word) {
		return true
	}
	next := text[len(word)]
	return !((next >= 'a' && next <= 'z') || (next >= '0' && next <= '9'))
}

func memoryWikiHasASCIIWord(text, word string) bool {
	for offset := 0; offset < len(text); {
		idx := strings.Index(text[offset:], word)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + len(word)
		beforeOK := start == 0 || !memoryWikiASCIIWordByte(text[start-1])
		afterOK := end == len(text) || !memoryWikiASCIIWordByte(text[end])
		if beforeOK && afterOK {
			return true
		}
		offset = start + 1
	}
	return false
}

func memoryWikiASCIIWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func memoryWikiHasLetters(text string) bool {
	for _, r := range text {
		if unicode.IsLetter(r) {
			return true
		}
	}
	return false
}

func detectPrimaryMemoryWikiLanguage(text string) string {
	han, latin, other := 0, 0, 0
	latinNonASCII := false
	for _, r := range text {
		switch {
		case unicode.Is(unicode.Han, r):
			han++
		case unicode.Is(unicode.Latin, r):
			latin++
			if r > 127 {
				latinNonASCII = true
			}
		case unicode.IsLetter(r):
			other++
		}
	}
	total := han + latin + other
	if total == 0 {
		return ""
	}
	if other > 0 && float64(other) >= 0.15*float64(total) {
		return ""
	}
	if han > 0 {
		zhUnits := float64(han)
		enUnits := float64(latin) / 5.0
		if zhUnits > enUnits {
			return "zh"
		}
		if !latinNonASCII && enUnits > zhUnits && memoryWikiLooksLikeEnglish(text) {
			return "en"
		}
		return ""
	}
	if latin == 0 || latinNonASCII || !memoryWikiLooksLikeEnglish(text) {
		return ""
	}
	return "en"
}

func memoryWikiLooksLikeEnglish(text string) bool {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !(r >= 'a' && r <= 'z')
	})
	if len(words) == 0 {
		return false
	}
	hits := 0
	for _, word := range words {
		if _, ok := memoryWikiEnglishFunctionWords[word]; ok {
			hits++
		}
	}
	if hits >= 2 {
		return true
	}
	return hits >= 1 && len(words) <= 3
}

var memoryWikiEnglishFunctionWords = map[string]struct{}{
	"the": {}, "and": {}, "this": {}, "that": {}, "these": {}, "those": {}, "with": {},
	"from": {}, "for": {}, "to": {}, "of": {}, "have": {}, "has": {}, "had": {},
	"will": {}, "would": {}, "could": {}, "should": {}, "about": {}, "into": {},
	"over": {}, "under": {}, "after": {}, "before": {}, "between": {}, "please": {},
	"needs": {}, "wants": {}, "using": {}, "used": {}, "made": {}, "written": {},
	"our": {}, "your": {}, "their": {}, "they": {}, "its": {}, "been": {}, "than": {},
	"more": {}, "most": {}, "some": {}, "any": {}, "each": {}, "every": {}, "not": {},
	"also": {}, "only": {}, "keep": {}, "what": {}, "when": {}, "where": {}, "which": {},
	"who": {}, "how": {}, "why": {}, "there": {}, "here": {}, "does": {}, "did": {},
	"doing": {}, "done": {}, "be": {}, "being": {}, "is": {},
}

func memoryWikiLanguageDirective(code string) string {
	const preserve = " Preserve proper nouns, original terms, identifiers and necessary quotations in their original language/script. Do not translate names or source quotations."
	switch code {
	case "zh-Hant":
		return "Write the complete page in Traditional Chinese (繁體中文). Keep Traditional Chinese characters throughout; do not convert the script." + preserve
	case "zh-Hans":
		return "Write the complete page in Simplified Chinese (简体中文)." + preserve
	case "zh":
		return "Write the complete page in Chinese (中文), matching the script and variant used in the user's session or source material unless the user explicitly requested one." + preserve
	case "en":
		return "Write the complete page in English." + preserve
	case "":
		return "Determine the knowledge organization language from the session: an explicit user instruction about organizing knowledge first, then the user's main interaction language, then the main language of the source material. Do not default to English." + preserve
	default:
		return fmt.Sprintf("Write the complete page in %s. Use that language for the entire page; do not substitute another language.", code) + preserve
	}
}

func memoryWikiLanguageDisplayName(code string) string {
	switch code {
	case "zh-Hant":
		return "Traditional Chinese"
	case "zh-Hans":
		return "Simplified Chinese"
	case "zh":
		return "Chinese"
	case "en":
		return "English"
	default:
		return code
	}
}

func memoryWikiTemplateConfig(base map[string]any, language memoryWikiLanguage) map[string]any {
	cloned, _ := cloneMemoryWikiValue(base).(map[string]any)
	if cloned == nil {
		cloned = map[string]any{}
	}
	rule := language.Directive
	if rule == "" {
		rule = memoryWikiLanguageDirective("")
	}
	cloned["writer_language_rule"] = rule
	var line string
	if language.Code == "" {
		line = "- Knowledge organization language: determine from the session using this priority: explicit user instruction about knowledge pages, then the user's main interaction language, then the main language of the source material. Do not default to English."
	} else {
		display := memoryWikiLanguageDisplayName(language.Code)
		line = fmt.Sprintf("- Knowledge organization language for this session: %s (%s). Write claim statements, concept definitions and entity descriptions in %s; keep entity labels and verbatim quotations in their original language/script.", display, language.Source, display)
	}
	globalRules, _ := cloned["global_rules"].(string)
	globalRules = strings.TrimSpace(globalRules)
	if globalRules != "" {
		cloned["global_rules"] = globalRules + "\n" + line
	} else {
		cloned["global_rules"] = line
	}
	return cloned
}

func cloneMemoryWikiValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = cloneMemoryWikiValue(item)
		}
		return out
	case entity.JSONMap:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = cloneMemoryWikiValue(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = cloneMemoryWikiValue(item)
		}
		return out
	case []string:
		return append([]string(nil), typed...)
	default:
		return value
	}
}

func buildMemoryWikiChunks(turns []memoryWikiTurn, tok kccommon.Tokenizer) ([]kccommon.Chunk, []MemoryWikiChunk, error) {
	chunks := make([]kccommon.Chunk, 0, len(turns))
	records := make([]MemoryWikiChunk, 0, len(turns))
	for _, turn := range turns {
		headerSample := memoryWikiChunkHeader(turn, 999, 999)
		headerReserve := memoryWikiTokenCount(tok, headerSample)
		if headerReserve < 16 {
			headerReserve = 16
		}
		bodyBudget := memoryWikiChunkTokenBudget - headerReserve - memoryWikiHeaderReserve
		if bodyBudget < 120 {
			return nil, nil, fmt.Errorf("%w: chunk token budget is too small", ErrMemoryWikiInputInvalid)
		}
		context := turn.Context
		if context != "" {
			context += "--- Current turn evidence ---\n"
		}
		contextTokens := memoryWikiTokenCount(tok, context)
		firstBudget := bodyBudget - contextTokens
		if firstBudget < 100 {
			context = truncateMemoryWikiTextToTokens(context, max(0, bodyBudget-120), tok)
			contextTokens = memoryWikiTokenCount(tok, context)
			firstBudget = bodyBudget - contextTokens
			if firstBudget < 100 {
				return nil, nil, fmt.Errorf("%w: context prelude exceeds chunk budget", ErrMemoryWikiInputInvalid)
			}
		}
		parts := packMemoryWikiParts(turn.Text, firstBudget, bodyBudget, tok)
		if len(parts) == 0 {
			continue
		}
		for i, part := range parts {
			header := memoryWikiChunkHeader(turn, i+1, len(parts))
			text := header
			if i == 0 && context != "" {
				text += context
			}
			text += part
			id := fmt.Sprintf("raw-%s-turn-%d-part-%d", turn.Raw.RawID, turn.TurnIndex, i+1)
			meta := map[string]any{
				"raw_id":          turn.Raw.RawID,
				"turn_index":      turn.TurnIndex,
				"part_index":      i + 1,
				"part_count":      len(parts),
				"conversation_at": turn.ConversationAt,
			}
			if len(turn.Dependencies) > 0 {
				meta["dependencies"] = turn.Dependencies
			}
			chunks = append(chunks, kccommon.Chunk{ID: id, Text: text, Content: text, Meta: meta})
			records = append(records, MemoryWikiChunk{
				ID:                 id,
				RawID:              turn.Raw.RawID,
				TurnIndex:          turn.TurnIndex,
				PartIndex:          i + 1,
				PartCount:          len(parts),
				ConversationAt:     turn.ConversationAt,
				Text:               text,
				Dependencies:       append([]MemoryWikiChunkDependency(nil), turn.Dependencies...),
				AmbiguousReference: turn.AmbiguousRef,
			})
		}
	}
	return chunks, records, nil
}

func memoryWikiChunkHeader(turn memoryWikiTurn, part, parts int) string {
	return fmt.Sprintf("[Raw %s · Turn %d · Part %d/%d · %s]\n", turn.Raw.RawID, turn.TurnIndex, part, parts, turn.ConversationAt)
}

func memoryWikiTokenCount(tok kccommon.Tokenizer, text string) int {
	if text == "" {
		return 0
	}
	if tok != nil {
		return tok.NumTokens(text)
	}
	cjk, other, ascii := 0, 0, 0
	for _, r := range text {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			ascii++
			continue
		}
		if r < 128 {
			ascii++
			continue
		}
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			cjk++
		} else {
			other++
		}
	}
	total := cjk + other + (ascii+3)/4
	if total == 0 {
		return 1
	}
	return total
}

func packMemoryWikiParts(text string, firstBudget, restBudget int, tok kccommon.Tokenizer) []string {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	if restBudget <= 0 {
		restBudget = memoryWikiChunkTokenBudget / 2
	}
	if firstBudget <= 0 || firstBudget > restBudget {
		firstBudget = restBudget
	}
	var parts []string
	var current strings.Builder
	budget := firstBudget
	flush := func() {
		if current.Len() > 0 {
			parts = append(parts, current.String())
			current.Reset()
			budget = restBudget
		}
	}
	appendText := func(piece string) {
		for piece != "" {
			if current.Len() > 0 && memoryWikiTokenCount(tok, current.String()+piece) <= budget {
				current.WriteString(piece)
				return
			}
			if current.Len() == 0 && memoryWikiTokenCount(tok, piece) <= budget {
				current.WriteString(piece)
				return
			}
			if current.Len() > 0 {
				if memoryWikiTokenCount(tok, current.String()+piece) > budget {
					flush()
					continue
				}
			}
			head, tail := splitMemoryWikiPieceToFit(piece, budget, tok)
			if head == "" {
				flush()
				head, tail = splitMemoryWikiPieceToFit(piece, budget, tok)
			}
			current.WriteString(head)
			flush()
			piece = tail
		}
	}
	for _, line := range strings.SplitAfter(text, "\n") {
		if line == "" {
			continue
		}
		appendText(line)
	}
	flush()
	return parts
}

func splitMemoryWikiPieceToFit(piece string, budget int, tok kccommon.Tokenizer) (string, string) {
	if piece == "" || budget <= 0 {
		return "", piece
	}
	if memoryWikiTokenCount(tok, piece) <= budget {
		return piece, ""
	}
	runes := []rune(piece)
	lo, hi := 1, len(runes)
	best := 0
	for lo <= hi {
		mid := (lo + hi) / 2
		if memoryWikiTokenCount(tok, string(runes[:mid])) <= budget {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if best <= 0 {
		best = 1
	}
	if best > len(runes) {
		best = len(runes)
	}
	headRunes := runes[:best]
	// Prefer a natural boundary without losing any characters.
	for i := len(headRunes) - 1; i > 0 && i > best/2; i-- {
		switch headRunes[i-1] {
		case '\n', '。', '！', '？', '；', ';', '.', '!', '?', '，', ',':
			headRunes = headRunes[:i]
			best = i
			goto split
		}
	}
split:
	if best <= 0 {
		best = 1
	}
	return string(runes[:best]), string(runes[best:])
}

func truncateMemoryWikiTextToTokens(text string, budget int, tok kccommon.Tokenizer) string {
	if budget <= 0 || text == "" {
		return ""
	}
	if memoryWikiTokenCount(tok, text) <= budget {
		return text
	}
	head, _ := splitMemoryWikiPieceToFit(text, budget, tok)
	return strings.TrimRight(head, "\n ")
}

func memoryWikiSourceRefsForChunks(chunkIDs []string, chunks map[string]*MemoryWikiChunk, rawInfo map[string]MemoryWikiRawSource, memoryID, host, sessionID string) []MemoryWikiSourceRef {
	if len(chunkIDs) == 0 {
		return nil
	}
	type refKey struct {
		rawID     string
		turnIndex int
		partIndex int
		relation  string
	}
	order := make([]refKey, 0, len(chunkIDs))
	byKey := make(map[refKey]*MemoryWikiSourceRef)
	directTurns := make(map[string]struct{})
	addRef := func(key refKey, chunk *MemoryWikiChunk, relation string, segment, segmentCount int) {
		raw, ok := rawInfo[key.rawID]
		if !ok {
			return
		}
		ref, exists := byKey[key]
		if !exists {
			ref = &MemoryWikiSourceRef{
				MemoryID: memoryID, Host: host, SessionID: sessionID,
				AgentID: raw.AgentID, RawID: key.rawID, TurnIndex: key.turnIndex,
				SegmentIndex: segment, SegmentCount: segmentCount, Relation: relation,
				RawValidAt: raw.ValidAt,
			}
			if chunk != nil {
				ref.ConversationAt = chunk.ConversationAt
			}
			byKey[key] = ref
			order = append(order, key)
		}
		if chunk != nil && chunk.ID != "" {
			if !containsString(ref.SourceChunkIDs, chunk.ID) {
				ref.SourceChunkIDs = append(ref.SourceChunkIDs, chunk.ID)
			}
		}
	}
	var dependencies []refKey
	for _, chunkID := range chunkIDs {
		chunk, ok := chunks[chunkID]
		if !ok {
			continue
		}
		directTurns[chunk.RawID+"\x00"+strconv.Itoa(chunk.TurnIndex)] = struct{}{}
		addRef(refKey{rawID: chunk.RawID, turnIndex: chunk.TurnIndex, partIndex: chunk.PartIndex, relation: "evidence"}, chunk, "evidence", chunk.PartIndex, chunk.PartCount)
		for _, dep := range chunk.Dependencies {
			key := refKey{rawID: dep.RawID, turnIndex: dep.TurnIndex, relation: "context_dependency"}
			dependencies = append(dependencies, key)
		}
	}
	for _, key := range dependencies {
		if _, direct := directTurns[key.rawID+"\x00"+strconv.Itoa(key.turnIndex)]; direct {
			continue
		}
		if _, exists := byKey[key]; exists {
			continue
		}
		addRef(key, nil, "context_dependency", 0, 0)
	}
	out := make([]MemoryWikiSourceRef, 0, len(order))
	for _, key := range order {
		if ref, ok := byKey[key]; ok {
			out = append(out, *ref)
		}
	}
	return out
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func memoryWikiMetaString(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	value, ok := meta[key]
	if !ok || value == nil {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return typed
	case fmt.Stringer:
		return typed.String()
	default:
		return fmt.Sprint(typed)
	}
}

func memoryWikiMetaInt(meta map[string]any, key string) int {
	if meta == nil {
		return 0
	}
	value := meta[key]
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case string:
		parsed, _ := strconv.Atoi(strings.TrimSpace(typed))
		return parsed
	default:
		return 0
	}
}

func firstMemoryWikiNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
