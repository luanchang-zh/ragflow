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

package wiki

import (
	"context"
	"strings"
	"testing"

	"ragflow/internal/ingestion/component/knowledge_compiler/common"
)

func TestMemoryWikiAllowEmptyPlanSuppressesFallbackPage(t *testing.T) {
	extract := wikiExtract{Entities: []wikiEntity{{Name: "松林馆", SourceChunkIDs: []string{"c1"}}}}
	memoryPages := normalizeWikiPlanPages(nil, extract, true)
	if len(memoryPages) != 0 {
		t.Fatalf("memory allow-empty plan pages = %#v, want zero", memoryPages)
	}
	defaultPages := normalizeWikiPlanPages(nil, extract)
	if len(defaultPages) == 0 {
		t.Fatal("ordinary Dataset plan lost its existing fallback page behavior")
	}
	memoryPlan := normalizeWikiPlan(wikiPlan{}, "doc-1", extract, true)
	if len(memoryPlan.Pages) != 0 {
		t.Fatalf("memory normalizeWikiPlan pages = %#v, want zero", memoryPlan.Pages)
	}
}

func TestMemoryWikiZeroExtractionStopsWithoutPlanOrEmbedding(t *testing.T) {
	p := &wikiPipeline{
		ctx:            context.Background(),
		param:          topicModeParam(),
		allowEmptyPlan: true,
		reduced:        wikiExtract{},
		deps:           common.Deps{Embed: reconcileEmbedStub{}},
	}
	plan, err := p.runPlan()
	if err != nil {
		t.Fatalf("runPlan: %v", err)
	}
	if len(plan.Pages) != 0 {
		t.Fatalf("empty extraction plan = %#v, want zero pages", plan.Pages)
	}
}

func TestMemoryWikiPlanPromptAllowsZeroWhileDatasetPromptStaysUnchanged(t *testing.T) {
	var captured []string
	chat := chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		captured = append(captured, req.UserPrompt)
		return &common.ChatResponse{Content: `{"pages":[]}`}, nil
	})
	batch := wikiExtract{
		Entities: []wikiEntity{{Name: "松林馆", SourceChunkIDs: []string{"c1"}}},
		Concepts: []wikiConcept{{Term: "档期", SourceChunkIDs: []string{"c1"}}},
		Claims:   []wikiClaim{{Statement: "用户选择松林馆。", Subject: "松林馆", SourceChunkIDs: []string{"c1"}}},
		Topics:   []wikiTopic{{Path: "春季摄影展/场地", SourceChunkIDs: []string{"c1"}}},
	}
	memory := &wikiPipeline{
		ctx:                context.Background(),
		param:              topicModeParam(),
		docID:              "doc-1",
		allowEmptyPlan:     true,
		writerLanguageRule: "Write the complete page in Simplified Chinese.",
		deps:               common.Deps{Chat: chat},
	}
	plan, err := memory.runPlanBatch(batch, 1, 1, 3)
	if err != nil {
		t.Fatalf("memory runPlanBatch: %v", err)
	}
	if len(plan.Pages) != 0 {
		t.Fatalf("memory planner returned pages = %#v, want zero allowed", plan.Pages)
	}
	if len(captured) != 1 {
		t.Fatalf("captured prompts = %d, want 1", len(captured))
	}
	prompt := captured[0]
	for _, want := range []string{
		"zero or more page entries", "Zero-output rule", "Do not force",
		"Write the complete page in Simplified Chinese.",
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("memory plan prompt missing %q:\n%s", want, prompt)
		}
	}
	if strings.Contains(prompt, "one or more page entries") || strings.Contains(prompt, "every extracted entity and") {
		t.Fatalf("memory plan prompt kept contradictory Dataset rules:\n%s", prompt)
	}

	captured = nil
	dataset := &wikiPipeline{
		ctx:   context.Background(),
		param: topicModeParam(),
		docID: "doc-1",
		deps:  common.Deps{Chat: chat},
	}
	if _, err := dataset.runPlanBatch(batch, 1, 1, 3); err != nil {
		t.Fatalf("dataset runPlanBatch: %v", err)
	}
	if len(captured) != 1 {
		t.Fatalf("dataset captured prompts = %d, want 1", len(captured))
	}
	datasetPrompt := captured[0]
	for _, want := range []string{
		"one or more page entries", "Entity/concept identity is one-to-one with pages",
		"Keep the page in the source language.",
	} {
		if !strings.Contains(datasetPrompt, want) {
			t.Fatalf("dataset plan prompt changed, missing %q:\n%s", want, datasetPrompt)
		}
	}
	if strings.Contains(datasetPrompt, "Zero-output rule") || strings.Contains(datasetPrompt, "zero or more page entries") {
		t.Fatalf("dataset plan prompt gained memory-only rules:\n%s", datasetPrompt)
	}
}

func TestWikiRefineLanguageRuleOverrideKeepsDatasetDefault(t *testing.T) {
	defaultPrompt := buildWikiRefineWriterSystem("", "")
	if !strings.Contains(defaultPrompt, "Write in the same language as the source text. Do not translate content.") {
		t.Fatalf("dataset refine prompt lost its default language rule:\n%s", defaultPrompt)
	}
	override := buildWikiRefineWriterSystem("", "", "Write the complete page in English.")
	if !strings.Contains(override, "Write the complete page in English.") {
		t.Fatalf("memory refine prompt missing language override:\n%s", override)
	}
	if strings.Contains(override, "Write in the same language as the source text.") {
		t.Fatalf("memory refine prompt kept conflicting source-language rule:\n%s", override)
	}
	p := &wikiPipeline{param: common.Param{TemplateConfig: map[string]any{"writer_language_rule": "Write the complete page in Simplified Chinese."}}}
	if got := p.wikiRefineSystemPrompt(); !strings.Contains(got, "Write the complete page in Simplified Chinese.") {
		t.Fatalf("wikiRefineSystemPrompt lost template language rule:\n%s", got)
	}
}

func TestMemoryWikiRefineUsesNativeEvidenceSelection(t *testing.T) {
	p := refinePipeline()
	p.deps.ModelContextLen = 131072
	p.deps.ModelMaxOutput = 2048
	p.inputs.Chunks = append(p.inputs.Chunks, common.Chunk{
		ID: "c2", Text: "Unrelated withdrawal topic", Meta: map[string]any{"doc_id": "doc-1"},
	})
	var prompt string
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		prompt = req.UserPrompt
		return &common.ChatResponse{Content: "# Alpha\n\nNative selection draft."}, nil
	})
	page, err := refineTestPage(p)
	if err != nil {
		t.Fatalf("refine: %v", err)
	}
	if !strings.Contains(prompt, "[CHUNK_ID c1]") ||
		strings.Contains(prompt, "[CHUNK_ID c2]") ||
		strings.Contains(prompt, "Unrelated withdrawal topic") {
		t.Fatalf("native evidence selection included unrelated chunks: %q", prompt)
	}
	if len(page.SourceChunkIDs) != 1 || page.SourceChunkIDs[0] != "c1" {
		t.Fatalf("native page provenance = %#v, want only evidence chunk c1", page.SourceChunkIDs)
	}

	// Native fallback: when the evidence chunk id cannot be rendered from the
	// input chunks, REFINE falls back to the reduced extract's source chunks
	// for source context. This is the existing Wiki behavior, not a Memory hook.
	p = refinePipeline()
	p.deps.ModelContextLen = 131072
	p.deps.ModelMaxOutput = 2048
	p.inputs.Chunks = append(p.inputs.Chunks, common.Chunk{
		ID: "c2", Text: "Reduced-source fallback content", Meta: map[string]any{"doc_id": "doc-1"},
	})
	p.reduced.Claims[0].SourceChunkIDs = []string{"missing"}
	p.reduced.Entities[0].SourceChunkIDs = []string{"c2"}
	prompt = ""
	p.deps.Chat = chatFunc(func(_ context.Context, req common.ChatRequest) (*common.ChatResponse, error) {
		prompt = req.UserPrompt
		return &common.ChatResponse{Content: "# Alpha\n\nFallback draft."}, nil
	})
	fallbackPage, err := refineTestPage(p)
	if err != nil {
		t.Fatalf("fallback refine: %v", err)
	}
	if !strings.Contains(prompt, "[CHUNK_ID c2]") || !strings.Contains(prompt, "Reduced-source fallback content") {
		t.Fatalf("native reduced-source fallback missing: %q", prompt)
	}
	if len(fallbackPage.SourceChunkIDs) != 1 || fallbackPage.SourceChunkIDs[0] != "missing" {
		t.Fatalf("native fallback page provenance = %#v, want original evidence id", fallbackPage.SourceChunkIDs)
	}
}
