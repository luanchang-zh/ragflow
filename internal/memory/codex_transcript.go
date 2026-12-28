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

package memory

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// CodexTurnEvidence is the public, current-turn evidence recovered from a
// trusted Codex rollout JSONL file. Hidden reasoning and non-public blocks are
// ignored while parsing.
type CodexTurnEvidence struct {
	UserInput         string
	AssistantResponse string
	Progress          []string
	ToolCalls         []CodexToolCallEvidence
	Completed         bool
	Aborted           bool
	Reason            string
}

type CodexToolCallEvidence struct {
	CallID  string
	Name    string
	Input   map[string]any
	Output  any
	IsError bool
	Missing bool
}

// ResolveTrustedTranscriptPath resolves a host-provided transcript path and
// requires both the path and its symlink-resolved target to stay inside the
// trusted Codex home directory.
func ResolveTrustedTranscriptPath(trustedRoot, rawPath string) (string, error) {
	root := strings.TrimSpace(trustedRoot)
	raw := strings.TrimSpace(rawPath)
	if root == "" || raw == "" {
		return "", errors.New("transcript path is empty")
	}
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return "", fmt.Errorf("resolve trusted Codex home: %w", err)
	}
	rootInfo, err := os.Stat(rootReal)
	if err != nil || !rootInfo.IsDir() {
		return "", errors.New("trusted Codex home is not a directory")
	}
	if !filepath.IsAbs(raw) {
		return "", errors.New("transcript path must be absolute")
	}
	candidate := filepath.Clean(raw)
	candidateReal, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", fmt.Errorf("resolve transcript path: %w", err)
	}
	rel, err := filepath.Rel(rootReal, candidateReal)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("transcript path escapes the trusted Codex home")
	}
	info, err := os.Stat(candidateReal)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("transcript is not a regular file")
	}
	return candidateReal, nil
}

// ReadCodexTurnEvidence parses only the task_started...task_complete/aborted
// range matching turnID. It never falls back to the session's last user or
// assistant message.
func ReadCodexTurnEvidence(path, turnID string) (*CodexTurnEvidence, error) {
	turnID = strings.TrimSpace(turnID)
	if turnID == "" {
		return nil, errors.New("turn_id is required for transcript lookup")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// Rollouts grow by appending events. Bound the scan from the end so
	// long sessions keep their most recent turn. Skip a partial first line.
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	offset := max(int64(0), info.Size()-(64<<20)-1)
	reader := bufio.NewReader(io.NewSectionReader(file, offset, info.Size()-offset))
	if offset > 0 {
		for {
			_, err = reader.ReadSlice('\n')
			if err != bufio.ErrBufferFull {
				break
			}
		}
		if err != nil {
			return nil, err
		}
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	var records []map[string]any
	active := false
	for scanner.Scan() {
		var record map[string]any
		if json.Unmarshal(scanner.Bytes(), &record) != nil || record == nil {
			continue
		}
		eventType, payload := codexEvent(record)
		if isCodexTaskStart(eventType) {
			id := codexTurnID(record, payload)
			if id != "" {
				active = id == turnID
			}
			if id == turnID {
				records = []map[string]any{record}
			}
			continue
		}
		if !active {
			continue
		}
		if isCodexTaskEnd(eventType) {
			if id := codexTurnID(record, payload); id != "" && id != turnID {
				continue
			}
			active = false
		}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, errors.New("matching task_started not found")
	}

	evidence := &CodexTurnEvidence{}
	var userParts []string
	type assistantEntry struct {
		text  string
		final bool
	}
	var assistants []assistantEntry
	var toolOrder []string
	tools := map[string]*CodexToolCallEvidence{}
	addTool := func(id, name string, input map[string]any, output any, isError, hasOutput bool) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		existing := tools[id]
		if existing == nil {
			existing = &CodexToolCallEvidence{CallID: id, Missing: true}
			tools[id] = existing
			toolOrder = append(toolOrder, id)
		}
		if name != "" && existing.Name == "" {
			existing.Name = name
		}
		if input != nil && existing.Input == nil {
			existing.Input = input
		}
		if hasOutput {
			existing.Output = output
			existing.IsError = existing.IsError || isError || toolResponseIsError(output) || codexOutputFailed(output)
			existing.Missing = false
		} else if isError {
			existing.IsError = true
		}
	}

	var lastAgentMessage string
	for _, record := range records {
		eventType, payload := codexEvent(record)
		switch {
		case isCodexTaskStart(eventType):
			continue
		case isCodexTaskComplete(eventType):
			evidence.Completed = true
			if msg := firstString(payload, "last_agent_message", "lastAgentMessage", "message"); msg != "" {
				lastAgentMessage = msg
			}
		case isCodexTaskAborted(eventType):
			evidence.Aborted = true
			evidence.Reason = firstString(payload, "reason", "error", "message")
		case eventType == "user_message":
			if msg := firstString(payload, "message", "text"); msg != "" && !isInjectedCodexText(msg) {
				userParts = append(userParts, msg)
			}
		case eventType == "agent_message":
			if msg := firstString(payload, "message", "text"); msg != "" {
				assistants = append(assistants, assistantEntry{text: msg})
			}
		}
		// response_item / item_completed payloads can appear on any record.
		item := codexItem(record)
		if item == nil && (strings.EqualFold(eventType, "response_item") || strings.EqualFold(eventType, "item_completed")) {
			item = payload
		}
		if item == nil {
			continue
		}
		itemType := normalizeCodexItemType(firstString(item, "type"))
		switch itemType {
		case "message":
			role := strings.ToLower(firstString(item, "role"))
			text := codexPublicContentText(item["content"])
			if text == "" {
				text = firstString(item, "text", "message")
			}
			if text == "" || isInjectedCodexText(text) {
				continue
			}
			switch role {
			case "user":
				userParts = append(userParts, text)
			case "assistant":
				phase := strings.ToLower(firstString(item, "phase"))
				assistants = append(assistants, assistantEntry{text: text, final: phase == "final_answer" || phase == "final"})
			}
		case "usermessage":
			text := codexUserMessageText(item)
			if text != "" && !isInjectedCodexText(text) {
				userParts = append(userParts, text)
			}
		case "agentmessage":
			text := codexUserMessageText(item)
			if text != "" {
				phase := strings.ToLower(firstString(item, "phase"))
				assistants = append(assistants, assistantEntry{text: text, final: phase == "final_answer" || phase == "final"})
			}
		case "functioncall", "customtoolcall":
			callID := firstString(item, "call_id", "callId", "id")
			name := firstString(item, "name", "tool_name", "toolName")
			var raw any
			if strings.Contains(itemType, "custom") {
				raw = item["input"]
				if raw == nil {
					raw = item["arguments"]
				}
			} else {
				raw = item["arguments"]
				if raw == nil {
					raw = item["input"]
				}
			}
			addTool(callID, name, codexToolInput(name, raw), nil, false, false)
		case "functioncalloutput", "customtoolcalloutput":
			callID := firstString(item, "call_id", "callId", "id")
			output := item["output"]
			if output == nil {
				output = item["content"]
			}
			isError := boolField(item, "is_error") || boolField(item, "isError") || toolResponseIsError(output)
			addTool(callID, firstString(item, "name", "tool_name"), nil, output, isError, true)
		case "commandexecution", "mcptoolcall", "filechange", "websearch", "toolcall":
			callID := firstString(item, "id", "call_id", "callId")
			name := firstString(item, "name", "tool_name", "toolName")
			if name == "" {
				name = itemType
			}
			input := codexStructuredItemInput(itemType, item)
			output := codexStructuredItemOutput(item)
			isError := strings.EqualFold(firstString(item, "status"), "failed") || boolField(item, "is_error") ||
				codexExitFailed(item)
			addTool(callID, name, input, output, isError, output != nil || firstString(item, "status") != "")
		}
	}
	evidence.UserInput = strings.TrimSpace(strings.Join(uniqueStrings(userParts), "\n"))
	response := ""
	if len(assistants) > 0 {
		finalIndex := -1
		for i := len(assistants) - 1; i >= 0; i-- {
			if assistants[i].final {
				finalIndex = i
				break
			}
		}
		if finalIndex < 0 {
			finalIndex = len(assistants) - 1
		}
		response = assistants[finalIndex].text
		for i, entry := range assistants {
			if i == finalIndex {
				continue
			}
			if i < finalIndex || !entry.final {
				evidence.Progress = append(evidence.Progress, entry.text)
			}
		}
	}
	if lastAgentMessage != "" {
		response = lastAgentMessage
		if len(assistants) > 0 && assistants[len(assistants)-1].text == response {
			evidence.Progress = evidence.Progress[:0]
			for _, entry := range assistants[:len(assistants)-1] {
				evidence.Progress = append(evidence.Progress, entry.text)
			}
		}
	}
	evidence.AssistantResponse = response
	for _, id := range toolOrder {
		evidence.ToolCalls = append(evidence.ToolCalls, *tools[id])
	}
	return evidence, nil
}

func codexEvent(record map[string]any) (string, map[string]any) {
	payload, _ := record["payload"].(map[string]any)
	eventType := firstString(record, "type")
	if eventType == "response_item" || eventType == "item_completed" {
		if payload == nil {
			return eventType, record
		}
		return eventType, payload
	}
	if payload != nil {
		if inner := firstString(payload, "type"); inner != "" {
			eventType = inner
		}
	}
	if payload == nil {
		return eventType, record
	}
	return eventType, payload
}

func codexTurnID(record, payload map[string]any) string {
	for _, source := range []map[string]any{payload, record} {
		if source == nil {
			continue
		}
		if id := firstString(source, "turn_id", "turnId"); id != "" {
			return id
		}
	}
	return ""
}

func isCodexTaskStart(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "task_started", "turn_started", "turn/start":
		return true
	}
	return false
}

func isCodexTaskComplete(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "task_complete", "turn_completed", "turn/complete":
		return true
	}
	return false
}

func isCodexTaskAborted(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "turn_aborted", "task_aborted", "turn/interrupt", "turn_abort":
		return true
	}
	return false
}

func isCodexTaskEnd(eventType string) bool {
	return isCodexTaskComplete(eventType) || isCodexTaskAborted(eventType)
}

func codexItem(record map[string]any) map[string]any {
	if item, ok := record["item"].(map[string]any); ok {
		return item
	}
	if strings.EqualFold(firstString(record, "type"), "response_item") {
		if payload, ok := record["payload"].(map[string]any); ok {
			return payload
		}
	}
	if payload, ok := record["payload"].(map[string]any); ok {
		if item, ok := payload["item"].(map[string]any); ok {
			return item
		}
		if item, ok := payload["payload"].(map[string]any); ok {
			return item
		}
	}
	return nil
}

func normalizeCodexItemType(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.ReplaceAll(value, "_", "")
	value = strings.ReplaceAll(value, "-", "")
	return value
}

func codexPublicContentText(content any) string {
	var parts []string
	appendContent := func(raw any) {}
	appendContent = func(raw any) {
		switch typed := raw.(type) {
		case string:
			if strings.TrimSpace(typed) != "" {
				parts = append(parts, typed)
			}
		case []any:
			for _, block := range typed {
				m, ok := block.(map[string]any)
				if !ok {
					continue
				}
				blockType := strings.ToLower(strings.TrimSpace(firstString(m, "type")))
				if blockType == "reasoning" || blockType == "thinking" || blockType == "summary_text" ||
					blockType == "tool_call" || blockType == "tool_result" {
					continue
				}
				if blockType == "text" || blockType == "input_text" || blockType == "output_text" || blockType == "" {
					if text, ok := m["text"].(string); ok && strings.TrimSpace(text) != "" {
						parts = append(parts, text)
					}
				}
			}
		}
	}
	appendContent(content)
	return strings.TrimSpace(strings.Join(parts, "\n"))
}

func codexUserMessageText(item map[string]any) string {
	if text := codexPublicContentText(item["content"]); text != "" {
		return text
	}
	return strings.TrimSpace(firstString(item, "text", "message"))
}

func codexToolInput(name string, raw any) map[string]any {
	if m, ok := raw.(map[string]any); ok {
		return m
	}
	text := ""
	switch typed := raw.(type) {
	case string:
		text = typed
	case nil:
		return nil
	default:
		encoded, _ := json.Marshal(typed)
		text = string(encoded)
	}
	if strings.TrimSpace(text) == "" {
		return nil
	}
	var decoded map[string]any
	if json.Unmarshal([]byte(text), &decoded) == nil && decoded != nil {
		return decoded
	}
	if strings.EqualFold(strings.TrimSpace(name), "apply_patch") {
		return map[string]any{"input": text}
	}
	return map[string]any{"raw": text}
}

func codexStructuredItemInput(itemType string, item map[string]any) map[string]any {
	if input, ok := item["input"].(map[string]any); ok {
		return input
	}
	input := map[string]any{}
	for _, key := range []string{"command", "cmd", "query", "path", "file_path", "url", "tool"} {
		if value, ok := item[key]; ok && value != nil {
			input[key] = value
		}
	}
	if len(input) > 0 {
		return input
	}
	if text := firstString(item, "input", "arguments"); text != "" {
		return codexToolInput(firstString(item, "name", "tool_name"), text)
	}
	if itemType == "filechange" {
		if changes, ok := item["changes"]; ok {
			return map[string]any{"changes": changes}
		}
	}
	return nil
}

func codexStructuredItemOutput(item map[string]any) any {
	for _, key := range []string{"aggregated_output", "aggregatedOutput", "output", "result", "content"} {
		if value, ok := item[key]; ok && value != nil {
			return value
		}
	}
	if status := firstString(item, "status"); status != "" {
		return map[string]any{"status": status}
	}
	return nil
}

func codexExitFailed(item map[string]any) bool {
	for _, key := range []string{"exit_code", "exitCode"} {
		switch typed := item[key].(type) {
		case float64:
			return int(typed) != 0
		case int:
			return typed != 0
		case json.Number:
			n, err := typed.Int64()
			return err == nil && n != 0
		}
	}
	return false
}

func codexOutputFailed(output any) bool {
	switch typed := output.(type) {
	case map[string]any:
		if boolField(typed, "is_error") || boolField(typed, "isError") {
			return true
		}
		if codexExitFailed(typed) {
			return true
		}
		status := strings.ToLower(strings.TrimSpace(firstString(typed, "status")))
		return status == "failed" || status == "error" || status == "errored"
	case string:
		trimmed := strings.TrimSpace(typed)
		if strings.HasPrefix(trimmed, "{") {
			var decoded map[string]any
			if json.Unmarshal([]byte(trimmed), &decoded) == nil {
				return codexOutputFailed(decoded)
			}
		}
	}
	return false
}

func isInjectedCodexText(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return true
	}
	for _, prefix := range []string{"<environment_context>", "<permissions instructions>", "<skill", "<developer", "# AGENTS.md"} {
		if strings.HasPrefix(trimmed, prefix) {
			return true
		}
	}
	return false
}

func uniqueStrings(values []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, value := range values {
		if strings.TrimSpace(value) == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	return out
}
