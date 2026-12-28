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
	"encoding/json"
	"fmt"
	"strings"
)

// Canonical event names consumed by the local queue.
const (
	EventSessionStart  = "SessionStart"
	EventUserPrompt    = "UserPromptSubmit"
	EventPreTool       = "PreToolUse"
	EventPostTool      = "PostToolUse"
	EventStop          = "Stop"
	EventInterrupt     = "Interrupt"
	EventSessionEnd    = "SessionEnd"
	EventPreCompact    = "PreCompact"
	EventPostCompact   = "PostCompact"
	EventSubagentStart = "SubagentStart"
	EventSubagentStop  = "SubagentStop"
)

// Event is the host-independent hook event. Every field is derived from the
// host's event stream. Only Codex can supply a transcript path.
type Event struct {
	HookEventName        string          `json:"hook_event_name"`
	SessionID            string          `json:"session_id"`
	TurnID               string          `json:"turn_id,omitempty"`
	CWD                  string          `json:"cwd,omitempty"`
	Timestamp            string          `json:"timestamp,omitempty"`
	Source               string          `json:"source,omitempty"`
	Reason               string          `json:"reason,omitempty"`
	Prompt               string          `json:"prompt,omitempty"`
	LastAssistantMessage string          `json:"last_assistant_message,omitempty"`
	Progress             []string        `json:"progress,omitempty"`
	AgentID              string          `json:"agent_id,omitempty"`
	Attachments          []Attachment    `json:"attachments,omitempty"`
	Interrupted          bool            `json:"interrupted,omitempty"`
	ToolCalls            []EventToolCall `json:"tool_calls,omitempty"`
	Subagents            []EventSubagent `json:"subagents,omitempty"`
	// TranscriptPath is only accepted from Codex events and is validated by
	// the CLI against the trusted Codex session directory. It is never
	// serialized into a snapshot, Turn file, or diagnostic.
	TranscriptPath string `json:"-"`
}

// EventToolCall carries an already paired tool exchange from a long-lived
// host plugin (DSH). Short-lived hook hosts rebuild tool evidence from a
// trusted current-turn transcript instead of persisting half-turn state.
type EventToolCall struct {
	ToolName      string         `json:"tool_name,omitempty"`
	ToolUseID     string         `json:"tool_use_id,omitempty"`
	ToolInput     map[string]any `json:"tool_input,omitempty"`
	ToolResponse  any            `json:"tool_response,omitempty"`
	IsError       bool           `json:"is_error,omitempty"`
	ResultMissing bool           `json:"result_missing,omitempty"`
}

type EventSubagent struct {
	AgentID   string `json:"agent_id,omitempty"`
	AgentType string `json:"agent_type,omitempty"`
	Task      string `json:"task,omitempty"`
	Summary   string `json:"summary,omitempty"`
	Output    string `json:"output,omitempty"`
	Status    string `json:"status,omitempty"`
}

// HostCapabilities documents each adapter's native integration source and
// known differences.
type HostCapabilities struct {
	Host               string   `json:"host"`
	Integration        string   `json:"integration"`
	InstallTarget      string   `json:"install_target"`
	NativeEvents       []string `json:"native_events"`
	TurnIdentity       string   `json:"turn_identity"`
	VerifiedInThisTree string   `json:"verified_in_this_tree"`
	KnownLimitations   []string `json:"known_limitations,omitempty"`
	ProtocolSource     string   `json:"protocol_source,omitempty"`
}

func HostCapabilitiesFor(host string) HostCapabilities {
	switch host {
	case HostCodex:
		return HostCapabilities{
			Host:               HostCodex,
			Integration:        "native command hooks in $CODEX_HOME/hooks.json (~/.codex/hooks.json)",
			InstallTarget:      "~/.codex/hooks.json",
			NativeEvents:       []string{"SessionStart", "UserPromptSubmit", "Stop", "Interrupt", "SessionEnd", "PreCompact", "PostCompact"},
			TurnIdentity:       "turn_id when supplied; otherwise stable per-session sequence with active-turn dedup",
			VerifiedInThisTree: "offline adapter samples and spool tests only; not run against a real Codex host",
			KnownLimitations:   []string{"Missing turn_id cannot be deduplicated across arbitrary reordering; ambiguous completions are skipped."},
		}
	case HostDSH:
		return HostCapabilities{
			Host:               HostDSH,
			Integration:        "native Cordis/DSH plugin listening to session/event and agent/pre-step",
			InstallTarget:      "plugins/dsh-ragflow-memory (wire into the DSH profile; setup stages a cordis patch)",
			NativeEvents:       []string{"session/created", "turn/start", "user/message", "assistant/message", "tool/call", "tool/result", "turn/end", "compaction/start", "compaction/end", "session/disposed", "agent/pre-step"},
			TurnIdentity:       "DSH turn number carried as turn_id; step-level events attach to the active turn",
			VerifiedInThisTree: "offline native event samples and JS digest tests only; not run against a live DSH host",
			KnownLimitations:   []string{"A turn with multiple steps shares one captured turn; only final assistant text blocks are retained (hidden reasoning is excluded)."},
		}
	case HostWorkBuddy:
		return HostCapabilities{
			Host:               HostWorkBuddy,
			Integration:        "WorkBuddy desktop command hooks in ~/.workbuddy/settings.json (Claude-style hooks map)",
			InstallTarget:      "~/.workbuddy/settings.json",
			NativeEvents:       []string{"SessionStart", "UserPromptSubmit", "Stop", "SessionEnd", "PreCompact", "PostCompact"},
			TurnIdentity:       "generation_id when supplied; messageId and traceId are never substituted",
			VerifiedInThisTree: "offline adapter samples only; WorkBuddy desktop runtime protocol is not verified on a real host",
			KnownLimitations: []string{
				"WorkBuddy desktop protocol differs from CodeBuddy CLI: settings live in ~/.workbuddy/settings.json and generation_id is optional; missing generation_id falls back to stable prompt dedup.",
				"Unverified on a real desktop host: which CLI hook events are emitted (especially PreCompact/PostCompact/SessionEnd), agent_id/agent_type/interrupt fields, and hookSpecificOutput reminder support.",
				"Execution evidence is limited to the completion payload. Separate tool and child events are not accumulated.",
				"Verified fields come from the public WorkBuddy/CodeBuddy hook reference: session_id, optional generation_id (never replaced by messageId/traceId), cwd, hook_event_name, tool_name/tool_input/tool_response, prompt and last_assistant_message. transcript_path is ignored and never read.",
			},
			ProtocolSource: "https://www.workbuddy.ai/docs/zh/cli/hooks and https://www.workbuddy.ai/docs/cli/hooks",
		}
	}
	return HostCapabilities{Host: host}
}

// NormalizeHostEvent decodes and normalizes one raw host event.
func NormalizeHostEvent(host string, raw []byte) (*Event, *Error) {
	canonical, err := NormalizeHost(host)
	if err != nil {
		return nil, err
	}
	m, decodeErr := decodeObject(raw)
	if decodeErr != nil {
		return nil, decodeErr
	}
	eventName, _ := m["hook_event_name"].(string)
	// The DSH plugin emits canonical hook events after aggregating native
	// session events. Only its terminal events carry paired tool calls.
	if canonical == HostDSH {
		if h := firstString(m, "host"); h != "" && h != HostDSH {
			return nil, InvalidArgument("dsh adapter only accepts host=dsh records")
		}
		eventName = strings.TrimSpace(eventName)
	}
	mapped, ok := mapHookEventName(eventName)
	if !ok {
		return nil, InvalidArgument(fmt.Sprintf("unsupported %s hook_event_name %q", canonical, eventName))
	}
	ev := &Event{
		HookEventName: mapped,
		SessionID:     firstString(m, "session_id", "sessionId"),
		Source:        firstString(m, "source"),
		Reason:        firstString(m, "reason"),
		Prompt:        firstString(m, "prompt"),
		Progress:      stringSlice(m["progress"]),
		Interrupted:   boolField(m, "interrupted"),
		Attachments:   extractAttachments(m),
	}
	if mapped == EventUserPrompt && !isHumanEventSource(ev.Source) {
		return nil, InvalidArgument("non-user injected prompt is not a human prompt")
	}
	if canonical == HostDSH {
		ev.TurnID = firstString(m, "turn_id", "turnId")
		ev.CWD = firstString(m, "cwd")
		ev.Timestamp = firstString(m, "timestamp")
		ev.AgentID = firstString(m, "agent_id")
		ev.LastAssistantMessage = firstString(m, "last_assistant_message")
		ev.ToolCalls = decodeEventToolCalls(m["tool_calls"])
		ev.Subagents = decodeEventSubagents(m["subagents"])
		return ev, nil
	}
	ev.CWD = firstString(m, "cwd", "workspace_cwd", "workspaceCwd")
	ev.Timestamp = firstString(m, "timestamp", "created_at", "createdAt")
	ev.AgentID = firstString(m, "agent_id", "agentId")
	ev.LastAssistantMessage = firstString(m, "last_assistant_message", "lastAssistantMessage")
	if canonical == HostWorkBuddy {
		// WorkBuddy uses generation_id as its turn identifier.
		ev.TurnID = firstString(m, "generation_id", "generationId")
	} else {
		ev.TurnID = firstString(m, "turn_id", "turnId")
		ev.TranscriptPath = firstString(m, "transcript_path", "transcriptPath")
	}
	return ev, nil
}

func decodeObject(raw []byte) (map[string]any, *Error) {
	var m map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, InvalidArgument("invalid hook JSON event: " + err.Error())
	}
	if m == nil {
		return nil, InvalidArgument("hook JSON event must be an object")
	}
	return m, nil
}

func isHumanEventSource(source string) bool {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "", "user", "human":
		return true
	default:
		return false
	}
}

func decodeEventToolCalls(raw any) []EventToolCall {
	list, _ := raw.([]any)
	out := make([]EventToolCall, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		call := EventToolCall{
			ToolName:      firstString(m, "tool_name", "toolName", "name"),
			ToolUseID:     firstString(m, "tool_use_id", "toolUseId", "call_id", "callId"),
			ToolInput:     decodeToolInput(m["tool_input"]),
			ToolResponse:  m["tool_response"],
			IsError:       boolField(m, "is_error"),
			ResultMissing: boolField(m, "result_missing"),
		}
		if toolResponseIsError(call.ToolResponse) {
			call.IsError = true
		}
		if call.ToolName != "" || call.ToolUseID != "" {
			out = append(out, call)
		}
	}
	return out
}

func decodeEventSubagents(raw any) []EventSubagent {
	list, _ := raw.([]any)
	out := make([]EventSubagent, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		sub := EventSubagent{
			AgentID:   firstString(m, "agent_id", "agentId"),
			AgentType: firstString(m, "agent_type", "agentType"),
			Task:      firstString(m, "task"),
			Summary:   firstString(m, "summary"),
			Output:    firstString(m, "output"),
			Status:    firstString(m, "status"),
		}
		if sub.Status == "" {
			sub.Status = "completed"
		}
		if sub.Task != "" || sub.AgentType != "" || sub.Summary != "" || sub.AgentID != "" {
			out = append(out, sub)
		}
	}
	return out
}

func mapHookEventName(name string) (string, bool) {
	switch name {
	case EventSessionStart, "session_start":
		return EventSessionStart, true
	case EventUserPrompt, "user_prompt", "user/message":
		return EventUserPrompt, true
	case EventPreTool, "pre_tool":
		return EventPreTool, true
	case EventPostTool, "post_tool":
		return EventPostTool, true
	case EventStop, "stop", "turn/end":
		return EventStop, true
	case EventInterrupt, "interrupt":
		return EventInterrupt, true
	case EventSessionEnd, "session_end":
		return EventSessionEnd, true
	case EventPreCompact, "pre_compact":
		return EventPreCompact, true
	case EventPostCompact, "post_compact":
		return EventPostCompact, true
	case EventSubagentStart, "subagent_start":
		return EventSubagentStart, true
	case EventSubagentStop, "subagent_stop":
		return EventSubagentStop, true
	default:
		return "", false
	}
}

func firstString(m map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := m[key]; ok {
			if s, ok := v.(string); ok {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func boolField(m map[string]any, key string) bool {
	b := boolFromAny(m[key])
	return b != nil && *b
}

func boolFromAny(v any) *bool {
	if b, ok := v.(bool); ok {
		return &b
	}
	return nil
}

func stringSlice(v any) []string {
	switch typed := v.(type) {
	case []any:
		var out []string
		for _, item := range typed {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return typed
	case string:
		if strings.TrimSpace(typed) != "" {
			return []string{typed}
		}
	}
	return nil
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i)
		}
	case float64:
		return int(n)
	case int:
		return n
	case string:
		var i int
		if _, err := fmt.Sscan(n, &i); err == nil {
			return i
		}
	}
	return 0
}

func decodeToolInput(v any) map[string]any {
	switch typed := v.(type) {
	case map[string]any:
		return typed
	case string:
		if strings.TrimSpace(typed) == "" {
			return nil
		}
		var m map[string]any
		if json.Unmarshal([]byte(typed), &m) == nil {
			return m
		}
		return map[string]any{"raw": typed}
	default:
		return nil
	}
}

// extractAttachments only keeps safe attachment metadata. Binary content,
// base64 data, URLs and signed links are never retained.
func extractAttachments(m map[string]any) []Attachment {
	var out []Attachment
	var add func(any)
	add = func(raw any) {
		switch typed := raw.(type) {
		case []any:
			for _, elem := range typed {
				add(elem)
			}
		case map[string]any:
			att := Attachment{
				Count:    intFromAny(typed["count"]),
				Filename: firstString(typed, "filename", "file_name", "name"),
				MimeType: firstString(typed, "mime_type", "mimeType", "type"),
				Note:     firstString(typed, "note", "description"),
			}
			if att.Count == 0 && att.Filename == "" && att.MimeType == "" {
				att.Count = 1
			}
			// Drop unsafe fields conservatively rather than rejecting the turn.
			if ContainsDisallowedAttachmentPayload(att.Filename) || strings.Contains(att.Filename, "://") {
				att.Filename = ""
			}
			if ContainsDisallowedAttachmentPayload(att.Note) {
				att.Note = ""
			}
			att = RedactAttachment(att)
			if att.Count > 0 || att.Filename != "" || att.MimeType != "" {
				out = append(out, att)
			}
		}
	}
	for _, key := range []string{"attachments", "prompt_attachments", "files"} {
		if v, ok := m[key]; ok {
			add(v)
		}
	}
	return out
}

func toolResponseIsError(v any) bool {
	switch typed := v.(type) {
	case map[string]any:
		for _, key := range []string{"isError", "is_error"} {
			if b, ok := typed[key].(bool); ok && b {
				return true
			}
		}
		if errVal, ok := typed["error"]; ok && errVal != nil {
			if s, ok := errVal.(string); ok {
				if strings.TrimSpace(s) != "" {
					return true
				}
			} else {
				return true
			}
		}
		if status := strings.ToLower(strings.TrimSpace(stringField(typed, "status"))); status == "failed" || status == "error" || status == "errored" {
			return true
		}
		for _, key := range []string{"message", "result", "data", "content", "tool_response"} {
			if nested, ok := typed[key]; ok && toolResponseIsError(nested) {
				return true
			}
		}
	case []any:
		for _, elem := range typed {
			if toolResponseIsError(elem) {
				return true
			}
		}
	case string:
		trimmed := strings.TrimSpace(typed)
		if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
			var decoded any
			if json.Unmarshal([]byte(trimmed), &decoded) == nil {
				return toolResponseIsError(decoded)
			}
		}
	}
	return false
}
