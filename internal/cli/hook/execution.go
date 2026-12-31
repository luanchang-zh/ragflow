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

package hook

import (
	"encoding/json"
	"strings"
)

func isRecall(name string) bool {
	name = strings.ToLower(name)
	return strings.HasPrefix(name, "mcp__ragflow-memory__") || strings.HasPrefix(name, "mcp__ragflow__memory_") || name == "memory_search_facts" || name == "memory_search_messages" || name == "memory_read_record"
}

func classify(name string) string {
	n := strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(n, "mcp__") {
		return "mcp"
	}
	switch n {
	case "read", "readfile", "read_file":
		return "read"
	case "edit", "editfile", "edit_file", "write", "writefile", "write_file", "applypatch", "apply_patch", "multiedit":
		return "edit"
	case "task", "agent", "spawn_agent", "subagent", "dispatch_agent":
		return "subagent"
	case "request_user_input", "askuserquestion", "ask_user_question", "askuserforstructuredinput", "ask_user", "approval":
		return "user_decision"
	}
	return "tool"
}

func status(raw string) string {
	switch strings.ToLower(raw) {
	case "failed", "failure", "error", "errored":
		return "failed"
	case "interrupted", "aborted", "canceled", "cancelled":
		return "interrupted"
	case "success", "succeeded", "completed", "complete", "ok":
		return "success"
	default:
		return "unknown"
	}
}

func (e *event) render(cfg CaptureConfig) Execution {
	kind := e.Kind
	switch kind {
	case "read", "edit", "tool", "mcp", "subagent", "progress", "user_decision":
	default:
		kind = classify(e.Name)
	}
	var lines []string
	if name := strings.TrimSpace(sanitizeText(e.Name)); name != "" {
		lines = append(lines, name)
	}
	add := func(label, s string, limit *int, budget int) {
		if limit != nil {
			budget = *limit
		}
		if budget <= 0 || strings.TrimSpace(s) == "" {
			return
		}
		lines = append(lines, label+truncateHeadTail(sanitizeText(s), budget))
	}
	add("Input: ", e.Input, cfg.InputChars, 512)
	add("Output: ", e.Output, cfg.OutputChars, 1024)
	add("Error: ", e.Error, cfg.ErrorChars, 512)
	return Execution{Kind: kind, Status: status(e.Status), Text: strings.Join(lines, "\n")}
}

// A result may have several representations. Prefer the first non-empty public
// text, while retaining explicit errors and the exit code independently.
func (e *event) result(v any) {
	if v == nil {
		return
	}
	if e.Status == "" {
		e.Status = "success"
	}
	if s, ok := v.(string); ok && strings.HasPrefix(strings.TrimSpace(s), "{") {
		var m map[string]any
		if json.Unmarshal([]byte(s), &m) == nil {
			for _, k := range []string{"stdout", "stderr", "output", "content", "structuredContent", "exit_code", "error", "isError", "status", "result"} {
				if _, ok := m[k]; ok {
					v = m
					break
				}
			}
		}
	}
	e.Output = e.resultText(v, 0)
}

func (e *event) resultText(v any, depth int) string {
	if depth > 12 || v == nil {
		return ""
	}
	switch m := v.(type) {
	case []any:
		var parts []string
		for _, b := range m {
			if s := e.resultText(b, depth+1); strings.TrimSpace(s) != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		switch field(m, "type") {
		case "image", "audio", "binary", "resource", "thinking", "reasoning", "tool_use", "tool_call", "summary_text", "input_image", "output_image", "tool-call", "redacted_thinking":
			return ""
		}
		if s := field(m, "status"); s != "" && e.Status != "failed" && e.Status != "interrupted" {
			e.Status = status(s)
		}
		if err := m["error"]; err != nil && err != false && err != "" {
			e.Error = stringify(err)
			if obj, ok := err.(map[string]any); ok {
				if s := field(obj, "message", "reason", "detail"); s != "" {
					e.Error = s
				}
			}
			e.Status = "failed"
		} else if stderr := field(m, "stderr"); stderr != "" {
			e.Error = stderr
		}
		if m["isError"] == true || m["is_error"] == true || m["success"] == false {
			e.Status = "failed"
		}
		for _, k := range []string{"exit_code", "exitCode"} {
			if code := stringify(m[k]); code != "" && code != "0" {
				e.Status = "failed"
			}
		}
		known := false
		for _, k := range []string{"aggregated_output", "stdout", "output", "content", "text", "structuredContent", "result", "message"} {
			if x, ok := m[k]; ok {
				known = true
				if s := e.resultText(x, depth+1); strings.TrimSpace(s) != "" {
					return s
				}
			}
		}
		if known || m["error"] != nil || m["stderr"] != nil || m["status"] != nil || m["exit_code"] != nil {
			return ""
		}
	}
	return stringify(v)
}
