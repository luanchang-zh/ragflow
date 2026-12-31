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
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Only read rollout files under the local sessions root. os.Root also
// confines symlink traversal between path validation and open.
func (c *capture) readCodex(raw []byte) error {
	var h struct {
		SessionID string `json:"session_id"`
		TurnID    string `json:"turn_id"`
		Path      string `json:"transcript_path"`
		Hook      string `json:"hook_event_name"`
		Response  string `json:"last_assistant_message"`
	}
	if json.Unmarshal(raw, &h) != nil || h.SessionID == "" || h.TurnID == "" || h.Hook != "Stop" && h.Hook != "Interrupt" {
		return errors.New("invalid Codex completion")
	}
	home := os.Getenv("CODEX_HOME")
	if home == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return errors.New("missing Codex home")
		}
		home = filepath.Join(dir, ".codex")
	}
	root := filepath.Join(home, "sessions")
	rel, err := filepath.Rel(root, h.Path)
	if err != nil || !filepath.IsLocal(rel) || filepath.Ext(rel) != ".jsonl" {
		return errors.New("untrusted Codex transcript")
	}
	f, err := os.OpenInRoot(root, rel)
	if err != nil {
		return errors.New("cannot open Codex transcript")
	}
	defer f.Close()
	if s, err := f.Stat(); err != nil || !s.Mode().IsRegular() {
		return errors.New("invalid Codex transcript")
	}
	c.SessionID, c.TurnID = h.SessionID, h.TurnID
	if err := c.scanCodex(f, h.Hook == "Interrupt"); err != nil {
		return err
	}
	if h.Response != "" {
		c.Response = h.Response
	}
	return nil
}

func (c *capture) scanCodex(r io.Reader, interrupted bool) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	trusted, active := false, false
	calls := map[string]*event{}
	// Both Codex channels can publish the same public message, in either order.
	progress := map[string]int{}
	responses := map[string]int{}
	var fallbackPrompt string
	// Keep the real native items when an exec wrapper has emitted explicit host
	// evidence. A wrapper without native evidence remains an ordinary tool.
	wrappers := map[string]int{}
	native := map[string]bool{}
	for scanner.Scan() {
		var rec struct {
			Type      string
			Timestamp string
			Payload   map[string]any
		}
		if json.Unmarshal(scanner.Bytes(), &rec) != nil {
			continue
		}
		p := rec.Payload
		typ := field(p, "type")
		if rec.Type == "session_meta" {
			if active {
				break
			}
			trusted = field(p, "id", "session_id") == c.SessionID && p["parent_thread_id"] == nil
			if source, ok := p["source"].(map[string]any); ok && source["subagent"] != nil {
				trusted = false
			}
			continue
		}
		id := field(p, "turn_id", "turnId")
		if rec.Type == "event_msg" && (typ == "task_started" || typ == "turn_started") {
			if active {
				break
			}
			active = trusted && id == c.TurnID
			if active {
				c.Timestamp = rec.Timestamp
			}
			continue
		}
		if !active || id != "" && id != c.TurnID {
			continue
		}
		if thread := field(p, "thread_id"); thread != "" && thread != c.SessionID {
			continue
		}
		if rec.Type == "event_msg" {
			if typ == "task_complete" || typ == "turn_complete" || typ == "turn_aborted" || typ == "task_aborted" {
				interrupted = interrupted || strings.HasSuffix(typ, "aborted")
				if s := field(p, "last_agent_message"); s != "" {
					c.Response = s
				}
				break
			}
			if typ == "user_message" {
				if s := publicText(p["message"]); s != "" {
					c.Prompt = s
				}
			}
			if typ != "item_completed" {
				continue
			}
			item, _ := p["item"].(map[string]any)
			switch field(item, "type") {
			case "UserMessage":
				if s := publicText(item["content"]); s != "" {
					c.Prompt = s
				}
			case "AgentMessage":
				if e := c.assistant(item); e != nil {
					if responses[e.Output] > 0 {
						responses[e.Output]--
						c.Events = c.Events[:len(c.Events)-1]
					} else {
						progress[e.Output]++
					}
				}
			default:
				before := len(c.Events)
				c.completedItem(item, calls)
				if len(c.Events) > before && len(wrappers) == 1 && len(calls) == 1 {
					for key := range wrappers {
						native[key] = true
					}
				}
			}
			continue
		}
		if rec.Type != "response_item" {
			continue
		}
		switch typ {
		case "message":
			switch field(p, "role") {
			case "user":
				if text := publicText(p["content"]); text != "" && fallbackPrompt == "" {
					fallbackPrompt = text
				}
			case "assistant":
				if e := c.assistant(p); e != nil {
					if progress[e.Output] > 0 {
						c.Events = c.Events[:len(c.Events)-1]
						progress[e.Output]--
					} else {
						responses[e.Output]++
					}
				}
			}
		case "function_call", "custom_tool_call":
			name := field(p, "name")
			if ns := field(p, "namespace"); strings.HasPrefix(ns, "mcp__") {
				name = ns + "__" + name
			}
			e := &event{Name: name, Input: field(p, "input", "arguments")}
			if e.Input == "" {
				e.Input = stringify(p["arguments"])
			}
			if classify(name) == "subagent" {
				e.Input = taskText(e.Input)
			}
			c.Events = append(c.Events, e)
			if key := field(p, "call_id"); key != "" {
				calls[key] = e
				if name == "exec" {
					wrappers[key] = len(c.Events) - 1
				}
			}
		case "function_call_output", "custom_tool_call_output":
			key := field(p, "call_id")
			if e := calls[key]; e != nil {
				if native[key] && p["output"] != nil {
					c.Events[wrappers[key]] = nil
				} else if classify(e.Name) == "subagent" {
					e.result(finalResult(p["output"]))
				} else {
					e.result(p["output"])
				}
				delete(calls, key)
				delete(wrappers, key)
			}
		}
	}
	if !active || scanner.Err() != nil {
		return errors.New("cannot locate trusted Codex turn")
	}
	if c.Prompt == "" {
		c.Prompt = fallbackPrompt
	}
	if interrupted {
		for _, e := range calls {
			if e.Status == "" {
				e.Status = "interrupted"
			}
		}
	}
	return nil
}

func (c *capture) assistant(m map[string]any) *event {
	s := publicText(m["content"])
	if s == "" {
		return nil
	}
	switch field(m, "phase") {
	case "final_answer":
		c.Response = s
	case "commentary":
		e := &event{Kind: "progress", Output: s, Status: "success"}
		c.Events = append(c.Events, e)
		return e
	}
	return nil
}

func publicText(raw any) string {
	if s, ok := raw.(string); ok {
		raw = []any{map[string]any{"type": "text", "text": s}}
	}
	blocks, _ := raw.([]any)
	var parts []string
	for _, b := range blocks {
		m, _ := b.(map[string]any)
		switch strings.ToLower(field(m, "type")) {
		case "text", "input_text", "output_text":
			s := field(m, "text")
			if s == "" {
				continue
			}
			injected := false
			for _, prefix := range []string{"# AGENTS.md instructions", "<environment_context>", "<permissions instructions>", "<skill>", "<skills_instructions>", "<developer>", "<mcp_instructions>", "<ragflow-memory>", "<subagent_notification>"} {
				if strings.HasPrefix(strings.TrimSpace(s), prefix) {
					injected = true
					break
				}
			}
			if !injected {
				parts = append(parts, s)
			}
		}
	}
	return strings.Join(parts, "\n")
}

func taskText(input string) string {
	var m map[string]any
	if json.Unmarshal([]byte(input), &m) == nil {
		return field(m, "prompt", "message", "task", "description")
	}
	return input
}

func finalResult(v any) any {
	if s, ok := v.(string); ok {
		var m map[string]any
		if json.Unmarshal([]byte(s), &m) != nil {
			return s
		}
		v = m
	}
	if m, ok := v.(map[string]any); ok {
		if result := field(m, "final_answer", "summary", "last_assistant_message", "result"); result != "" {
			return result
		}
		if m["error"] != nil {
			return map[string]any{"error": m["error"]}
		}
	}
	return nil
}

func (c *capture) completedItem(m map[string]any, calls map[string]*event) {
	e := &event{}
	var result any
	switch field(m, "type") {
	case "CommandExecution":
		e.Name = "exec_command"
		e.Input = stringify(m["command"])
		result = m
	case "McpToolCall":
		e.Name = "mcp__" + field(m, "server") + "__" + field(m, "tool")
		e.Input = stringify(m["arguments"])
		result = m["result"]
	case "FileChange":
		e.Name = "apply_patch"
		e.Input = stringify(m["changes"])
		result = m
	case "WebSearch":
		e.Name = "WebSearch"
		e.Input = field(m, "query")
		result = m["results"]
	case "SubAgentActivity":
		if field(m, "kind") != "completed" {
			return
		}
		e.Name = "subagent"
		e.Input = field(m, "task", "prompt")
		result = field(m, "summary", "final_answer")
		if e.Input == "" && result == "" {
			return
		}
	default:
		return
	}
	if prior := calls[field(m, "id", "call_id")]; prior != nil {
		e = prior
	} else {
		c.Events = append(c.Events, e)
	}
	if err := m["error"]; err != nil {
		result = map[string]any{"error": err}
	}
	e.result(result)
	if s := status(field(m, "status")); s == "failed" || s == "interrupted" {
		e.Status = s
	}
}
