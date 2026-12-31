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
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	workbuddyInjectedTags = []*regexp.Regexp{
		regexp.MustCompile(`(?s)<additional_data>.*?</additional_data>\s*`),
		regexp.MustCompile(`(?s)<system_reminder>.*?</system_reminder>\s*`),
		regexp.MustCompile(`(?s)<working_memory_reminder>.*?</working_memory_reminder>\s*`),
		regexp.MustCompile(`(?s)<system-reminder[^>]*>.*?</system-reminder>\s*`),
	}
	workbuddyUserQueryTag = regexp.MustCompile(`(?s)<user_query>(.*?)</user_query>`)
)

// WorkBuddy Stop runs once per main-agent completion. The host sets generation_id
// to session.conversationRequestId, which writeHistory also stores on each item's
// providerData.conversationRequestId. Items without that exact request identity
// (including later queued prompts and custom metadata) never enter the turn.
func (c *capture) readWorkBuddy(raw []byte) error {
	var h struct {
		SessionID string `json:"session_id"`
		TurnID    string `json:"generation_id"`
		Path      string `json:"transcript_path"`
		Hook      string `json:"hook_event_name"`
		Response  string `json:"last_assistant_message"`
	}
	if json.Unmarshal(raw, &h) != nil || h.Hook != "Stop" || !isWorkbuddySessionName(h.SessionID) || strings.TrimSpace(h.TurnID) == "" {
		return errors.New("invalid WorkBuddy Stop input")
	}
	home := strings.TrimSpace(os.Getenv("WORKBUDDY_CONFIG_DIR"))
	if home == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return errors.New("missing WorkBuddy home")
		}
		home = filepath.Join(dir, ".workbuddy")
	}
	projectsRoot := filepath.Join(home, "projects")
	f, rel, err := openWorkbuddyTranscript(projectsRoot, h.Path, h.SessionID)
	if err != nil {
		return err
	}
	defer f.Close()
	fileBase := strings.TrimSuffix(filepath.Base(rel), ".jsonl")
	c.SessionID, c.TurnID = h.SessionID, h.TurnID
	c.Response = h.Response
	return c.scanWorkBuddy(f, fileBase)
}

func isWorkbuddySessionName(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name && !strings.ContainsAny(name, `/\`) && !strings.HasPrefix(name, "agent-")
}

func isWorkbuddyProjectRel(rel string) bool {
	dir := filepath.Dir(rel)
	return filepath.IsLocal(rel) && filepath.Ext(rel) == ".jsonl" && dir != "." && !strings.ContainsAny(dir, `/\`) &&
		isWorkbuddySessionName(strings.TrimSuffix(filepath.Base(rel), ".jsonl"))
}

func openWorkbuddyTranscript(projectsRoot, transcriptPath, sessionID string) (*os.File, string, error) {
	if transcriptPath != "" {
		rel, err := filepath.Rel(projectsRoot, transcriptPath)
		if err != nil || !isWorkbuddyProjectRel(rel) {
			return nil, "", errors.New("untrusted WorkBuddy transcript")
		}
		f, err := os.OpenInRoot(projectsRoot, rel)
		if err != nil {
			return nil, "", errors.New("cannot open WorkBuddy transcript")
		}
		if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
			f.Close()
			return nil, "", errors.New("invalid WorkBuddy transcript")
		}
		return f, rel, nil
	}
	root, err := os.OpenRoot(projectsRoot)
	if err != nil {
		return nil, "", errors.New("cannot open WorkBuddy projects root")
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, "", errors.New("cannot read WorkBuddy projects root")
	}
	var found string
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		rel := entry.Name() + string(filepath.Separator) + sessionID + ".jsonl"
		f, err := root.Open(rel)
		if err != nil {
			continue
		}
		st, err := f.Stat()
		f.Close()
		if err != nil || !st.Mode().IsRegular() {
			continue
		}
		if found != "" {
			return nil, "", errors.New("ambiguous WorkBuddy transcript")
		}
		found = rel
	}
	if found == "" {
		return nil, "", errors.New("missing WorkBuddy transcript")
	}
	f, err := os.OpenInRoot(projectsRoot, found)
	if err != nil {
		return nil, "", errors.New("cannot open WorkBuddy transcript")
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, "", errors.New("invalid WorkBuddy transcript")
	}
	return f, found, nil
}

func (c *capture) scanWorkBuddy(r io.Reader, fileBase string) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	calls := map[string]*event{}
	var assistantEvents []*event
	var headSessionID string
	headCount := 0
	interrupted, found := false, false
	for scanner.Scan() {
		var m map[string]any
		if json.Unmarshal(scanner.Bytes(), &m) != nil || m == nil {
			continue
		}
		if payload, ok := m["payload"].(map[string]any); ok && field(payload, "type") != "" {
			m = payload
		}
		typ := field(m, "type")
		if typ == "session-meta" {
			if sid := field(m, "sessionId", "session_id"); sid != "" && sid != fileBase {
				return errors.New("WorkBuddy session mismatch")
			}
			continue
		}
		sid := field(m, "sessionId", "session_id", "conversationId", "conversation_id", "threadId", "thread_id")
		if headCount < 10 {
			headCount++
			if headSessionID == "" {
				headSessionID = field(m, "sessionId", "session_id")
			}
		}
		if sid != "" && sid != fileBase && sid != c.SessionID {
			continue
		}
		pd, _ := m["providerData"].(map[string]any)
		if field(pd, "conversationRequestId") != c.TurnID {
			continue
		}
		found = true
		if c.Timestamp == "" {
			c.Timestamp = workbuddyTimestamp(firstDefined(m["timestamp"], m["createdAt"]))
		}
		if typ == "message" {
			role := field(m, "role")
			content := m["content"]
			if nested, ok := m["message"].(map[string]any); ok {
				if role == "" {
					role = field(nested, "role")
				}
				if content == nil {
					content = nested["content"]
				}
			}
			switch role {
			case "user":
				if pd["turnAborted"] == true {
					interrupted = true
					continue
				}
				if isWorkbuddyUserPrompt(pd) {
					if s := workbuddyPromptText(content); s != "" && c.Prompt == "" {
						c.Prompt = s
						if ts := workbuddyTimestamp(firstDefined(m["timestamp"], m["createdAt"])); ts != "" {
							c.Timestamp = ts
						}
					}
				}
			case "assistant":
				if pd["isMeta"] == true || pd["agent"] == "compact" || pd["hookEvent"] != nil || pd["hookStatus"] != nil ||
					pd["isSummary"] == true || pd["isCompacted"] == true || pd["compactType"] != nil {
					continue
				}
				if text := publicText(content); strings.TrimSpace(text) != "" {
					trimmed := strings.TrimSpace(text)
					if trimmed == "Interrupted by user" {
						interrupted = true
						continue
					}
					if strings.HasPrefix(trimmed, "<system-reminder") || strings.HasPrefix(trimmed, "<system_reminder>") {
						continue
					}
					e := &event{Kind: "progress", Output: text, Status: "success"}
					c.Events = append(c.Events, e)
					assistantEvents = append(assistantEvents, e)
				}
			}
			continue
		}
		switch typ {
		case "function_call", "custom_tool_call", "tool_call":
			name := field(m, "name", "toolName", "tool_name")
			if name == "" {
				continue
			}
			rawInput := m["arguments"]
			if rawInput == nil {
				rawInput = m["input"]
			}
			if rawInput == nil {
				rawInput = m["args"]
			}
			e := &event{Name: name, Input: stringify(rawInput)}
			if classify(name) == "subagent" {
				e.Input = taskText(e.Input)
			}
			c.Events = append(c.Events, e)
			if key := field(m, "callId", "call_id", "id"); key != "" {
				calls[key] = e
			}
		case "function_call_result", "function_call_output", "tool_result":
			st := strings.ToLower(field(m, "status"))
			if st == "in_progress" || st == "pending" || pd["isStreaming"] == true || strings.HasSuffix(field(m, "id"), "/display") {
				continue
			}
			key := field(m, "callId", "call_id")
			e := calls[key]
			if e == nil {
				continue
			}
			out := firstDefined(m["output"], m["result"], m["content"])
			e.result(out)
			switch st {
			case "failed", "failure", "error":
				e.Status = "failed"
			case "cancelled", "canceled", "interrupted", "aborted":
				e.Status = "interrupted"
			case "incomplete":
				if e.Status != "failed" {
					e.Status = "unknown"
				}
			}
			if m["is_error"] == true || m["isError"] == true {
				e.Status = "failed"
			}
			for _, holder := range []map[string]any{m, pd, asMap(pd["toolResult"])} {
				if v := holder["error"]; v != nil && v != "" && v != false {
					msg := field(asMap(v), "message", "reason", "detail")
					if msg == "" {
						msg = stringify(v)
					}
					if e.Error == "" {
						e.Error = msg
					}
					e.Status = "failed"
				}
			}
			delete(calls, key)
		}
	}
	expectedSession := fileBase
	if headSessionID != "" {
		expectedSession = headSessionID
	}
	if scanner.Err() != nil {
		return errors.New("cannot read WorkBuddy transcript")
	}
	if expectedSession != c.SessionID {
		return errors.New("WorkBuddy session mismatch")
	}
	if !found {
		return errors.New("cannot locate trusted WorkBuddy turn")
	}
	if len(assistantEvents) > 0 {
		last := assistantEvents[len(assistantEvents)-1]
		c.Response = last.Output
		for i, e := range c.Events {
			if e == last {
				c.Events = append(c.Events[:i], c.Events[i+1:]...)
				break
			}
		}
	}
	if !interrupted && strings.TrimSpace(c.Response) == "" {
		return errors.New("missing WorkBuddy turn response")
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

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func firstDefined(values ...any) any {
	for _, v := range values {
		if v != nil {
			return v
		}
	}
	return nil
}

func isWorkbuddyUserPrompt(pd map[string]any) bool {
	if pd["skipRun"] == true || pd["isCompactInternal"] == true || pd["agent"] == "compact" ||
		pd["isAdditionalData"] == true || pd["isSummary"] == true || pd["isCompacted"] == true ||
		pd["teammateMessage"] != nil || pd["compactType"] != nil {
		return false
	}
	if starts, ok := pd["startsNewUserRequest"].(bool); ok {
		return starts
	}
	return pd["isMeta"] != true
}

func workbuddyPromptText(content any) string {
	s := publicText(content)
	for _, re := range workbuddyInjectedTags {
		s = re.ReplaceAllString(s, "")
	}
	if m := workbuddyUserQueryTag.FindStringSubmatch(s); m != nil {
		s = m[1]
	}
	return strings.TrimSpace(s)
}

func workbuddyTimestamp(v any) string {
	if s, ok := v.(string); ok {
		s = strings.TrimSpace(s)
		if n, err := strconv.ParseFloat(s, 64); err == nil {
			return workbuddyTimestamp(n)
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.Format(time.RFC3339Nano)
		}
		return ""
	}
	n, ok := v.(float64)
	if !ok || n <= 0 {
		return ""
	}
	if n > 1e11 {
		return time.UnixMilli(int64(n)).UTC().Format(time.RFC3339Nano)
	}
	return time.Unix(int64(n), 0).UTC().Format(time.RFC3339Nano)
}
