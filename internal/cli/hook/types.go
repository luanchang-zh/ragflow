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

// Package hook converts public host events into memory turns.
package hook

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type CaptureConfig struct {
	InputChars  *int `yaml:"input_chars"`
	OutputChars *int `yaml:"output_chars"`
	ErrorChars  *int `yaml:"error_chars"`
}

type Execution struct {
	Kind   string `json:"kind"`
	Status string `json:"status"`
	Text   string `json:"text"`
}

type Message struct {
	UserInput      string      `json:"user_input"`
	AgentResponse  string      `json:"agent_response"`
	ConversationAt string      `json:"conversation_at,omitempty"`
	Execution      []Execution `json:"execution,omitempty"`
}

type Turn struct {
	SessionID      string
	IdempotencyKey string
	Message        Message
}

// Pairing identifiers never leave the host adapter.
type event struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Input  string `json:"input"`
	Output string `json:"output"`
	Error  string `json:"error"`
	Status string `json:"status"`
}

type capture struct {
	SessionID string   `json:"session_id"`
	TurnID    string   `json:"turn_id"`
	Timestamp string   `json:"timestamp"`
	Prompt    string   `json:"prompt"`
	Response  string   `json:"last_assistant_message"`
	Events    []*event `json:"events"`
}

func ConvertEvent(host string, raw []byte, cfg CaptureConfig) (*Turn, error) {
	var c capture
	var err error
	switch host {
	case "codex":
		err = c.readCodex(raw)
	case "dsh":
		err = c.readDSH(raw)
	case "workbuddy":
		err = c.readWorkBuddy(raw)
	default:
		return nil, errors.New("unsupported memory hook host")
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(c.SessionID) == "" {
		return nil, errors.New("missing hook session_id")
	}
	if strings.TrimSpace(c.Prompt) == "" {
		return nil, errors.New("missing current turn prompt")
	}
	return c.render(host, cfg), nil
}

func (c *capture) render(host string, cfg CaptureConfig) *Turn {
	msg := Message{UserInput: sanitizeText(c.Prompt), AgentResponse: sanitizeText(c.Response)}
	if at, err := time.Parse(time.RFC3339Nano, c.Timestamp); err == nil {
		msg.ConversationAt = at.Format(time.RFC3339Nano)
	} else if _, err := time.Parse("2006-01-02 15:04:05", c.Timestamp); err == nil {
		msg.ConversationAt = c.Timestamp
	}
	turn := &Turn{SessionID: c.SessionID}
	id := strings.TrimSpace(c.TurnID)
	if id != "" || msg.ConversationAt != "" {
		// Hash the original question before cleaning so redactions cannot collapse different prompts.
		var fallback string
		if id == "" {
			fallback = msg.ConversationAt + c.Prompt
		}
		identity, _ := json.Marshal([]string{host, c.SessionID, id, fallback})
		turn.IdempotencyKey = fmt.Sprintf("%x", sha256.Sum256(identity))
	}
	for _, e := range c.Events {
		if e == nil || isRecall(e.Name) || e.Kind == "progress" && strings.TrimSpace(e.Output) == strings.TrimSpace(c.Response) {
			continue
		}
		if x := e.render(cfg); x.Text != "" {
			msg.Execution = append(msg.Execution, x)
		}
	}
	turn.Message = msg
	return turn
}

func field(m map[string]any, keys ...string) string {
	for _, key := range keys {
		if s, ok := m[key].(string); ok && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

func stringify(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	b, _ := json.Marshal(v)
	return string(b)
}
