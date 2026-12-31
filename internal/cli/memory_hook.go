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

package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"ragflow/internal/cli/hook"
)

// ReportMemoryTurn sends one completed host turn using the selected CLI connection.
func (c *CLI) ReportMemoryTurn(ctx context.Context, host, memoryID, userID string, raw []byte) error {
	if c.Config == nil || c.Config.APIClientConfig == nil {
		return errors.New("missing API configuration")
	}
	cfg := c.Config.APIClientConfig
	client := c.APIServerClientMap[cfg.CurrentAPIServer]
	if client == nil || client.APIKey == nil && client.LoginToken == nil {
		return errors.New("memory hook requires an authenticated API connection")
	}
	if memoryID == "" || client.APIKey != nil && userID == "" {
		return errors.New("missing memory hook destination or user")
	}
	turn, err := hook.ConvertEvent(host, raw, cfg.Capture)
	if err != nil {
		return err
	}
	headers := map[string]string{}
	if turn.IdempotencyKey != "" {
		headers["Idempotency-Key"] = turn.IdempotencyKey
	}
	resp, err := client.RequestWithContext(ctx, 1, http.MethodPost, "/messages", "api", headers, map[string]any{
		"memory_id":  memoryID,
		"user_id":    userID,
		"agent_id":   host,
		"session_id": turn.SessionID,
		"messages":   []hook.Message{turn.Message},
	})
	if err != nil {
		return err
	}
	if resp.Fail != 0 {
		return fmt.Errorf("memory hook rejected (HTTP %d)", resp.StatusCode)
	}
	return nil
}
