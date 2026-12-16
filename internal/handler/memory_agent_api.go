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

package handler

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"ragflow/internal/common"
	"ragflow/internal/service"
)

type memoryAgentHTTPEnvelope struct {
	Code    common.ErrorCode `json:"code"`
	Message string           `json:"message"`
	Data    interface{}      `json:"data"`
}

// SearchAgentMemory handles POST /api/v1/memories/:memory_id/search.
func (h *MemoryHandler) SearchAgentMemory(c *gin.Context) {
	memoryID := strings.TrimSpace(c.Param("memory_id"))
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		respondMemoryAgentError(c, service.NewMemoryAgentInvalidArgumentError("failed to read request body"))
		return
	}

	req, agentErr := service.DecodeMemoryAgentSearchRequest(body, true)
	if agentErr != nil {
		respondMemoryAgentError(c, agentErr)
		return
	}

	if h == nil || h.memoryService == nil {
		respondMemoryAgentError(c, service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "memory service is not initialized", true))
		return
	}

	resp, agentErr := h.memoryService.SearchAgentMemory(c.Request.Context(), memoryID, req)
	if agentErr != nil {
		respondMemoryAgentError(c, agentErr)
		return
	}

	h.respondMemoryAgentSuccess(c, resp)
}

// getAgentMessageContent serves GET /api/v1/messages/:memory_message/content?view=...
func (h *MemoryHandler) getAgentMessageContent(c *gin.Context, view string) {
	if view != "agent" {
		respondMemoryAgentError(c, service.NewMemoryAgentInvalidArgumentError("unsupported view parameter"))
		return
	}

	if h == nil || h.memoryService == nil {
		respondMemoryAgentError(c, service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "memory service is not initialized", true))
		return
	}

	memoryID, rawMessageID, ok := splitMemoryAgentMessagePath(c.Param("memory_message"))
	if !ok {
		respondMemoryAgentError(c, service.NewMemoryAgentNotFoundError())
		return
	}

	record, agentErr := h.memoryService.GetAgentMemoryMessage(c.Request.Context(), memoryID, rawMessageID)
	if agentErr != nil {
		respondMemoryAgentError(c, agentErr)
		return
	}

	h.respondMemoryAgentSuccess(c, record)
}

func splitMemoryAgentMessagePath(memoryMessage string) (string, string, bool) {
	parts := strings.Split(memoryMessage, ":")
	if len(parts) != 2 {
		return "", "", false
	}
	memoryID := strings.TrimSpace(parts[0])
	if memoryID == "" {
		return "", "", false
	}
	return memoryID, parts[1], true
}

func (h *MemoryHandler) respondMemoryAgentSuccess(c *gin.Context, data interface{}) {
	encoded, err := json.Marshal(memoryAgentHTTPEnvelope{
		Code:    common.CodeSuccess,
		Message: "success",
		Data:    data,
	})
	if err != nil {
		respondMemoryAgentError(c, service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "failed to encode response", true))
		return
	}
	maxBytes := service.DefaultMemoryAgentMaxResponseBytes
	if h != nil && h.agentMaxResponseBytes > 0 {
		maxBytes = h.agentMaxResponseBytes
	}
	if sizeErr := service.CheckMemoryAgentResponseSize(encoded, maxBytes); sizeErr != nil {
		respondMemoryAgentError(c, sizeErr)
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", encoded)
}

func respondMemoryAgentError(c *gin.Context, agentErr *service.MemoryAgentError) {
	if agentErr == nil {
		agentErr = service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "internal server error", true)
	}
	encoded, err := json.Marshal(memoryAgentHTTPEnvelope{
		Code:    agentErr.CommonErrorCode(),
		Message: agentErr.OuterMessage(),
		Data:    agentErr.Envelope(),
	})
	if err != nil {
		common.RespondError(c, common.CodeServerError, agentErr.Error())
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", encoded)
}
