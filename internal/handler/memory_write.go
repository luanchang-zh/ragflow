package handler

import (
	"github.com/gin-gonic/gin"
	"ragflow/internal/permission"
	"ragflow/internal/service"
	"strings"
)

func (h *MemoryHandler) addRawMessage(c *gin.Context, body []byte) {
	req, e := service.DecodeMemoryRawWriteRequest(body)
	if e != nil {
		respondMemoryAgentError(c, e)
		return
	}
	if via, _ := c.Get("auth_via_api_token"); via == true && strings.TrimSpace(req.UserID) == "" {
		respondMemoryAgentError(c, service.NewMemoryAgentInvalidArgumentError("user_id is required for API token requests."))
		return
	}
	if via, _ := c.Get("auth_via_api_token"); via != true {
		req.UserID = permission.UserIDFromContext(c.Request.Context())
	}
	receipt, e := h.memoryService.SaveRawMemory(c.Request.Context(), req.MemoryID, req)
	if e != nil {
		respondMemoryAgentError(c, e)
		return
	}
	h.respondMemoryAgentSuccess(c, receipt)
}
