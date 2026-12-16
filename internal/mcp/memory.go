package mcp

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"ragflow/internal/service"
)

// ToolGroup names a cohesive set of MCP tools mounted onto an entrypoint.
type ToolGroup string

const (
	ToolGroupDataset ToolGroup = "dataset"
	ToolGroupChat    ToolGroup = "chat"
	ToolGroupMemory  ToolGroup = "memory"
)

// MemoryConnector bridges the MCP Memory tool group to MemoryService.
type MemoryConnector interface {
	SearchMemory(ctx context.Context, memoryID string, req *service.MemoryAgentSearchRequest) (*service.MemoryAgentSearchResponse, *service.MemoryAgentError)
	GetMemory(ctx context.Context, memoryID, id string) (*service.MemoryAgentRecord, *service.MemoryAgentError)
}

// MemoryWriteConnector saves a Raw in the host-bound memory.
type MemoryWriteConnector interface {
	AddMemory(context.Context, string, *service.MemoryRawWriteRequest) (*service.MemoryRawWriteReceipt, *service.MemoryAgentError)
}

// MemoryEntryOptions contains trusted host defaults, never model arguments.
type MemoryEntryOptions struct {
	AgentID          string
	SessionID        string
	UserID           string
	MemoryID         string
	MaxResponseBytes int
}

//go:embed memory_tools.json
var memoryToolsJSON []byte

type rpcRequestIDContextKey struct{}

func withRPCRequestID(ctx context.Context, rawID json.RawMessage) context.Context {
	if len(rawID) == 0 {
		return ctx
	}
	copied := make(json.RawMessage, len(rawID))
	copy(copied, rawID)
	return context.WithValue(ctx, rpcRequestIDContextKey{}, copied)
}

func rpcRequestIDFromContext(ctx context.Context) json.RawMessage {
	if raw, ok := ctx.Value(rpcRequestIDContextKey{}).(json.RawMessage); ok && len(raw) > 0 {
		return raw
	}
	return json.RawMessage("0")
}

func loadMemoryTools() []*sdk.Tool {
	var tools []*sdk.Tool
	if err := json.Unmarshal(memoryToolsJSON, &tools); err != nil {
		panic(err)
	}
	return tools
}

func registerMemoryToolGroup(server *sdk.Server, connector MemoryConnector, opts MemoryEntryOptions) ([]*sdk.Tool, map[string]struct{}) {
	tools := loadMemoryTools()
	allowed := make(map[string]struct{}, len(tools))
	maxBytes := opts.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = service.DefaultMemoryAgentMaxResponseBytes
	}
	targetMemoryID := strings.TrimSpace(opts.MemoryID)

	for _, tool := range tools {
		t := tool
		allowed[t.Name] = struct{}{}
		switch t.Name {
		case "memory_add":
			server.AddTool(t, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				var input struct {
					Content *string `json:"content"`
				}
				dec := json.NewDecoder(bytes.NewReader(normalizeToolArguments(req.Params.Arguments)))
				dec.DisallowUnknownFields()
				if err := dec.Decode(&input); err != nil || input.Content == nil || strings.TrimSpace(*input.Content) == "" {
					return memoryToolErrorResult(service.NewMemoryAgentInvalidArgumentError("Only non-whitespace content is accepted.")), nil
				}
				if err := dec.Decode(new(any)); err != io.EOF {
					return memoryToolErrorResult(service.NewMemoryAgentInvalidArgumentError("Unexpected trailing JSON data.")), nil
				}
				key := ""
				if value, ok := req.Params.Meta["ragflow.io/idempotencyKey"]; ok {
					var valid bool
					key, valid = value.(string)
					if !valid {
						return memoryToolErrorResult(service.NewMemoryAgentInvalidArgumentError("Invalid explicit idempotency key.")), nil
					}
					if err := service.ValidateMemoryOperationKey(key); err != nil {
						return memoryToolErrorResult(err), nil
					}
				}
				if targetMemoryID == "" {
					return memoryToolErrorResult(service.NewMemoryAgentScopeUnavailableError()), nil
				}
				writer, ok := connector.(MemoryWriteConnector)
				if !ok {
					return memoryToolErrorResult(service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "Memory writer is unavailable.", true)), nil
				}
				entryAgent := opts.AgentID
				if entryAgent == "" {
					entryAgent = "mcp"
				}
				result, err := writer.AddMemory(ctx, targetMemoryID, &service.MemoryRawWriteRequest{Content: input.Content, Origin: "agent", IdempotencyKey: key, AgentID: entryAgent, SessionID: opts.SessionID, UserID: opts.UserID})
				if err != nil {
					return memoryToolErrorResult(err), nil
				}
				return memoryToolSuccessResult(ctx, result, maxBytes), nil
			})
		case "memory_search":
			server.AddTool(t, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				rawArgs := normalizeToolArguments(req.Params.Arguments)
				searchReq, argErr := service.DecodeMemoryAgentSearchRequest(rawArgs, false)
				if argErr != nil {
					return memoryToolErrorResult(argErr), nil
				}
				if targetMemoryID == "" {
					return memoryToolErrorResult(service.NewMemoryAgentScopeUnavailableError()), nil
				}
				if connector == nil {
					return memoryToolErrorResult(service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "memory service is not initialized", true)), nil
				}
				resp, svcErr := connector.SearchMemory(ctx, targetMemoryID, searchReq)
				if svcErr != nil {
					return memoryToolErrorResult(svcErr), nil
				}
				return memoryToolSuccessResult(ctx, resp, maxBytes), nil
			})
		case "memory_get":
			server.AddTool(t, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				rawArgs := normalizeToolArguments(req.Params.Arguments)
				id, argErr := decodeMemoryGetArguments(rawArgs)
				if argErr != nil {
					return memoryToolErrorResult(argErr), nil
				}
				if targetMemoryID == "" {
					return memoryToolErrorResult(service.NewMemoryAgentScopeUnavailableError()), nil
				}
				if connector == nil {
					return memoryToolErrorResult(service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "memory service is not initialized", true)), nil
				}
				record, svcErr := connector.GetMemory(ctx, targetMemoryID, id)
				if svcErr != nil {
					return memoryToolErrorResult(svcErr), nil
				}
				return memoryToolSuccessResult(ctx, record, maxBytes), nil
			})
		}
	}
	return tools, allowed
}

func normalizeToolArguments(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte("{}")
	}
	return trimmed
}

func validateCallToolArgumentsStructure(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] != '{' {
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "tool arguments must be a JSON object"}
	}
	return nil
}

func decodeMemoryGetArguments(body []byte) (string, *service.MemoryAgentError) {
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(body)))
	tok, err := dec.Token()
	if err != nil {
		return "", service.NewMemoryAgentInvalidArgumentError("arguments must be a JSON object")
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return "", service.NewMemoryAgentInvalidArgumentError("arguments must be a JSON object")
	}

	var idRaw json.RawMessage
	hasID := false
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return "", service.NewMemoryAgentInvalidArgumentError("invalid argument key")
		}
		key, ok := keyTok.(string)
		if !ok {
			return "", service.NewMemoryAgentInvalidArgumentError("invalid argument key")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return "", service.NewMemoryAgentInvalidArgumentError(fmt.Sprintf("invalid value for argument %s", key))
		}
		if key != "id" {
			return "", service.NewMemoryAgentInvalidArgumentError(fmt.Sprintf("unknown field: %s", key))
		}
		hasID = true
		idRaw = val
	}
	if _, err := dec.Token(); err != nil {
		return "", service.NewMemoryAgentInvalidArgumentError("invalid JSON arguments")
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", service.NewMemoryAgentInvalidArgumentError("unexpected trailing JSON data")
	}
	if !hasID {
		return "", service.NewMemoryAgentInvalidArgumentError("id is required")
	}
	trimmedVal := bytes.TrimSpace(idRaw)
	if len(trimmedVal) == 0 || trimmedVal[0] != '"' {
		return "", service.NewMemoryAgentInvalidArgumentError("id must be a string")
	}
	var id string
	if err := json.Unmarshal(trimmedVal, &id); err != nil {
		return "", service.NewMemoryAgentInvalidArgumentError("id must be a string")
	}
	if strings.TrimSpace(id) == "" {
		return "", service.NewMemoryAgentInvalidArgumentError("id must not be empty or whitespace")
	}
	return id, nil
}

func memoryToolSuccessResult(ctx context.Context, payload any, maxBytes int) *sdk.CallToolResult {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return memoryToolErrorResult(service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "failed to encode response", true))
	}
	res := &sdk.CallToolResult{
		IsError:           false,
		StructuredContent: json.RawMessage(encoded),
		Content:           []sdk.Content{&sdk.TextContent{Text: string(encoded)}},
	}
	wireBytes, err := marshalJSONRPCResultEnvelope(rpcRequestIDFromContext(ctx), res)
	if err != nil {
		return memoryToolErrorResult(service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "failed to encode response", true))
	}
	if sizeErr := service.CheckMemoryAgentResponseSize(wireBytes, maxBytes); sizeErr != nil {
		return memoryToolErrorResult(sizeErr)
	}
	return res
}

func memoryToolErrorResult(agentErr *service.MemoryAgentError) *sdk.CallToolResult {
	if agentErr == nil {
		agentErr = service.NewMemoryAgentError(service.MemoryAgentErrUnavailable, "internal server error", true)
	}
	encoded, err := json.Marshal(agentErr.Envelope())
	if err != nil {
		encoded = []byte(`{"error":{"code":"UNAVAILABLE","message":"internal server error","retryable":true}}`)
	}
	return &sdk.CallToolResult{
		IsError:           true,
		StructuredContent: json.RawMessage(encoded),
		Content:           []sdk.Content{&sdk.TextContent{Text: string(encoded)}},
	}
}

func marshalJSONRPCResultEnvelope(reqID json.RawMessage, res *sdk.CallToolResult) ([]byte, error) {
	return json.Marshal(struct {
		JSONRPC string              `json:"jsonrpc"`
		ID      json.RawMessage     `json:"id"`
		Result  *sdk.CallToolResult `json:"result"`
	}{
		JSONRPC: "2.0",
		ID:      reqID,
		Result:  res,
	})
}

// handleStrictMemoryJSONRPCPrecheck ensures unknown JSON-RPC methods return
// top-level -32601 and malformed tools/call structures return top-level -32602
// as JSON-RPC 2.0 responses instead of plain-text HTTP 400 errors.
func handleStrictMemoryJSONRPCPrecheck(w http.ResponseWriter, body []byte) bool {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(trimmed, &req); err != nil || req.Method == "" {
		return false
	}
	// Let notifications pass through to SDK (202 Accepted).
	if len(bytes.TrimSpace(req.ID)) == 0 && strings.HasPrefix(req.Method, "notifications/") {
		return false
	}

	switch req.Method {
	case "initialize", "ping", "tools/list":
		return false
	case "tools/call":
		paramsTrimmed := bytes.TrimSpace(req.Params)
		if len(paramsTrimmed) == 0 || paramsTrimmed[0] != '{' {
			writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeInvalidParams, "tools/call params must be a JSON object")
			return true
		}
		var params map[string]json.RawMessage
		if err := json.Unmarshal(paramsTrimmed, &params); err != nil {
			writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeInvalidParams, "tools/call params must be a JSON object")
			return true
		}
		rawName, hasName := params["name"]
		if !hasName {
			writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeInvalidParams, "tool name is required")
			return true
		}
		var name string
		if err := json.Unmarshal(rawName, &name); err != nil || strings.TrimSpace(name) == "" {
			writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeInvalidParams, "tool name must be a non-empty string")
			return true
		}
		if rawArgs, hasArgs := params["arguments"]; hasArgs {
			argsTrimmed := bytes.TrimSpace(rawArgs)
			if len(argsTrimmed) == 0 || argsTrimmed[0] != '{' {
				writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeInvalidParams, "tool arguments must be a JSON object")
				return true
			}
		}
		return false
	default:
		writeJSONRPCErrorResponse(w, req.ID, jsonrpc.CodeMethodNotFound, fmt.Sprintf("method not found: %s", req.Method))
		return true
	}
}

func writeJSONRPCErrorResponse(w http.ResponseWriter, rawID json.RawMessage, code int64, message string) {
	id := bytes.TrimSpace(rawID)
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	payload, err := json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   struct {
			Code    int64  `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}{
		JSONRPC: "2.0",
		ID:      id,
		Error: struct {
			Code    int64  `json:"code"`
			Message string `json:"message"`
		}{
			Code:    code,
			Message: message,
		},
	})
	if err != nil {
		http.Error(w, message, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}
