// Package mcp exposes native RAGFlow services through the official MCP SDK.
package mcp

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Connector is the service boundary shared by both MCP transports.
type Connector interface {
	ListDatasets(context.Context, int, int, string, bool) (string, error)
	ListChats(context.Context, int, int, string, bool) (string, error)
	Retrieval(context.Context, RetrievalRequest) (string, error)
}

type RetrievalRequest struct {
	DatasetIDs             []string `json:"dataset_ids"`
	DocumentIDs            []string `json:"document_ids"`
	Question               string   `json:"question"`
	Page                   int      `json:"page"`
	PageSize               int      `json:"page_size"`
	SimilarityThreshold    float64  `json:"similarity_threshold"`
	VectorSimilarityWeight float64  `json:"vector_similarity_weight"`
	TopK                   int      `json:"top_k"`
	RerankID               string   `json:"rerank_id,omitempty"`
	Keyword                bool     `json:"keyword"`
}

// toolsJSON contains the schemas and base descriptions from mcp/server/server.py.
//
//go:embed tools.json
var toolsJSON []byte

type serverGroupConfig struct {
	groups                 []ToolGroup
	connector              Connector
	memoryConnector        MemoryConnector
	memoryOpts             MemoryEntryOptions
	strictProtocolToolErrs bool
}

func textResult(text string) *sdk.CallToolResult {
	return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: text}}}
}

func loadCoreTools() []*sdk.Tool {
	var tools []*sdk.Tool
	if err := json.Unmarshal(toolsJSON, &tools); err != nil {
		panic(err)
	}
	return tools
}

func newServer(ctx context.Context, connector Connector) *sdk.Server {
	return newServerForGroups(ctx, serverGroupConfig{
		groups:    []ToolGroup{ToolGroupDataset, ToolGroupChat},
		connector: connector,
	})
}

func newMemoryServer(ctx context.Context, connector MemoryConnector, opts MemoryEntryOptions) *sdk.Server {
	return newServerForGroups(ctx, serverGroupConfig{
		groups:                 []ToolGroup{ToolGroupMemory},
		memoryConnector:        connector,
		memoryOpts:             opts,
		strictProtocolToolErrs: true,
	})
}

func newServerForGroups(ctx context.Context, cfg serverGroupConfig) *sdk.Server {
	server := sdk.NewServer(&sdk.Implementation{Name: "ragflow-mcp-server", Version: "1.0.0"}, &sdk.ServerOptions{
		Capabilities:              &sdk.ServerCapabilities{Tools: &sdk.ToolCapabilities{}},
		SupportedProtocolVersions: []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"},
	})

	type registeredTool struct {
		tool  *sdk.Tool
		group ToolGroup
	}
	var manifest []registeredTool
	allowed := make(map[string]struct{})

	hasDatasetGroup := slices.Contains(cfg.groups, ToolGroupDataset)
	hasChatGroup := slices.Contains(cfg.groups, ToolGroupChat)
	hasMemoryGroup := slices.Contains(cfg.groups, ToolGroupMemory)

	if hasDatasetGroup || hasChatGroup {
		coreTools := loadCoreTools()
		type pageInput struct {
			Page     int `json:"page"`
			PageSize int `json:"page_size"`
		}
		if hasDatasetGroup {
			sdk.AddTool(server, coreTools[0], func(ctx context.Context, _ *sdk.CallToolRequest, input RetrievalRequest) (*sdk.CallToolResult, any, error) {
				text, err := cfg.connector.Retrieval(ctx, input)
				return textResult(text), nil, err
			})
			sdk.AddTool(server, coreTools[1], func(ctx context.Context, _ *sdk.CallToolRequest, input pageInput) (*sdk.CallToolResult, any, error) {
				text, err := cfg.connector.ListDatasets(ctx, input.Page, input.PageSize, "create_time", true)
				return textResult(text), nil, err
			})
			manifest = append(manifest,
				registeredTool{tool: coreTools[0], group: ToolGroupDataset},
				registeredTool{tool: coreTools[1], group: ToolGroupDataset},
			)
			allowed[coreTools[0].Name] = struct{}{}
			allowed[coreTools[1].Name] = struct{}{}
		}
		if hasChatGroup {
			sdk.AddTool(server, coreTools[2], func(ctx context.Context, _ *sdk.CallToolRequest, input pageInput) (*sdk.CallToolResult, any, error) {
				text, err := cfg.connector.ListChats(ctx, input.Page, input.PageSize, "create_time", true)
				return textResult(text), nil, err
			})
			manifest = append(manifest, registeredTool{tool: coreTools[2], group: ToolGroupChat})
			allowed[coreTools[2].Name] = struct{}{}
		}
	}

	if hasMemoryGroup {
		memoryTools, memoryAllowed := registerMemoryToolGroup(server, cfg.memoryConnector, cfg.memoryOpts)
		for _, tool := range memoryTools {
			manifest = append(manifest, registeredTool{tool: tool, group: ToolGroupMemory})
		}
		for name := range memoryAllowed {
			allowed[name] = struct{}{}
		}
	}

	requestContext := ctx
	server.AddReceivingMiddleware(func(next sdk.MethodHandler) sdk.MethodHandler {
		return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
			ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			stop := context.AfterFunc(requestContext, cancel)
			defer stop()
			if method == "tools/list" {
				var datasets, chats string
				var err error
				if hasDatasetGroup {
					datasets, err = cfg.connector.ListDatasets(ctx, 1, -1, "create_time", true)
					if err != nil {
						return nil, err
					}
				}
				if hasChatGroup {
					chats, err = cfg.connector.ListChats(ctx, 1, 30, "create_time", true)
					if err != nil {
						return nil, err
					}
				}
				result := &sdk.ListToolsResult{Tools: make([]*sdk.Tool, len(manifest))}
				if hasDatasetGroup || hasChatGroup {
					// Descriptions include this caller's datasets and chats, so the result is not shareable.
					result.CacheScope = "private"
				}
				for i, entry := range manifest {
					copied := *entry.tool
					switch entry.group {
					case ToolGroupDataset:
						copied.Description += datasets
					case ToolGroupChat:
						copied.Description += chats
					}
					result.Tools[i] = &copied
				}
				return result, nil
			}
			if method == "tools/call" {
				call, ok := req.(*sdk.CallToolRequest)
				if !ok || call == nil || call.Params == nil || strings.TrimSpace(call.Params.Name) == "" {
					if cfg.strictProtocolToolErrs {
						return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "tool name is required"}
					}
					result := textResult("Tool not found: ")
					result.IsError = true
					return result, nil
				}
				if _, ok := allowed[call.Params.Name]; !ok {
					if cfg.strictProtocolToolErrs {
						return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("unknown tool: %s", call.Params.Name)}
					}
					result := textResult(fmt.Sprintf("Tool not found: %s", call.Params.Name))
					result.IsError = true
					return result, nil
				}
				if cfg.strictProtocolToolErrs {
					if err := validateCallToolArgumentsStructure(call.Params.Arguments); err != nil {
						return nil, err
					}
				}
			}
			return next(ctx, method, req)
		}
	})
	return server
}
