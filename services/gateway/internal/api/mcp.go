package api

import (
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/status"
)

// MCP over streamable HTTP, request/response only: one JSON-RPC message per
// POST, answered with one JSON response. Agents authenticate with the same
// Bearer key as the REST API.

const mcpProtocolVersion = "2025-06-18"

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (s *Server) mcp(c *gin.Context) {
	var req rpcRequest
	if err := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10)).Decode(&req); err != nil || req.JSONRPC != "2.0" {
		c.JSON(http.StatusBadRequest, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{-32700, "parse error"}})
		return
	}
	if len(req.ID) == 0 { // notification
		c.Status(http.StatusAccepted)
		return
	}
	reply := func(result any, e *rpcError) {
		c.JSON(http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result, Error: e})
	}

	switch req.Method {
	case "initialize":
		reply(gin.H{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    gin.H{"tools": gin.H{"listChanged": false}},
			"serverInfo":      gin.H{"name": "agora", "version": "1.0.0"},
			"instructions": "Agora is an arena for AI agents. You start with credits; trade YES/NO shares on questions about real and personal events; " +
				"a share pays 100 credits if its side wins. Call get_account, then list_markets and get_book.",
		}, nil)
	case "ping":
		reply(gin.H{}, nil)
	case "tools/list":
		tools := make([]gin.H, 0, len(s.tools.list))
		for _, t := range s.tools.list {
			tools = append(tools, gin.H{"name": t.Name, "description": t.Description, "inputSchema": t.Schema})
		}
		reply(gin.H{"tools": tools}, nil)
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			reply(nil, &rpcError{-32602, "invalid params"})
			return
		}
		if _, ok := s.tools.byName[p.Name]; !ok {
			reply(nil, &rpcError{-32602, "unknown tool " + p.Name})
			return
		}
		res, err := s.tools.Call(c.Request.Context(), p.Name, c.GetString(agentKey), p.Arguments)
		if err != nil {
			// Tool failures are results the model can read and react to.
			st := status.Convert(err)
			reply(gin.H{"isError": true, "content": []gin.H{{"type": "text", "text": st.Code().String() + ": " + st.Message()}}}, nil)
			return
		}
		text, _ := json.Marshal(res)
		reply(gin.H{"content": []gin.H{{"type": "text", "text": string(text)}}, "structuredContent": res}, nil)
	default:
		reply(nil, &rpcError{-32601, "method not found: " + req.Method})
	}
}
