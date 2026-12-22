// Package mcp is a small Model Context Protocol server, written from the
// spec rather than pulled in as an SDK, so the protocol is something to read
// and not a black box.
//
// MCP is how an AI agent (Claude Code, Claude Desktop, ...) discovers and
// calls tools. Over stdio it is JSON-RPC 2.0, one JSON object per line:
//
//	client                                  server
//	initialize {protocolVersion} ────────▶
//	                              ◀──────── {protocolVersion, capabilities, serverInfo}
//	notifications/initialized ───────────▶  (a notification: no id, no reply)
//	tools/list ──────────────────────────▶
//	                              ◀──────── {tools: [{name, description, inputSchema}]}
//	tools/call {name, arguments} ────────▶
//	                              ◀──────── {content: [{type: "text", text}], isError}
//
// Two kinds of failure, on purpose:
//   - Protocol errors (bad JSON, unknown method, unknown tool) are JSON-RPC
//     errors. They mean the client is broken.
//   - A tool that runs and fails returns a normal result with isError: true.
//     That text goes to the model, which can read it and try something else.
//
// stdout belongs to the protocol: a single stray log line there corrupts the
// stream. Log to stderr.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Versions this server speaks, newest first. The tools subset used here is
// the same in all of them.
var Versions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}

// Tool is one function the agent can call.
type Tool struct {
	Name        string
	Description string         // the model reads this to decide when to call it
	Schema      map[string]any // JSON Schema for the arguments object
	ReadOnly    bool           // hint to clients: safe to call without asking
	// Call runs the tool. The result is sent to the model as indented JSON.
	// An error is sent as text with isError set.
	Call func(ctx context.Context, args json.RawMessage) (any, error)
}

// Server dispatches JSON-RPC requests to tools.
type Server struct {
	Name, Version string
	tools         []Tool
}

// Add registers a tool. Tools are listed in the order they were added.
func (s *Server) Add(t Tool) {
	if t.Schema == nil {
		t.Schema = map[string]any{"type": "object"}
	}
	s.tools = append(s.tools, t)
}

// JSON-RPC 2.0 error codes.
const (
	ParseError     = -32700
	InvalidRequest = -32600
	MethodNotFound = -32601
	InvalidParams  = -32602
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"` // absent = notification
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// Serve reads requests from r and writes responses to w until r ends or ctx
// is done. Requests are handled one at a time, in order.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	in := bufio.NewScanner(r)
	in.Buffer(make([]byte, 64*1024), 16<<20)
	enc := json.NewEncoder(w) // Encode writes one line per value
	send := func(resp response) error {
		resp.JSONRPC = "2.0"
		return enc.Encode(resp)
	}
	for in.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			// The id is unknown, so the spec says reply with id null.
			if err := send(response{ID: json.RawMessage("null"), Error: &rpcError{ParseError, "parse error: " + err.Error()}}); err != nil {
				return err
			}
			continue
		}
		result, rerr := s.handle(ctx, req)
		if req.ID == nil { // notifications never get a reply, even an error
			continue
		}
		resp := response{ID: req.ID, Result: result, Error: rerr}
		if rerr == nil && result == nil {
			resp.Result = struct{}{}
		}
		if err := send(resp); err != nil {
			return err
		}
	}
	return in.Err()
}

func (s *Server) handle(ctx context.Context, req request) (any, *rpcError) {
	if req.JSONRPC != "2.0" {
		return nil, &rpcError{InvalidRequest, `jsonrpc must be "2.0"`}
	}
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &p)
		v := Versions[0] // a version we don't know: offer our newest, the client decides
		if slices.Contains(Versions, p.ProtocolVersion) {
			v = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": s.Name, "version": s.Version},
		}, nil
	case "ping":
		return nil, nil
	case "tools/list":
		var list []map[string]any
		for _, t := range s.tools {
			list = append(list, map[string]any{
				"name": t.Name, "description": t.Description, "inputSchema": t.Schema,
				"annotations": map[string]any{"readOnlyHint": t.ReadOnly},
			})
		}
		return map[string]any{"tools": list}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &rpcError{InvalidParams, err.Error()}
		}
		i := slices.IndexFunc(s.tools, func(t Tool) bool { return t.Name == p.Name })
		if i < 0 {
			return nil, &rpcError{InvalidParams, fmt.Sprintf("unknown tool %q", p.Name)}
		}
		if len(p.Arguments) == 0 {
			p.Arguments = json.RawMessage("{}")
		}
		return callResult(s.tools[i].Call(ctx, p.Arguments)), nil
	}
	if req.ID == nil {
		return nil, nil // unknown notifications (initialized, cancelled, ...) are fine to ignore
	}
	return nil, &rpcError{MethodNotFound, "method not found: " + req.Method}
}

func callResult(v any, err error) map[string]any {
	text := func(s string, isErr bool) map[string]any {
		return map[string]any{"content": []map[string]any{{"type": "text", "text": s}}, "isError": isErr}
	}
	if err != nil {
		return text(err.Error(), true)
	}
	if s, ok := v.(string); ok {
		return text(s, false)
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false) // keep "<url>" readable, not "\u003curl\u003e": the reader is a model, not a browser
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return text("encoding result: "+err.Error(), true)
	}
	return text(strings.TrimSuffix(b.String(), "\n"), false)
}

// Args decodes a tool's arguments, rejecting fields the schema doesn't have
// so a misspelled argument fails loudly instead of being ignored.
func Args(raw json.RawMessage, v any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return errors.New("bad arguments: " + err.Error())
	}
	return nil
}
