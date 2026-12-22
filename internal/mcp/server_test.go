package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// run sends lines to a server and returns one decoded response per line
// that got a reply.
func run(t *testing.T, s *Server, lines ...string) []map[string]any {
	t.Helper()
	var out strings.Builder
	if err := s.Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	var resps []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("server wrote a line that isn't JSON: %q", l)
		}
		resps = append(resps, m)
	}
	return resps
}

func testServer() *Server {
	s := &Server{Name: "test", Version: "0"}
	s.Add(Tool{Name: "echo", ReadOnly: true, Call: func(_ context.Context, a json.RawMessage) (any, error) {
		var args struct{ Say string }
		if err := Args(a, &args); err != nil {
			return nil, err
		}
		return map[string]string{"said": args.Say}, nil
	}})
	s.Add(Tool{Name: "fail", Call: func(context.Context, json.RawMessage) (any, error) {
		return nil, errors.New("endpoint is down")
	}})
	return s
}

func TestHandshakeListAndCall(t *testing.T) {
	r := run(t, testServer(),
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":"three","method":"tools/call","params":{"name":"echo","arguments":{"say":"hi"}}}`,
	)
	if len(r) != 3 {
		t.Fatalf("want 3 replies (the notification gets none), got %d: %v", len(r), r)
	}
	if v := r[0]["result"].(map[string]any)["protocolVersion"]; v != "2025-06-18" {
		t.Fatalf("server should accept the client's version, got %v", v)
	}
	tools := r[1]["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 2 || tools[0].(map[string]any)["name"] != "echo" {
		t.Fatalf("tools/list: %v", tools)
	}
	if r[2]["id"] != "three" {
		t.Fatalf("ids can be strings and must be echoed back: %v", r[2]["id"])
	}
	content := r[2]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)
	if !strings.Contains(content["text"].(string), `"said": "hi"`) {
		t.Fatalf("tool result: %v", content)
	}
}

func TestUnknownVersionGetsOurNewest(t *testing.T) {
	r := run(t, testServer(), `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}`)
	if v := r[0]["result"].(map[string]any)["protocolVersion"]; v != Versions[0] {
		t.Fatalf("got %v", v)
	}
}

func TestToolErrorsGoToTheModelProtocolErrorsDont(t *testing.T) {
	r := run(t, testServer(),
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fail"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"sya":"typo"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nope"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"resources/list"}`,
		`{not json`,
	)
	for i, isErr := range []bool{true, true} {
		res := r[i]["result"].(map[string]any)
		if res["isError"] != isErr {
			t.Fatalf("reply %d: a failing tool is a result with isError, got %v", i, r[i])
		}
	}
	for i, code := range map[int]float64{2: InvalidParams, 3: MethodNotFound, 4: ParseError} {
		e, ok := r[i]["error"].(map[string]any)
		if !ok || e["code"] != code {
			t.Fatalf("reply %d: want JSON-RPC error %v, got %v", i, code, r[i])
		}
	}
	if r[4]["id"] != nil {
		t.Fatalf("parse errors reply with id null: %v", r[4])
	}
}
