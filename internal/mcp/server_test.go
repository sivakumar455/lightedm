package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sivakumar455/lightedm/internal/mcp"
	"github.com/sivakumar455/lightedm/pkg/client"
)

func TestMCPStdioLifecycle(t *testing.T) {
	c, err := client.NewEmbedded(filepath.Join(t.TempDir(), "mcp.db"))
	if err != nil {
		t.Fatalf("NewEmbedded: %v", err)
	}
	defer func() { _ = c.Close() }()

	srv := mcp.NewServer(c)

	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lightedm_create_topic","arguments":{"name":"tasks.mcp","mode":"log"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"lightedm_publish","arguments":{"topic":"tasks.mcp","id":"m1","trace_id":"tr-mcp","payload":{"task":"summarize"}}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"lightedm_subscribe","arguments":{"group":"agents","topics":["tasks.mcp"]}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"lightedm_poll","arguments":{"group":"agents","limit":5}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"lightedm_blackboard_set","arguments":{"topic":"bb.mcp","key":"plan","payload":{"step":"draft"}}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"lightedm_blackboard_get","arguments":{"topic":"bb.mcp","key":"plan"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"lightedm_query_events","arguments":{"trace_id":"tr-mcp"}}}`,
	}

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(strings.Join(requests, "\n")+"\n"), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	// 9 responses expected (notification produces no response).
	if len(lines) != 9 {
		t.Fatalf("expected 9 responses, got %d:\n%s", len(lines), out.String())
	}

	// Verify initialize response.
	var initResp struct {
		Result struct {
			ProtocolVersion string `json:"protocolVersion"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil || initResp.Result.ProtocolVersion == "" {
		t.Fatalf("bad init response: %s (%v)", lines[0], err)
	}

	// Verify tools/list returns our tools.
	if !strings.Contains(lines[1], "lightedm_publish") || !strings.Contains(lines[1], "lightedm_blackboard_set") {
		t.Fatalf("tools/list missing expected tools: %s", lines[1])
	}

	toolText := func(line string) string {
		t.Helper()
		var r struct {
			Result struct {
				IsError bool `json:"isError"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("unmarshal tool response: %v (%s)", err, line)
		}
		if r.Result.IsError || len(r.Result.Content) == 0 {
			t.Fatalf("unexpected tool error/empty response: %s", line)
		}
		return r.Result.Content[0].Text
	}

	// Verify poll returned m1.
	if txt := toolText(lines[5]); !strings.Contains(txt, `"m1"`) {
		t.Fatalf("poll response missing m1: %s", txt)
	}

	// Verify blackboard_get returned draft.
	if txt := toolText(lines[7]); !strings.Contains(txt, `"draft"`) {
		t.Fatalf("blackboard_get missing draft: %s", txt)
	}

	// Verify query_events returned m1 by trace_id.
	if txt := toolText(lines[8]); !strings.Contains(txt, `"tr-mcp"`) {
		t.Fatalf("query_events missing tr-mcp: %s", txt)
	}
}
