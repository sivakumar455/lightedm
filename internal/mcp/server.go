package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/sivakumar455/lightedm/pkg/client"
)

const protocolVersion = "2024-11-05"

// Server exposes lightedm operations as Model Context Protocol (MCP) tools
// over newline-delimited JSON-RPC 2.0 stdio transport.
type Server struct {
	client *client.Client
}

// NewServer creates an MCP server backed by c (remote or embedded).
func NewServer(c *client.Client) *Server {
	return &Server{client: c}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// Serve runs the JSON-RPC loop reading requests from r and writing responses to w.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
	enc := json.NewEncoder(w)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			if writeErr := enc.Encode(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			}); writeErr != nil {
				return writeErr
			}
			continue
		}

		resp := s.handle(ctx, req)
		if resp == nil {
			continue
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (s *Server) handle(ctx context.Context, req rpcRequest) *rpcResponse {
	// Notifications have no id and expect no response.
	if len(req.ID) == 0 || string(req.ID) == "null" {
		return nil
	}

	switch req.Method {
	case "initialize":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": protocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo": map[string]any{
					"name":    "lightedm",
					"version": "0.4.0",
				},
			},
		}
	case "ping":
		return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": toolCatalog()},
		}
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid params: " + err.Error()},
			}
		}
		out, err := s.callTool(ctx, params.Name, params.Arguments)
		if err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"content": []map[string]any{{"type": "text", "text": err.Error()}},
					"isError": true,
				},
			}
		}
		b, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"content": []map[string]any{{"type": "text", "text": err.Error()}},
					"isError": true,
				},
			}
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]any{{"type": "text", "text": string(b)}},
			},
		}
	default:
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		}
	}
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}

	switch name {
	case "lightedm_create_topic":
		var req client.CreateTopicRequest
		if err := json.Unmarshal(rawArgs, &req); err != nil {
			return nil, err
		}
		return s.client.CreateTopic(ctx, req)

	case "lightedm_list_topics":
		return s.client.ListTopics(ctx)

	case "lightedm_publish":
		var args struct {
			Topic         string            `json:"topic"`
			ID            string            `json:"id,omitempty"`
			Key           string            `json:"key,omitempty"`
			Type          string            `json:"type,omitempty"`
			AgentID       string            `json:"agent_id,omitempty"`
			SessionID     string            `json:"session_id,omitempty"`
			TraceID       string            `json:"trace_id,omitempty"`
			CorrelationID string            `json:"correlation_id,omitempty"`
			Headers       map[string]string `json:"headers,omitempty"`
			Payload       json.RawMessage   `json:"payload"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		if args.Topic == "" {
			return nil, errors.New("topic is required")
		}
		return s.client.Produce(ctx, args.Topic, client.ProduceEvent{
			ID:            args.ID,
			Key:           args.Key,
			Type:          args.Type,
			AgentID:       args.AgentID,
			SessionID:     args.SessionID,
			TraceID:       args.TraceID,
			CorrelationID: args.CorrelationID,
			Headers:       args.Headers,
			Payload:       args.Payload,
		})

	case "lightedm_subscribe":
		var args struct {
			Group  string   `json:"group"`
			Topics []string `json:"topics"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.Subscribe(ctx, args.Group, args.Topics)

	case "lightedm_poll":
		var args struct {
			Group      string `json:"group"`
			Limit      int    `json:"limit,omitempty"`
			Wait       string `json:"wait,omitempty"`
			Visibility string `json:"visibility,omitempty"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		var opts client.PollOptions
		opts.Limit = args.Limit
		if args.Wait != "" {
			d, err := time.ParseDuration(args.Wait)
			if err != nil {
				return nil, fmt.Errorf("invalid wait duration: %w", err)
			}
			opts.Wait = d
		}
		if args.Visibility != "" {
			d, err := time.ParseDuration(args.Visibility)
			if err != nil {
				return nil, fmt.Errorf("invalid visibility duration: %w", err)
			}
			opts.Visibility = d
		}
		return s.client.Poll(ctx, args.Group, opts)

	case "lightedm_ack":
		var args struct {
			Group string           `json:"group"`
			Acks  []client.AckItem `json:"acks"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		if err := s.client.Ack(ctx, args.Group, args.Acks); err != nil {
			return nil, err
		}
		return map[string]string{"status": "acked"}, nil

	case "lightedm_nack":
		var args struct {
			Group string            `json:"group"`
			Nacks []client.NackItem `json:"nacks"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.Nack(ctx, args.Group, args.Nacks)

	case "lightedm_blackboard_get":
		var args struct {
			Topic string `json:"topic"`
			Key   string `json:"key"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.GetCompact(ctx, args.Topic, args.Key)

	case "lightedm_blackboard_set":
		var args struct {
			Topic     string          `json:"topic"`
			Key       string          `json:"key"`
			AgentID   string          `json:"agent_id,omitempty"`
			SessionID string          `json:"session_id,omitempty"`
			TraceID   string          `json:"trace_id,omitempty"`
			Payload   json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		if args.Topic == "" || args.Key == "" {
			return nil, errors.New("topic and key are required")
		}
		// Auto-create compact topic if it doesn't exist yet.
		if _, err := s.client.GetTopic(ctx, args.Topic); err != nil {
			var apiErr *client.APIError
			if errors.As(err, &apiErr) && apiErr.StatusCode == 404 {
				if _, err := s.client.CreateTopic(ctx, client.CreateTopicRequest{
					Name: args.Topic,
					Mode: client.TopicModeCompact,
				}); err != nil {
					return nil, err
				}
			} else {
				return nil, err
			}
		}
		return s.client.Produce(ctx, args.Topic, client.ProduceEvent{
			Key:       args.Key,
			Type:      "blackboard.set",
			AgentID:   args.AgentID,
			SessionID: args.SessionID,
			TraceID:   args.TraceID,
			Payload:   args.Payload,
		})

	case "lightedm_group_lag":
		var args struct {
			Group string `json:"group"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.GetGroupLag(ctx, args.Group)

	case "lightedm_query_events":
		var args struct {
			Topic     string `json:"topic,omitempty"`
			TraceID   string `json:"trace_id,omitempty"`
			SessionID string `json:"session_id,omitempty"`
			Limit     int    `json:"limit,omitempty"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.QueryEvents(ctx, client.EventQuery{
			Topic:     args.Topic,
			TraceID:   args.TraceID,
			SessionID: args.SessionID,
			Limit:     args.Limit,
		})

	case "lightedm_dlq_list":
		var args struct {
			Topic string `json:"topic"`
			Group string `json:"group,omitempty"`
			Limit int    `json:"limit,omitempty"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.ListDLQ(ctx, args.Topic, args.Group, args.Limit)

	case "lightedm_dlq_replay":
		var args struct {
			Topic   string           `json:"topic"`
			Group   string           `json:"group,omitempty"`
			Offsets []client.AckItem `json:"offsets,omitempty"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return s.client.ReplayDLQ(ctx, args.Topic, client.DLQReplayRequest{
			Group:   args.Group,
			Offsets: args.Offsets,
		})

	default:
		return nil, fmt.Errorf("unknown tool: %s", name)
	}
}

func toolCatalog() []toolDef {
	return []toolDef{
		{
			Name:        "lightedm_create_topic",
			Description: "Create a new log or compact (blackboard) topic.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"name"},
				"properties": map[string]any{
					"name":        map[string]any{"type": "string"},
					"partitions":  map[string]any{"type": "integer"},
					"mode":        map[string]any{"type": "string", "enum": []string{"log", "compact"}},
					"max_retries": map[string]any{"type": "integer"},
				},
			},
		},
		{
			Name:        "lightedm_list_topics",
			Description: "List all topics on the broker.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		},
		{
			Name:        "lightedm_publish",
			Description: "Publish an event to a topic (idempotent on id).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic", "payload"},
				"properties": map[string]any{
					"topic":          map[string]any{"type": "string"},
					"id":             map[string]any{"type": "string"},
					"key":            map[string]any{"type": "string"},
					"type":           map[string]any{"type": "string"},
					"agent_id":       map[string]any{"type": "string"},
					"session_id":     map[string]any{"type": "string"},
					"trace_id":       map[string]any{"type": "string"},
					"correlation_id": map[string]any{"type": "string"},
					"headers":        map[string]any{"type": "object"},
					"payload":        map[string]any{"type": "object"},
				},
			},
		},
		{
			Name:        "lightedm_subscribe",
			Description: "Subscribe a consumer group to one or more topics.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"group", "topics"},
				"properties": map[string]any{
					"group":  map[string]any{"type": "string"},
					"topics": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				},
			},
		},
		{
			Name:        "lightedm_poll",
			Description: "Poll leased events for a consumer group.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"group"},
				"properties": map[string]any{
					"group":      map[string]any{"type": "string"},
					"limit":      map[string]any{"type": "integer"},
					"wait":       map[string]any{"type": "string"},
					"visibility": map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "lightedm_ack",
			Description: "Acknowledge processed event offsets for a consumer group.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"group", "acks"},
				"properties": map[string]any{
					"group": map[string]any{"type": "string"},
					"acks": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type":     "object",
							"required": []string{"topic", "partition", "offset"},
							"properties": map[string]any{
								"topic":     map[string]any{"type": "string"},
								"partition": map[string]any{"type": "integer"},
								"offset":    map[string]any{"type": "integer"},
							},
						},
					},
				},
			},
		},
		{
			Name:        "lightedm_nack",
			Description: "Report failed processing attempts (schedules retry or moves to DLQ).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"group", "nacks"},
				"properties": map[string]any{
					"group": map[string]any{"type": "string"},
					"nacks": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type":     "object",
							"required": []string{"topic", "partition", "offset"},
							"properties": map[string]any{
								"topic":     map[string]any{"type": "string"},
								"partition": map[string]any{"type": "integer"},
								"offset":    map[string]any{"type": "integer"},
								"error":     map[string]any{"type": "string"},
								"delay":     map[string]any{"type": "string"},
							},
						},
					},
				},
			},
		},
		{
			Name:        "lightedm_blackboard_get",
			Description: "Read the latest value for a key from a compact (blackboard) topic.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic", "key"},
				"properties": map[string]any{
					"topic": map[string]any{"type": "string"},
					"key":   map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "lightedm_blackboard_set",
			Description: "Write a key/value entry to a compact (blackboard) topic (auto-creates topic if missing).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic", "key", "payload"},
				"properties": map[string]any{
					"topic":      map[string]any{"type": "string"},
					"key":        map[string]any{"type": "string"},
					"agent_id":   map[string]any{"type": "string"},
					"session_id": map[string]any{"type": "string"},
					"trace_id":   map[string]any{"type": "string"},
					"payload":    map[string]any{"type": "object"},
				},
			},
		},
		{
			Name:        "lightedm_group_lag",
			Description: "Get per-partition offset, high water mark, and lag for a consumer group.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"group"},
				"properties": map[string]any{
					"group": map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "lightedm_query_events",
			Description: "Query historical events filtered by topic, trace_id, and/or session_id.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"topic":      map[string]any{"type": "string"},
					"trace_id":   map[string]any{"type": "string"},
					"session_id": map[string]any{"type": "string"},
					"limit":      map[string]any{"type": "integer"},
				},
			},
		},
		{
			Name:        "lightedm_dlq_list",
			Description: "List dead-letter queue entries for a topic.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic"},
				"properties": map[string]any{
					"topic": map[string]any{"type": "string"},
					"group": map[string]any{"type": "string"},
					"limit": map[string]any{"type": "integer"},
				},
			},
		},
		{
			Name:        "lightedm_dlq_replay",
			Description: "Replay dead-letter queue entries back onto their topic.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic"},
				"properties": map[string]any{
					"topic":   map[string]any{"type": "string"},
					"group":   map[string]any{"type": "string"},
					"offsets": map[string]any{"type": "array"},
				},
			},
		},
	}
}
