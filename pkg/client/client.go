package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sivakumar455/lightedm/internal/api"
	"github.com/sivakumar455/lightedm/internal/broker"
	"github.com/sivakumar455/lightedm/internal/store"
)

// TopicMode controls how events in a topic are retained and queried.
type TopicMode string

const (
	TopicModeLog     TopicMode = "log"
	TopicModeCompact TopicMode = "compact"
)

// Topic represents a named, partitioned event stream.
type Topic struct {
	Name       string    `json:"name"`
	Partitions int       `json:"partitions"`
	Mode       TopicMode `json:"mode"`
	MaxRetries int       `json:"max_retries"`
	CreatedAt  time.Time `json:"created_at"`
}

// CreateTopicRequest defines parameters for creating a new topic.
type CreateTopicRequest struct {
	Name       string    `json:"name"`
	Partitions int       `json:"partitions,omitempty"`
	Mode       TopicMode `json:"mode,omitempty"`
	MaxRetries int       `json:"max_retries,omitempty"`
}

// Event is an immutable record stored in a topic partition.
type Event struct {
	ID            string            `json:"id"`
	Topic         string            `json:"topic"`
	Partition     int               `json:"partition"`
	Offset        int64             `json:"offset"`
	Key           string            `json:"key,omitempty"`
	Type          string            `json:"type,omitempty"`
	AgentID       string            `json:"agent_id,omitempty"`
	SessionID     string            `json:"session_id,omitempty"`
	TraceID       string            `json:"trace_id,omitempty"`
	CorrelationID string            `json:"correlation_id,omitempty"`
	Attempt       int               `json:"attempt"`
	Headers       map[string]string `json:"headers,omitempty"`
	Payload       json.RawMessage   `json:"payload"`
	Timestamp     time.Time         `json:"timestamp"`
}

// ProduceEvent is the input payload for publishing an event.
type ProduceEvent struct {
	ID            string            `json:"id,omitempty"`
	Key           string            `json:"key,omitempty"`
	Type          string            `json:"type,omitempty"`
	AgentID       string            `json:"agent_id,omitempty"`
	SessionID     string            `json:"session_id,omitempty"`
	TraceID       string            `json:"trace_id,omitempty"`
	CorrelationID string            `json:"correlation_id,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
	Payload       json.RawMessage   `json:"payload"`
	Timestamp     *time.Time        `json:"timestamp,omitempty"`
}

// ProduceResult reports where a produced event was appended.
type ProduceResult struct {
	ID        string `json:"id"`
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

// GroupSubscription describes a consumer group's topic subscriptions.
type GroupSubscription struct {
	Group  string   `json:"group"`
	Topics []string `json:"topics"`
}

// GroupOffset tracks the next offset to read for a (group, topic, partition).
type GroupOffset struct {
	Group      string    `json:"group"`
	Topic      string    `json:"topic"`
	Partition  int       `json:"partition"`
	NextOffset int64     `json:"next_offset"`
	HighWater  int64     `json:"high_water"`
	Lag        int64     `json:"lag"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// AckItem identifies a single event offset to acknowledge for a consumer group.
type AckItem struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// NackItem reports a failed processing attempt for a single event.
type NackItem struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Error     string `json:"error,omitempty"`
	Delay     string `json:"delay,omitempty"`
}

// NackOutcome reports whether a nacked event was scheduled for retry or moved to the DLQ.
type NackOutcome struct {
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Attempt   int       `json:"attempt"`
	Status    string    `json:"status"`
	NextAt    time.Time `json:"next_at,omitempty"`
}

// DLQEntry represents an event that exhausted its retries for a consumer group.
type DLQEntry struct {
	Group     string    `json:"group"`
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Attempts  int       `json:"attempts"`
	LastError string    `json:"last_error,omitempty"`
	Event     Event     `json:"event"`
	FailedAt  time.Time `json:"failed_at"`
}

// DLQReplayRequest selects dead-letter entries to re-enqueue onto their topic.
type DLQReplayRequest struct {
	Group   string    `json:"group,omitempty"`
	Offsets []AckItem `json:"offsets,omitempty"`
}

// ResetOffsetRequest resets a consumer group's read cursor for a topic.
type ResetOffsetRequest struct {
	Topic     string `json:"topic"`
	Partition *int   `json:"partition,omitempty"`
	Position  string `json:"position,omitempty"`
	Offset    *int64 `json:"offset,omitempty"`
}

// EventQuery filters historical events by topic, trace_id, and/or session_id.
type EventQuery struct {
	Topic     string
	TraceID   string
	SessionID string
	Limit     int
}

// PollOptions configures consumer polling behavior.
type PollOptions struct {
	Limit      int
	Wait       time.Duration
	Visibility time.Duration
}

// StreamOptions configures SSE streaming behavior.
type StreamOptions struct {
	Limit      int
	Visibility time.Duration
}

// APIError is returned when the broker responds with a non-2xx status code.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("lightedm http %d: %s", e.StatusCode, e.Message)
}

// Option customizes a Client.
type Option func(*Client)

// WithHTTPClient overrides the underlying *http.Client used by Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.http = hc
		}
	}
}

// Client wraps the lightedm Admin, Producer, and Consumer HTTP/SSE APIs.
type Client struct {
	baseURL string
	http    *http.Client
	closer  func() error
}

// New constructs a Client targeting a running lightedm HTTP server.
func New(baseURL string, opts ...Option) *Client {
	c := &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// NewEmbedded opens a local SQLite WAL store and returns a Client that talks
// to the broker in-process with no TCP port required. Call Close when done.
func NewEmbedded(dbPath string) (*Client, error) {
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		return nil, err
	}
	brk := broker.New(st)
	srv := api.NewServer(brk)
	hc := &http.Client{Transport: handlerRoundTripper{handler: srv}}
	return &Client{
		baseURL: "http://lightedm.embedded",
		http:    hc,
		closer:  brk.Close,
	}, nil
}

// Close releases resources for embedded clients. It is a no-op for remote clients.
func (c *Client) Close() error {
	if c.closer != nil {
		return c.closer()
	}
	return nil
}

// --- Admin API ---

func (c *Client) Health(ctx context.Context) error {
	var resp struct {
		Status string `json:"status"`
	}
	return c.doJSON(ctx, http.MethodGet, "/healthz", nil, &resp)
}

func (c *Client) CreateTopic(ctx context.Context, req CreateTopicRequest) (Topic, error) {
	var out Topic
	err := c.doJSON(ctx, http.MethodPost, "/v1/topics", req, &out)
	return out, err
}

func (c *Client) GetTopic(ctx context.Context, name string) (Topic, error) {
	var out Topic
	err := c.doJSON(ctx, http.MethodGet, "/v1/topics/"+url.PathEscape(name), nil, &out)
	return out, err
}

func (c *Client) ListTopics(ctx context.Context) ([]Topic, error) {
	var resp struct {
		Topics []Topic `json:"topics"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/v1/topics", nil, &resp)
	return resp.Topics, err
}

func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/topics/"+url.PathEscape(name), nil, nil)
}

func (c *Client) ListGroups(ctx context.Context) ([]string, error) {
	var resp struct {
		Groups []string `json:"groups"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/v1/groups", nil, &resp)
	return resp.Groups, err
}

func (c *Client) GetGroupLag(ctx context.Context, group string) ([]GroupOffset, error) {
	var resp struct {
		Offsets []GroupOffset `json:"offsets"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/v1/groups/"+url.PathEscape(group)+"/lag", nil, &resp)
	return resp.Offsets, err
}

func (c *Client) ResetGroupOffset(ctx context.Context, group string, req ResetOffsetRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/groups/"+url.PathEscape(group)+"/reset", req, nil)
}

func (c *Client) ListDLQ(ctx context.Context, topic, group string, limit int) ([]DLQEntry, error) {
	q := url.Values{}
	if group != "" {
		q.Set("group", group)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/v1/topics/" + url.PathEscape(topic) + "/dlq"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Entries []DLQEntry `json:"entries"`
	}
	err := c.doJSON(ctx, http.MethodGet, path, nil, &resp)
	return resp.Entries, err
}

func (c *Client) ReplayDLQ(ctx context.Context, topic string, req DLQReplayRequest) ([]ProduceResult, error) {
	var resp struct {
		Results []ProduceResult `json:"results"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(topic)+"/dlq/replay", req, &resp)
	return resp.Results, err
}

// --- Producer API ---

func (c *Client) Produce(ctx context.Context, topic string, ev ProduceEvent) (ProduceResult, error) {
	var out ProduceResult
	err := c.doJSON(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(topic)+"/events", ev, &out)
	return out, err
}

func (c *Client) ProduceBatch(ctx context.Context, topic string, events []ProduceEvent) ([]ProduceResult, error) {
	var resp struct {
		Results []ProduceResult `json:"results"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/v1/topics/"+url.PathEscape(topic)+"/events", map[string]any{
		"events": events,
	}, &resp)
	return resp.Results, err
}

// --- Consumer API ---

func (c *Client) Subscribe(ctx context.Context, group string, topics []string) (GroupSubscription, error) {
	var out GroupSubscription
	err := c.doJSON(ctx, http.MethodPost, "/v1/groups/"+url.PathEscape(group)+"/subscribe", map[string]any{
		"topics": topics,
	}, &out)
	return out, err
}

func (c *Client) Poll(ctx context.Context, group string, opts PollOptions) ([]Event, error) {
	q := url.Values{}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Wait > 0 {
		q.Set("wait", opts.Wait.String())
	}
	if opts.Visibility > 0 {
		q.Set("visibility", opts.Visibility.String())
	}
	path := "/v1/groups/" + url.PathEscape(group) + "/poll"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Events []Event `json:"events"`
	}
	err := c.doJSON(ctx, http.MethodGet, path, nil, &resp)
	return resp.Events, err
}

// Stream opens an SSE stream for group and invokes fn for each received event
// until ctx is canceled, fn returns an error, or the server closes the stream.
func (c *Client) Stream(ctx context.Context, group string, opts StreamOptions, fn func(Event) error) error {
	q := url.Values{}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Visibility > 0 {
		q.Set("visibility", opts.Visibility.String())
	}
	path := "/v1/groups/" + url.PathEscape(group) + "/stream"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return readAPIError(resp)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		raw := strings.TrimPrefix(line, "data: ")
		var ev Event
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return fmt.Errorf("decode sse event: %w", err)
		}
		if err := fn(ev); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func (c *Client) Ack(ctx context.Context, group string, acks []AckItem) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/groups/"+url.PathEscape(group)+"/ack", map[string]any{
		"acks": acks,
	}, nil)
}

func (c *Client) Nack(ctx context.Context, group string, nacks []NackItem) ([]NackOutcome, error) {
	var resp struct {
		Outcomes []NackOutcome `json:"outcomes"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/v1/groups/"+url.PathEscape(group)+"/nack", map[string]any{
		"nacks": nacks,
	}, &resp)
	return resp.Outcomes, err
}

func (c *Client) GetCompact(ctx context.Context, topic, key string) (Event, error) {
	var out Event
	path := "/v1/topics/" + url.PathEscape(topic) + "/compact/" + url.PathEscape(key)
	err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func (c *Client) QueryEvents(ctx context.Context, q EventQuery) ([]Event, error) {
	params := url.Values{}
	if q.Topic != "" {
		params.Set("topic", q.Topic)
	}
	if q.TraceID != "" {
		params.Set("trace_id", q.TraceID)
	}
	if q.SessionID != "" {
		params.Set("session_id", q.SessionID)
	}
	if q.Limit > 0 {
		params.Set("limit", strconv.Itoa(q.Limit))
	}
	path := "/v1/events"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Events []Event `json:"events"`
	}
	err := c.doJSON(ctx, http.MethodGet, path, nil, &resp)
	return resp.Events, err
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return readAPIError(resp)
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func readAPIError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(raw, &payload); err == nil && payload.Error != "" {
		return &APIError{StatusCode: resp.StatusCode, Message: payload.Error}
	}
	msg := strings.TrimSpace(string(raw))
	if msg == "" {
		msg = resp.Status
	}
	return &APIError{StatusCode: resp.StatusCode, Message: msg}
}

// handlerRoundTripper dispatches HTTP requests directly to an http.Handler
// using io.Pipe so both JSON and streaming SSE responses work without a TCP port.
type handlerRoundTripper struct {
	handler http.Handler
}

func (rt handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	pr, pw := io.Pipe()
	rw := &pipeResponseWriter{
		header:      make(http.Header),
		pw:          pw,
		headerReady: make(chan struct{}),
	}

	go func() {
		defer func() { _ = pw.Close() }()
		rt.handler.ServeHTTP(rw, req)
		rw.ensureHeader()
	}()

	select {
	case <-rw.headerReady:
	case <-req.Context().Done():
		_ = pr.CloseWithError(req.Context().Err())
		return nil, req.Context().Err()
	}

	code := rw.statusCode
	if code == 0 {
		code = http.StatusOK
	}
	return &http.Response{
		StatusCode: code,
		Status:     fmt.Sprintf("%d %s", code, http.StatusText(code)),
		Header:     rw.header.Clone(),
		Body:       pr,
		Request:    req,
	}, nil
}

type pipeResponseWriter struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCode  int
	headerSent  bool
	headerReady chan struct{}
}

func (w *pipeResponseWriter) Header() http.Header { return w.header }

func (w *pipeResponseWriter) WriteHeader(code int) {
	if !w.headerSent {
		w.statusCode = code
		w.headerSent = true
		close(w.headerReady)
	}
}

func (w *pipeResponseWriter) ensureHeader() {
	if !w.headerSent {
		w.WriteHeader(http.StatusOK)
	}
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.ensureHeader()
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {}
