package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sivakumar455/lightedm/internal/api"
	"github.com/sivakumar455/lightedm/internal/broker"
	"github.com/sivakumar455/lightedm/internal/model"
	"github.com/sivakumar455/lightedm/internal/store"
)

func newTestHandler(t *testing.T) http.Handler {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	brk := broker.New(st)
	t.Cleanup(func() { _ = brk.Close() })
	return api.NewServer(brk)
}

func doJSON(t *testing.T, h http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, target, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeJSON[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v (body=%q)", err, rec.Body.String())
	}
	return out
}

type sseResponseWriter struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCode  int
	headerReady chan struct{}
}

func newSSEResponseWriter() (*sseResponseWriter, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &sseResponseWriter{
		header:      make(http.Header),
		pw:          pw,
		headerReady: make(chan struct{}),
	}, pr
}

func (w *sseResponseWriter) Header() http.Header { return w.header }

func (w *sseResponseWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
		close(w.headerReady)
	}
}

func (w *sseResponseWriter) Write(p []byte) (int, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.pw.Write(p)
}

func (w *sseResponseWriter) Flush() {}

func TestAdminProduceConsumeAckReplay(t *testing.T) {
	h := newTestHandler(t)

	// Create topic
	resp := doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{
		Name:       "tasks.research",
		Partitions: 2,
		Mode:       model.TopicModeLog,
	})
	if resp.Code != http.StatusCreated {
		t.Fatalf("create topic status = %d, want 201 (%s)", resp.Code, resp.Body.String())
	}
	topic := decodeJSON[model.Topic](t, resp)
	if topic.Partitions != 2 || topic.Mode != model.TopicModeLog {
		t.Fatalf("unexpected topic: %+v", topic)
	}

	// Duplicate topic should return 409 Conflict
	dupTopic := doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{Name: "tasks.research"})
	if dupTopic.Code != http.StatusConflict {
		t.Fatalf("duplicate topic status = %d, want 409", dupTopic.Code)
	}

	// Produce event with explicit id (idempotency check)
	ev := model.ProduceEvent{
		ID:        "evt-fixed-1",
		Key:       "session-42",
		Type:      "task.requested",
		AgentID:   "orchestrator",
		SessionID: "session-42",
		TraceID:   "tr-1",
		Payload:   json.RawMessage(`{"query":"lightweight kafka for agents"}`),
	}
	p1 := decodeJSON[model.ProduceResult](t, doJSON(t, h, http.MethodPost, "/v1/topics/tasks.research/events", ev))
	p2 := decodeJSON[model.ProduceResult](t, doJSON(t, h, http.MethodPost, "/v1/topics/tasks.research/events", ev))
	if p1.Offset != p2.Offset || p1.Partition != p2.Partition || !p2.Duplicate {
		t.Fatalf("idempotency failed: p1=%+v p2=%+v", p1, p2)
	}

	// Subscribe consumer group
	subResp := doJSON(t, h, http.MethodPost, "/v1/groups/workers/subscribe", map[string]any{
		"topics": []string{"tasks.research"},
	})
	if subResp.Code != http.StatusOK {
		t.Fatalf("subscribe status = %d, want 200", subResp.Code)
	}

	// Poll returns the event
	poll := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10", nil))
	if len(poll.Events) != 1 || poll.Events[0].ID != "evt-fixed-1" {
		t.Fatalf("unexpected poll events: %+v", poll.Events)
	}

	// Ack advances offset and brings lag to 0
	ackResp := doJSON(t, h, http.MethodPost, "/v1/groups/workers/ack", map[string]any{
		"acks": []model.AckItem{{
			Topic:     poll.Events[0].Topic,
			Partition: poll.Events[0].Partition,
			Offset:    poll.Events[0].Offset,
		}},
	})
	if ackResp.Code != http.StatusOK {
		t.Fatalf("ack status = %d, want 200", ackResp.Code)
	}

	lag := decodeJSON[struct {
		Offsets []model.GroupOffset `json:"offsets"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/lag", nil))
	var totalLag int64
	for _, o := range lag.Offsets {
		totalLag += o.Lag
	}
	if totalLag != 0 {
		t.Fatalf("expected lag 0 after ack, got %d (%+v)", totalLag, lag.Offsets)
	}

	// Replay from earliest re-delivers the event
	resetResp := doJSON(t, h, http.MethodPost, "/v1/groups/workers/reset", model.ResetOffsetRequest{
		Topic:    "tasks.research",
		Position: "earliest",
	})
	if resetResp.Code != http.StatusOK {
		t.Fatalf("reset status = %d, want 200", resetResp.Code)
	}

	replayed := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10", nil))
	if len(replayed.Events) != 1 || replayed.Events[0].ID != "evt-fixed-1" {
		t.Fatalf("expected replayed event, got %+v", replayed.Events)
	}
}

func TestCompactBlackboardTopic(t *testing.T) {
	h := newTestHandler(t)

	resp := doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{
		Name: "blackboard.session",
		Mode: model.TopicModeCompact,
	})
	if resp.Code != http.StatusCreated {
		t.Fatalf("create compact topic status = %d", resp.Code)
	}

	// Write v1 and v2 for the same key
	doJSON(t, h, http.MethodPost, "/v1/topics/blackboard.session/events", model.ProduceEvent{
		Key:     "sess-1",
		Payload: json.RawMessage(`{"step":1,"note":"initial"}`),
	})
	doJSON(t, h, http.MethodPost, "/v1/topics/blackboard.session/events", model.ProduceEvent{
		Key:     "sess-1",
		Payload: json.RawMessage(`{"step":2,"note":"refined"}`),
	})

	latest := decodeJSON[model.Event](t, doJSON(t, h, http.MethodGet, "/v1/topics/blackboard.session/compact/sess-1", nil))
	if latest.Offset != 1 || !strings.Contains(string(latest.Payload), `"step":2`) {
		t.Fatalf("unexpected compacted value: %+v payload=%s", latest, string(latest.Payload))
	}
}

func TestSSEStreamDeliversNewEvent(t *testing.T) {
	h := newTestHandler(t)

	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{
		Name: "agent.replies",
	})
	doJSON(t, h, http.MethodPost, "/v1/groups/ui/subscribe", map[string]any{
		"topics": []string{"agent.replies"},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sseW, pr := newSSEResponseWriter()
	defer pr.Close()

	req := httptest.NewRequest(http.MethodGet, "/v1/groups/ui/stream", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer sseW.pw.Close()
		h.ServeHTTP(sseW, req)
	}()

	<-sseW.headerReady
	if ct := sseW.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("unexpected content-type: %q", ct)
	}

	// Produce after stream is open
	go func() {
		time.Sleep(50 * time.Millisecond)
		doJSON(t, h, http.MethodPost, "/v1/topics/agent.replies/events", model.ProduceEvent{
			ID:      "evt-sse-1",
			Payload: json.RawMessage(`{"msg":"hello sse"}`),
		})
	}()

	scanner := bufio.NewScanner(pr)
	var gotData string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			gotData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	cancel()
	<-done

	if !strings.Contains(gotData, `"evt-sse-1"`) {
		t.Fatalf("did not receive expected SSE event, got %q (err=%v)", gotData, scanner.Err())
	}
}

func TestVisibilityTimeoutRedelivery(t *testing.T) {
	h := newTestHandler(t)

	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{Name: "tasks.lease"})
	doJSON(t, h, http.MethodPost, "/v1/groups/workers/subscribe", map[string]any{"topics": []string{"tasks.lease"}})
	doJSON(t, h, http.MethodPost, "/v1/topics/tasks.lease/events", model.ProduceEvent{
		ID:      "evt-lease-1",
		Payload: json.RawMessage(`{"job":"slow-llm-call"}`),
	})

	// First poll leases the event for 80ms.
	p1 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10&visibility=80ms", nil))
	if len(p1.Events) != 1 || p1.Events[0].Attempt != 1 {
		t.Fatalf("expected attempt 1, got %+v", p1.Events)
	}

	// Second poll immediately must see nothing because the lease is active.
	p2 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10&visibility=80ms", nil))
	if len(p2.Events) != 0 {
		t.Fatalf("expected 0 events during active lease, got %+v", p2.Events)
	}

	// After lease expiry, event is re-delivered with attempt 2.
	time.Sleep(110 * time.Millisecond)
	p3 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10&visibility=80ms", nil))
	if len(p3.Events) != 1 || p3.Events[0].Attempt != 2 || p3.Events[0].ID != "evt-lease-1" {
		t.Fatalf("expected redelivery at attempt 2, got %+v", p3.Events)
	}
}

func TestNackRetryAndDLQReplay(t *testing.T) {
	h := newTestHandler(t)

	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{
		Name:       "tasks.flaky",
		MaxRetries: 1, // 1 initial attempt + 1 retry = 2 total before DLQ
	})
	doJSON(t, h, http.MethodPost, "/v1/groups/workers/subscribe", map[string]any{"topics": []string{"tasks.flaky"}})
	doJSON(t, h, http.MethodPost, "/v1/topics/tasks.flaky/events", model.ProduceEvent{
		ID:      "evt-flaky-1",
		Payload: json.RawMessage(`{"tool":"web_search"}`),
	})

	// Attempt 1 -> nack with delay 0s -> retry
	p1 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10", nil))
	if len(p1.Events) != 1 || p1.Events[0].Attempt != 1 {
		t.Fatalf("expected attempt 1, got %+v", p1.Events)
	}
	n1 := decodeJSON[struct {
		Outcomes []model.NackOutcome `json:"outcomes"`
	}](t, doJSON(t, h, http.MethodPost, "/v1/groups/workers/nack", map[string]any{
		"nacks": []model.NackItem{{
			Topic:     "tasks.flaky",
			Partition: p1.Events[0].Partition,
			Offset:    p1.Events[0].Offset,
			Error:     "429 rate limited",
			Delay:     "0s",
		}},
	}))
	if len(n1.Outcomes) != 1 || n1.Outcomes[0].Status != "retry" {
		t.Fatalf("expected retry outcome, got %+v", n1.Outcomes)
	}

	// Attempt 2 -> nack -> DLQ
	p2 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10", nil))
	if len(p2.Events) != 1 || p2.Events[0].Attempt != 2 {
		t.Fatalf("expected attempt 2, got %+v", p2.Events)
	}
	n2 := decodeJSON[struct {
		Outcomes []model.NackOutcome `json:"outcomes"`
	}](t, doJSON(t, h, http.MethodPost, "/v1/groups/workers/nack", map[string]any{
		"nacks": []model.NackItem{{
			Topic:     "tasks.flaky",
			Partition: p2.Events[0].Partition,
			Offset:    p2.Events[0].Offset,
			Error:     "timeout",
		}},
	}))
	if len(n2.Outcomes) != 1 || n2.Outcomes[0].Status != "dlq" {
		t.Fatalf("expected dlq outcome, got %+v", n2.Outcomes)
	}

	// DLQ should have 1 entry and partition lag should be 0.
	dlq := decodeJSON[struct {
		Entries []model.DLQEntry `json:"entries"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/topics/tasks.flaky/dlq?group=workers", nil))
	if len(dlq.Entries) != 1 || dlq.Entries[0].Attempts != 2 || dlq.Entries[0].LastError != "timeout" {
		t.Fatalf("unexpected dlq entries: %+v", dlq.Entries)
	}

	lag := decodeJSON[struct {
		Offsets []model.GroupOffset `json:"offsets"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/lag", nil))
	if len(lag.Offsets) != 1 || lag.Offsets[0].Lag != 0 {
		t.Fatalf("expected lag 0 after DLQ, got %+v", lag.Offsets)
	}

	// Replay DLQ re-enqueues the event and clears DLQ.
	replay := doJSON(t, h, http.MethodPost, "/v1/topics/tasks.flaky/dlq/replay", model.DLQReplayRequest{Group: "workers"})
	if replay.Code != http.StatusAccepted {
		t.Fatalf("dlq replay status = %d, want 202 (%s)", replay.Code, replay.Body.String())
	}
	dlqAfter := decodeJSON[struct {
		Entries []model.DLQEntry `json:"entries"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/topics/tasks.flaky/dlq?group=workers", nil))
	if len(dlqAfter.Entries) != 0 {
		t.Fatalf("expected empty DLQ after replay, got %+v", dlqAfter.Entries)
	}

	replayed := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10", nil))
	if len(replayed.Events) != 1 || replayed.Events[0].Headers["x-dlq-replayed"] != "true" {
		t.Fatalf("expected replayed event with header, got %+v", replayed.Events)
	}
}

func TestOutOfOrderAckAdvancesContiguously(t *testing.T) {
	h := newTestHandler(t)

	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{Name: "tasks.ooo"})
	doJSON(t, h, http.MethodPost, "/v1/groups/workers/subscribe", map[string]any{"topics": []string{"tasks.ooo"}})
	doJSON(t, h, http.MethodPost, "/v1/topics/tasks.ooo/events", model.ProduceEvent{
		ID:      "evt-0",
		Payload: json.RawMessage(`{"n":0}`),
	})
	doJSON(t, h, http.MethodPost, "/v1/topics/tasks.ooo/events", model.ProduceEvent{
		ID:      "evt-1",
		Payload: json.RawMessage(`{"n":1}`),
	})

	p := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10&visibility=50ms", nil))
	if len(p.Events) != 2 {
		t.Fatalf("expected 2 events, got %+v", p.Events)
	}

	// Ack offset 1 BEFORE offset 0.
	doJSON(t, h, http.MethodPost, "/v1/groups/workers/ack", map[string]any{
		"acks": []model.AckItem{{Topic: "tasks.ooo", Partition: 0, Offset: 1}},
	})

	lag1 := decodeJSON[struct {
		Offsets []model.GroupOffset `json:"offsets"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/lag", nil))
	if lag1.Offsets[0].NextOffset != 0 {
		t.Fatalf("next_offset must stay 0 until offset 0 is acked, got %+v", lag1.Offsets)
	}

	// After lease expiry, only offset 0 is re-delivered (offset 1 stays acked).
	time.Sleep(70 * time.Millisecond)
	p2 := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/poll?limit=10&visibility=50ms", nil))
	if len(p2.Events) != 1 || p2.Events[0].Offset != 0 {
		t.Fatalf("expected only offset 0 redelivered, got %+v", p2.Events)
	}

	// Acking offset 0 advances next_offset all the way to 2.
	doJSON(t, h, http.MethodPost, "/v1/groups/workers/ack", map[string]any{
		"acks": []model.AckItem{{Topic: "tasks.ooo", Partition: 0, Offset: 0}},
	})
	lag2 := decodeJSON[struct {
		Offsets []model.GroupOffset `json:"offsets"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/groups/workers/lag", nil))
	if lag2.Offsets[0].NextOffset != 2 || lag2.Offsets[0].Lag != 0 {
		t.Fatalf("expected next_offset=2 lag=0, got %+v", lag2.Offsets)
	}
}

func TestQueryEventsByTraceAndSession(t *testing.T) {
	h := newTestHandler(t)

	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{Name: "t.a"})
	doJSON(t, h, http.MethodPost, "/v1/topics", model.CreateTopicRequest{Name: "t.b"})

	doJSON(t, h, http.MethodPost, "/v1/topics/t.a/events", model.ProduceEvent{
		ID: "e1", TraceID: "tr-1", SessionID: "s-1", Payload: json.RawMessage(`{"n":1}`),
	})
	doJSON(t, h, http.MethodPost, "/v1/topics/t.b/events", model.ProduceEvent{
		ID: "e2", TraceID: "tr-1", SessionID: "s-2", Payload: json.RawMessage(`{"n":2}`),
	})
	doJSON(t, h, http.MethodPost, "/v1/topics/t.a/events", model.ProduceEvent{
		ID: "e3", TraceID: "tr-2", SessionID: "s-1", Payload: json.RawMessage(`{"n":3}`),
	})

	byTrace := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/events?trace_id=tr-1", nil))
	if len(byTrace.Events) != 2 {
		t.Fatalf("expected 2 events for tr-1, got %+v", byTrace.Events)
	}

	bySession := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/events?session_id=s-1", nil))
	if len(bySession.Events) != 2 {
		t.Fatalf("expected 2 events for s-1, got %+v", bySession.Events)
	}

	byBoth := decodeJSON[struct {
		Events []model.Event `json:"events"`
	}](t, doJSON(t, h, http.MethodGet, "/v1/events?topic=t.a&trace_id=tr-1&session_id=s-1", nil))
	if len(byBoth.Events) != 1 || byBoth.Events[0].ID != "e1" {
		t.Fatalf("expected only e1, got %+v", byBoth.Events)
	}
}

func TestEmbeddedUIServed(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/ui", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /ui status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("expected text/html, got %q", rec.Header().Get("Content-Type"))
	}
	body := rec.Body.String()
	if !strings.Contains(body, "lightedm") {
		t.Fatalf("expected dashboard HTML, got %q", body)
	}
	for _, marker := range []string{"Producer", "id=\"p-payload\"", "Consumer", "id=\"c-group\"", "produceEvent", "subscribeGroup"} {
		if !strings.Contains(body, marker) {
			t.Fatalf("dashboard missing %q", marker)
		}
	}
}
