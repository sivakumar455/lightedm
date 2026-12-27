package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/sivakumar455/lightedm/internal/broker"
	"github.com/sivakumar455/lightedm/internal/model"
	"github.com/sivakumar455/lightedm/internal/ui"
)

// Server exposes Admin, Producer, and Consumer APIs over HTTP/JSON + SSE.
type Server struct {
	broker *broker.Broker
	mux    *http.ServeMux
}

// NewServer constructs an HTTP server wired to b.
func NewServer(b *broker.Broker) *Server {
	s := &Server{
		broker: b,
		mux:    http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /ui", ui.Handler())

	// Admin API
	s.mux.HandleFunc("POST /v1/topics", s.handleCreateTopic)
	s.mux.HandleFunc("GET /v1/topics", s.handleListTopics)
	s.mux.HandleFunc("GET /v1/topics/{name}", s.handleGetTopic)
	s.mux.HandleFunc("DELETE /v1/topics/{name}", s.handleDeleteTopic)
	s.mux.HandleFunc("GET /v1/groups", s.handleListGroups)
	s.mux.HandleFunc("GET /v1/groups/{group}/lag", s.handleGroupLag)
	s.mux.HandleFunc("POST /v1/groups/{group}/reset", s.handleGroupReset)

	// Producer API
	s.mux.HandleFunc("POST /v1/topics/{name}/events", s.handleProduce)

	// Consumer API
	s.mux.HandleFunc("POST /v1/groups/{group}/subscribe", s.handleSubscribe)
	s.mux.HandleFunc("GET /v1/groups/{group}/poll", s.handlePoll)
	s.mux.HandleFunc("GET /v1/groups/{group}/stream", s.handleStream)
	s.mux.HandleFunc("POST /v1/groups/{group}/ack", s.handleAck)
	s.mux.HandleFunc("POST /v1/groups/{group}/nack", s.handleNack)

	// Dead-Letter Queue API
	s.mux.HandleFunc("GET /v1/topics/{name}/dlq", s.handleListDLQ)
	s.mux.HandleFunc("POST /v1/topics/{name}/dlq/replay", s.handleReplayDLQ)

	// Compacted KV / Blackboard read
	s.mux.HandleFunc("GET /v1/topics/{name}/compact/{key}", s.handleGetCompact)

	// Observability / Trace Queries
	s.mux.HandleFunc("GET /v1/events", s.handleQueryEvents)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	var req model.CreateTopicRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	topic, err := s.broker.CreateTopic(r.Context(), req)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, topic)
}

func (s *Server) handleListTopics(w http.ResponseWriter, r *http.Request) {
	topics, err := s.broker.ListTopics(r.Context())
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"topics": topics})
}

func (s *Server) handleGetTopic(w http.ResponseWriter, r *http.Request) {
	topic, err := s.broker.GetTopic(r.Context(), r.PathValue("name"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, topic)
}

func (s *Server) handleDeleteTopic(w http.ResponseWriter, r *http.Request) {
	if err := s.broker.DeleteTopic(r.Context(), r.PathValue("name")); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := s.broker.ListGroups(r.Context())
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"groups": groups})
}

func (s *Server) handleGroupLag(w http.ResponseWriter, r *http.Request) {
	offsets, err := s.broker.GetGroupLag(r.Context(), r.PathValue("group"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"offsets": offsets})
}

func (s *Server) handleGroupReset(w http.ResponseWriter, r *http.Request) {
	var req model.ResetOffsetRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.broker.ResetGroupOffset(r.Context(), r.PathValue("group"), req); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (s *Server) handleProduce(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 10<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	topic := r.PathValue("name")

	// Support batch payload: {"events": [...]}
	var wrapper struct {
		Events []model.ProduceEvent `json:"events"`
	}
	if err := json.Unmarshal(body, &wrapper); err == nil && wrapper.Events != nil {
		results, err := s.broker.ProduceBatch(r.Context(), topic, wrapper.Events)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"results": results})
		return
	}

	var single model.ProduceEvent
	if err := json.Unmarshal(body, &single); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.broker.Produce(r.Context(), topic, single)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, res)
}

func (s *Server) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topics []string `json:"topics"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	group := r.PathValue("group")
	if err := s.broker.Subscribe(r.Context(), group, req.Topics); err != nil {
		writeDomainError(w, err)
		return
	}
	topics, err := s.broker.GetSubscriptions(r.Context(), group)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, model.GroupSubscription{Group: group, Topics: topics})
}

func (s *Server) handlePoll(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	limit := parseIntQuery(r, "limit", 50)
	wait := parseDurationQuery(r, "wait", 0)
	visibility := parseDurationQuery(r, "visibility", 30*time.Second)

	events, err := s.broker.Poll(r.Context(), group, limit, wait, visibility)
	if err != nil && !errors.Is(err, r.Context().Err()) {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, errors.New("streaming unsupported"))
		return
	}

	group := r.PathValue("group")
	limit := parseIntQuery(r, "limit", 50)
	visibility := parseDurationQuery(r, "visibility", 30*time.Second)

	topics, err := s.broker.GetSubscriptions(r.Context(), group)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if len(topics) == 0 {
		writeError(w, http.StatusNotFound, model.ErrGroupNotFound)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch, cleanup := s.broker.WatchTopics(topics)
	defer cleanup()

	ctx := r.Context()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	sendPending := func() bool {
		events, err := s.broker.Poll(ctx, group, limit, 0, visibility)
		if err != nil {
			return false
		}
		for _, ev := range events {
			data, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "id: %s\nevent: message\ndata: %s\n\n", ev.ID, data); err != nil {
				return false
			}
		}
		if len(events) > 0 {
			flusher.Flush()
		}
		return true
	}

	// Flush any already-available events immediately.
	if !sendPending() {
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			if !sendPending() {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Acks []model.AckItem `json:"acks"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.broker.Ack(r.Context(), r.PathValue("group"), req.Acks); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "acked"})
}

func (s *Server) handleNack(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Nacks []model.NackItem `json:"nacks"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	outcomes, err := s.broker.Nack(r.Context(), r.PathValue("group"), req.Nacks)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"outcomes": outcomes})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("name")
	group := r.URL.Query().Get("group")
	limit := parseIntQuery(r, "limit", 100)
	entries, err := s.broker.ListDLQ(r.Context(), topic, group, limit)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	var req model.DLQReplayRequest
	if r.Body != nil && r.ContentLength != 0 {
		if err := readJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
	}
	results, err := s.broker.ReplayDLQ(r.Context(), r.PathValue("name"), req)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"results": results})
}

func (s *Server) handleGetCompact(w http.ResponseWriter, r *http.Request) {
	ev, err := s.broker.GetCompact(r.Context(), r.PathValue("name"), r.PathValue("key"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleQueryEvents(w http.ResponseWriter, r *http.Request) {
	q := model.EventQuery{
		Topic:     r.URL.Query().Get("topic"),
		TraceID:   r.URL.Query().Get("trace_id"),
		SessionID: r.URL.Query().Get("session_id"),
		Limit:     parseIntQuery(r, "limit", 100),
	}
	events, err := s.broker.QueryEvents(r.Context(), q)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func readJSON(r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	dec := json.NewDecoder(io.LimitReader(r.Body, 10<<20))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		http.Error(w, `{"error":"encode failed"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, model.ErrTopicNotFound),
		errors.Is(err, model.ErrGroupNotFound),
		errors.Is(err, model.ErrKeyNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, model.ErrTopicExists):
		writeError(w, http.StatusConflict, err)
	case errors.Is(err, model.ErrInvalidTopic),
		errors.Is(err, model.ErrInvalidEvent):
		writeError(w, http.StatusBadRequest, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

func parseIntQuery(r *http.Request, key string, fallback int) int {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func parseDurationQuery(r *http.Request, key string, fallback time.Duration) time.Duration {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return fallback
	}
	return d
}
