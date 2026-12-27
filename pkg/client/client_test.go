package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/sivakumar455/lightedm/pkg/client"
)

func newEmbeddedClient(t *testing.T) *client.Client {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "client.db")
	c, err := client.NewEmbedded(dbPath)
	if err != nil {
		t.Fatalf("NewEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestEmbeddedClientFullLifecycle(t *testing.T) {
	ctx := context.Background()
	c := newEmbeddedClient(t)

	if err := c.Health(ctx); err != nil {
		t.Fatalf("Health: %v", err)
	}

	topic, err := c.CreateTopic(ctx, client.CreateTopicRequest{
		Name:       "tasks.agent",
		Partitions: 2,
		Mode:       client.TopicModeLog,
		MaxRetries: 2,
	})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if topic.Partitions != 2 {
		t.Fatalf("got partitions=%d, want 2", topic.Partitions)
	}

	// Duplicate topic returns APIError 409.
	_, err = c.CreateTopic(ctx, client.CreateTopicRequest{Name: "tasks.agent"})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 APIError, got %v", err)
	}

	topics, err := c.ListTopics(ctx)
	if err != nil || len(topics) != 1 {
		t.Fatalf("ListTopics: %v (%+v)", err, topics)
	}

	// Produce batch
	results, err := c.ProduceBatch(ctx, "tasks.agent", []client.ProduceEvent{
		{ID: "e1", Key: "s1", Payload: json.RawMessage(`{"n":1}`)},
		{ID: "e2", Key: "s1", Payload: json.RawMessage(`{"n":2}`)},
	})
	if err != nil || len(results) != 2 {
		t.Fatalf("ProduceBatch: %v (%+v)", err, results)
	}

	// Subscribe & Poll
	if _, err := c.Subscribe(ctx, "workers", []string{"tasks.agent"}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	events, err := c.Poll(ctx, "workers", client.PollOptions{Limit: 10, Visibility: 5 * time.Second})
	if err != nil || len(events) != 2 {
		t.Fatalf("Poll: %v (%+v)", err, events)
	}

	// Ack both and verify lag is 0.
	acks := make([]client.AckItem, len(events))
	for i, ev := range events {
		acks[i] = client.AckItem{Topic: ev.Topic, Partition: ev.Partition, Offset: ev.Offset}
	}
	if err := c.Ack(ctx, "workers", acks); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	lag, err := c.GetGroupLag(ctx, "workers")
	if err != nil {
		t.Fatalf("GetGroupLag: %v", err)
	}
	var totalLag int64
	for _, o := range lag {
		totalLag += o.Lag
	}
	if totalLag != 0 {
		t.Fatalf("expected totalLag=0, got %d (%+v)", totalLag, lag)
	}

	// Compact topic blackboard read
	if _, err := c.CreateTopic(ctx, client.CreateTopicRequest{Name: "bb", Mode: client.TopicModeCompact}); err != nil {
		t.Fatalf("CreateTopic compact: %v", err)
	}
	if _, err := c.Produce(ctx, "bb", client.ProduceEvent{Key: "k1", Payload: json.RawMessage(`{"v":1}`)}); err != nil {
		t.Fatalf("Produce compact: %v", err)
	}
	if _, err := c.Produce(ctx, "bb", client.ProduceEvent{Key: "k1", Payload: json.RawMessage(`{"v":2}`)}); err != nil {
		t.Fatalf("Produce compact v2: %v", err)
	}
	ev, err := c.GetCompact(ctx, "bb", "k1")
	if err != nil || string(ev.Payload) != `{"v":2}` {
		t.Fatalf("GetCompact: %v (%+v)", err, ev)
	}
}

func TestRetryWakeupTimerWakesIdlePoll(t *testing.T) {
	ctx := context.Background()
	c := newEmbeddedClient(t)

	if _, err := c.CreateTopic(ctx, client.CreateTopicRequest{Name: "tasks.retry", MaxRetries: 2}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := c.Subscribe(ctx, "workers", []string{"tasks.retry"}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := c.Produce(ctx, "tasks.retry", client.ProduceEvent{
		ID:      "evt-retry-1",
		Payload: json.RawMessage(`{"x":1}`),
	}); err != nil {
		t.Fatalf("Produce: %v", err)
	}

	p1, err := c.Poll(ctx, "workers", client.PollOptions{Limit: 1})
	if err != nil || len(p1) != 1 {
		t.Fatalf("Poll 1: %v (%+v)", err, p1)
	}

	outcomes, err := c.Nack(ctx, "workers", []client.NackItem{{
		Topic:     "tasks.retry",
		Partition: p1[0].Partition,
		Offset:    p1[0].Offset,
		Error:     "temp error",
		Delay:     "80ms",
	}})
	if err != nil || len(outcomes) != 1 || outcomes[0].Status != "retry" {
		t.Fatalf("Nack: %v (%+v)", err, outcomes)
	}

	// Long-poll immediately for up to 2s; broker's retry wakeup timer should
	// wake it up right after ~80ms instead of waiting the full 2s.
	start := time.Now()
	p2, err := c.Poll(ctx, "workers", client.PollOptions{Limit: 1, Wait: 2 * time.Second})
	elapsed := time.Since(start)
	if err != nil || len(p2) != 1 || p2[0].Attempt != 2 {
		t.Fatalf("Poll 2: %v (%+v)", err, p2)
	}
	if elapsed > time.Second {
		t.Fatalf("retry wakeup took too long: %v", elapsed)
	}
}

func TestEmbeddedClientStream(t *testing.T) {
	c := newEmbeddedClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := c.CreateTopic(ctx, client.CreateTopicRequest{Name: "stream.test"}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := c.Subscribe(ctx, "sgrp", []string{"stream.test"}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	go func() {
		time.Sleep(40 * time.Millisecond)
		_, _ = c.Produce(context.Background(), "stream.test", client.ProduceEvent{
			ID:      "evt-stream-1",
			Payload: json.RawMessage(`{"ok":true}`),
		})
	}()

	var got client.Event
	err := c.Stream(ctx, "sgrp", client.StreamOptions{Limit: 10}, func(ev client.Event) error {
		got = ev
		cancel()
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Stream: %v", err)
	}
	if got.ID != "evt-stream-1" {
		t.Fatalf("expected evt-stream-1, got %+v", got)
	}
}
