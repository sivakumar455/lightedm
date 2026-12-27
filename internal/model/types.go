package model

import (
	"encoding/json"
	"errors"
	"time"
)

// Common sentinel errors returned by store and broker operations.
var (
	ErrTopicNotFound = errors.New("topic not found")
	ErrTopicExists   = errors.New("topic already exists")
	ErrInvalidTopic  = errors.New("invalid topic")
	ErrInvalidEvent  = errors.New("invalid event")
	ErrGroupNotFound = errors.New("consumer group not found")
	ErrKeyNotFound   = errors.New("key not found")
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
	Delay     string `json:"delay,omitempty"` // optional explicit retry delay (e.g. "5s")
}

// NackOutcome reports whether a nacked event was scheduled for retry or moved to the DLQ.
type NackOutcome struct {
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Attempt   int       `json:"attempt"`
	Status    string    `json:"status"` // "retry" | "dlq"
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
	Group   string    `json:"group"`
	Offsets []AckItem `json:"offsets,omitempty"` // empty replays all DLQ entries for topic (and group if set)
}

// ResetOffsetRequest resets a consumer group's read cursor for a topic.
type ResetOffsetRequest struct {
	Topic     string `json:"topic"`
	Partition *int   `json:"partition,omitempty"` // nil resets all partitions
	Position  string `json:"position,omitempty"`  // "earliest" | "latest"
	Offset    *int64 `json:"offset,omitempty"`    // explicit next offset when set
}

// EventQuery filters historical events by topic, trace_id, and/or session_id.
type EventQuery struct {
	Topic     string `json:"topic,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	Limit     int    `json:"limit,omitempty"`
}
