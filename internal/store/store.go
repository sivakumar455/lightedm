package store

import (
	"context"
	"time"

	"github.com/sivakumar455/lightedm/internal/model"
)

// Store abstracts durable persistence for topics, event logs, compacted KV state,
// consumer group metadata/offsets, in-flight leases, and dead-letter queues.
type Store interface {
	Close() error

	// Admin / Topics
	CreateTopic(ctx context.Context, topic model.Topic) error
	GetTopic(ctx context.Context, name string) (model.Topic, error)
	ListTopics(ctx context.Context) ([]model.Topic, error)
	DeleteTopic(ctx context.Context, name string) error

	// Producer
	AppendEvent(ctx context.Context, ev model.Event) (model.ProduceResult, error)

	// Consumer / Groups
	SubscribeGroup(ctx context.Context, group string, topics []string) error
	GetGroupSubscriptions(ctx context.Context, group string) ([]string, error)
	ListGroups(ctx context.Context) ([]string, error)
	PollGroup(ctx context.Context, group string, limit int, visibility time.Duration) ([]model.Event, error)
	AckGroup(ctx context.Context, group string, items []model.AckItem) error
	NackGroup(ctx context.Context, group string, items []model.NackItem, baseBackoff, maxBackoff time.Duration) ([]model.NackOutcome, error)
	GetGroupOffsets(ctx context.Context, group string) ([]model.GroupOffset, error)
	ResetGroupOffset(ctx context.Context, group string, req model.ResetOffsetRequest) error

	// Dead-Letter Queue
	ListDLQ(ctx context.Context, topic, group string, limit int) ([]model.DLQEntry, error)
	TakeDLQForReplay(ctx context.Context, topic string, req model.DLQReplayRequest) ([]model.DLQEntry, error)

	// Compacted KV / Blackboard
	GetCompact(ctx context.Context, topic, key string) (model.Event, error)

	// Observability / Trace Queries
	QueryEvents(ctx context.Context, q model.EventQuery) ([]model.Event, error)
}
