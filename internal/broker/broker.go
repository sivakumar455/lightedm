package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sivakumar455/lightedm/internal/model"
	"github.com/sivakumar455/lightedm/internal/store"
)

// Broker coordinates Admin, Producer, and Consumer operations over a Store
// and notifies waiting long-poll/SSE consumers when new events arrive.
type Broker struct {
	store store.Store
	rr    atomic.Uint64

	mu       sync.RWMutex
	watchers map[string]map[chan struct{}]struct{}
	timers   map[*time.Timer]struct{}
	closed   bool
}

// New creates a Broker backed by s.
func New(s store.Store) *Broker {
	return &Broker{
		store:    s,
		watchers: make(map[string]map[chan struct{}]struct{}),
		timers:   make(map[*time.Timer]struct{}),
	}
}

// Close stops pending retry wakeup timers and closes the underlying store.
func (b *Broker) Close() error {
	b.mu.Lock()
	b.closed = true
	for t := range b.timers {
		t.Stop()
		delete(b.timers, t)
	}
	b.mu.Unlock()
	return b.store.Close()
}

// --- Admin API ---

func (b *Broker) CreateTopic(ctx context.Context, req model.CreateTopicRequest) (model.Topic, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" || strings.ContainsAny(name, " /\\?#") {
		return model.Topic{}, fmt.Errorf("%w: %q", model.ErrInvalidTopic, req.Name)
	}
	partitions := req.Partitions
	if partitions <= 0 {
		partitions = 1
	}
	mode := req.Mode
	if mode == "" {
		mode = model.TopicModeLog
	}
	if mode != model.TopicModeLog && mode != model.TopicModeCompact {
		return model.Topic{}, fmt.Errorf("%w: unknown mode %q", model.ErrInvalidTopic, mode)
	}
	maxRetries := req.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	} else if maxRetries == 0 {
		maxRetries = 3
	}

	topic := model.Topic{
		Name:       name,
		Partitions: partitions,
		Mode:       mode,
		MaxRetries: maxRetries,
		CreatedAt:  time.Now().UTC(),
	}
	if err := b.store.CreateTopic(ctx, topic); err != nil {
		return model.Topic{}, err
	}
	return topic, nil
}

func (b *Broker) GetTopic(ctx context.Context, name string) (model.Topic, error) {
	return b.store.GetTopic(ctx, name)
}

func (b *Broker) ListTopics(ctx context.Context) ([]model.Topic, error) {
	topics, err := b.store.ListTopics(ctx)
	if err != nil {
		return nil, err
	}
	if topics == nil {
		topics = []model.Topic{}
	}
	return topics, nil
}

func (b *Broker) DeleteTopic(ctx context.Context, name string) error {
	if err := b.store.DeleteTopic(ctx, name); err != nil {
		return err
	}
	b.notify(name)
	return nil
}

func (b *Broker) ListGroups(ctx context.Context) ([]string, error) {
	groups, err := b.store.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	if groups == nil {
		groups = []string{}
	}
	return groups, nil
}

func (b *Broker) GetGroupLag(ctx context.Context, group string) ([]model.GroupOffset, error) {
	offsets, err := b.store.GetGroupOffsets(ctx, group)
	if err != nil {
		return nil, err
	}
	if offsets == nil {
		offsets = []model.GroupOffset{}
	}
	return offsets, nil
}

func (b *Broker) ResetGroupOffset(ctx context.Context, group string, req model.ResetOffsetRequest) error {
	if req.Position != "" && req.Position != "earliest" && req.Position != "latest" {
		return fmt.Errorf("invalid position %q: must be earliest or latest", req.Position)
	}
	if err := b.store.ResetGroupOffset(ctx, group, req); err != nil {
		return err
	}
	b.notify(req.Topic)
	return nil
}

// --- Producer API ---

func (b *Broker) Produce(ctx context.Context, topicName string, in model.ProduceEvent) (model.ProduceResult, error) {
	topic, err := b.store.GetTopic(ctx, topicName)
	if err != nil {
		return model.ProduceResult{}, err
	}

	if len(in.Payload) == 0 || !json.Valid(in.Payload) {
		return model.ProduceResult{}, fmt.Errorf("%w: payload must be valid JSON", model.ErrInvalidEvent)
	}

	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newEventID()
	}

	ts := time.Now().UTC()
	if in.Timestamp != nil {
		ts = in.Timestamp.UTC()
	}

	partition := b.pickPartition(in.Key, topic.Partitions)
	ev := model.Event{
		ID:            id,
		Topic:         topicName,
		Partition:     partition,
		Key:           in.Key,
		Type:          in.Type,
		AgentID:       in.AgentID,
		SessionID:     in.SessionID,
		TraceID:       in.TraceID,
		CorrelationID: in.CorrelationID,
		Attempt:       1,
		Headers:       in.Headers,
		Payload:       in.Payload,
		Timestamp:     ts,
	}

	res, err := b.store.AppendEvent(ctx, ev)
	if err != nil {
		return model.ProduceResult{}, err
	}
	if !res.Duplicate {
		b.notify(topicName)
	}
	return res, nil
}

func (b *Broker) ProduceBatch(ctx context.Context, topicName string, batch []model.ProduceEvent) ([]model.ProduceResult, error) {
	results := make([]model.ProduceResult, 0, len(batch))
	for _, in := range batch {
		res, err := b.Produce(ctx, topicName, in)
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

// --- Consumer API ---

func (b *Broker) Subscribe(ctx context.Context, group string, topics []string) error {
	if strings.TrimSpace(group) == "" {
		return fmt.Errorf("%w: group name required", model.ErrGroupNotFound)
	}
	if len(topics) == 0 {
		return fmt.Errorf("%w: at least one topic required", model.ErrInvalidTopic)
	}
	return b.store.SubscribeGroup(ctx, group, topics)
}

func (b *Broker) GetSubscriptions(ctx context.Context, group string) ([]string, error) {
	topics, err := b.store.GetGroupSubscriptions(ctx, group)
	if err != nil {
		return nil, err
	}
	if topics == nil {
		topics = []string{}
	}
	return topics, nil
}

// Poll returns available events for group, waiting up to wait if none are ready.
// Returned events are leased for visibility (defaults to 30s).
func (b *Broker) Poll(ctx context.Context, group string, limit int, wait, visibility time.Duration) ([]model.Event, error) {
	if visibility <= 0 {
		visibility = 30 * time.Second
	}
	events, err := b.store.PollGroup(ctx, group, limit, visibility)
	if err != nil {
		return nil, err
	}
	if len(events) > 0 || wait <= 0 {
		if events == nil {
			events = []model.Event{}
		}
		return events, nil
	}

	topics, err := b.store.GetGroupSubscriptions(ctx, group)
	if err != nil || len(topics) == 0 {
		return []model.Event{}, err
	}

	ch := b.watch(topics)
	defer b.unwatch(topics, ch)

	// Re-check after registering watcher to avoid missed wakeups.
	events, err = b.store.PollGroup(ctx, group, limit, visibility)
	if err != nil || len(events) > 0 {
		if events == nil {
			events = []model.Event{}
		}
		return events, err
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ch:
		events, err = b.store.PollGroup(ctx, group, limit, visibility)
		if events == nil {
			events = []model.Event{}
		}
		return events, err
	case <-timer.C:
		return []model.Event{}, nil
	case <-ctx.Done():
		return []model.Event{}, ctx.Err()
	}
}

func (b *Broker) Ack(ctx context.Context, group string, items []model.AckItem) error {
	return b.store.AckGroup(ctx, group, items)
}

func (b *Broker) Nack(ctx context.Context, group string, items []model.NackItem) ([]model.NackOutcome, error) {
	outcomes, err := b.store.NackGroup(ctx, group, items, time.Second, 5*time.Minute)
	if err != nil {
		return nil, err
	}
	for _, o := range outcomes {
		if o.Status == "retry" {
			b.scheduleNotify(o.Topic, o.NextAt)
		}
	}
	return outcomes, nil
}

func (b *Broker) ListDLQ(ctx context.Context, topic, group string, limit int) ([]model.DLQEntry, error) {
	entries, err := b.store.ListDLQ(ctx, topic, group, limit)
	if err != nil {
		return nil, err
	}
	if entries == nil {
		entries = []model.DLQEntry{}
	}
	return entries, nil
}

func (b *Broker) ReplayDLQ(ctx context.Context, topic string, req model.DLQReplayRequest) ([]model.ProduceResult, error) {
	entries, err := b.store.TakeDLQForReplay(ctx, topic, req)
	if err != nil {
		return nil, err
	}
	results := make([]model.ProduceResult, 0, len(entries))
	for _, e := range entries {
		headers := make(map[string]string, len(e.Event.Headers)+1)
		for k, v := range e.Event.Headers {
			headers[k] = v
		}
		headers["x-dlq-replayed"] = "true"
		headers["x-dlq-original-id"] = e.Event.ID

		res, err := b.Produce(ctx, topic, model.ProduceEvent{
			Key:           e.Event.Key,
			Type:          e.Event.Type,
			AgentID:       e.Event.AgentID,
			SessionID:     e.Event.SessionID,
			TraceID:       e.Event.TraceID,
			CorrelationID: e.Event.CorrelationID,
			Headers:       headers,
			Payload:       e.Event.Payload,
		})
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func (b *Broker) GetCompact(ctx context.Context, topic, key string) (model.Event, error) {
	return b.store.GetCompact(ctx, topic, key)
}

func (b *Broker) QueryEvents(ctx context.Context, q model.EventQuery) ([]model.Event, error) {
	events, err := b.store.QueryEvents(ctx, q)
	if err != nil {
		return nil, err
	}
	if events == nil {
		events = []model.Event{}
	}
	return events, nil
}

// WatchTopics registers a notification channel for the given topics.
// Call the returned cleanup function when finished.
func (b *Broker) WatchTopics(topics []string) (<-chan struct{}, func()) {
	ch := b.watch(topics)
	return ch, func() { b.unwatch(topics, ch) }
}

func (b *Broker) pickPartition(key string, partitions int) int {
	if partitions <= 1 {
		return 0
	}
	if key == "" {
		return int(b.rr.Add(1)-1) % partitions
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32()) % partitions
}

func (b *Broker) watch(topics []string) chan struct{} {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range topics {
		set, ok := b.watchers[t]
		if !ok {
			set = make(map[chan struct{}]struct{})
			b.watchers[t] = set
		}
		set[ch] = struct{}{}
	}
	return ch
}

func (b *Broker) unwatch(topics []string, ch chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range topics {
		if set, ok := b.watchers[t]; ok {
			delete(set, ch)
			if len(set) == 0 {
				delete(b.watchers, t)
			}
		}
	}
}

func (b *Broker) notify(topic string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.watchers[topic] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// scheduleNotify wakes watchers on topic immediately if at is in the past,
// or after time.Until(at) so idle long-poll/SSE consumers pick up delayed retries.
func (b *Broker) scheduleNotify(topic string, at time.Time) {
	delay := time.Until(at)
	if delay <= 0 {
		b.notify(topic)
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		b.mu.Lock()
		delete(b.timers, timer)
		closed := b.closed
		b.mu.Unlock()
		if !closed {
			b.notify(topic)
		}
	})
	b.timers[timer] = struct{}{}
	b.mu.Unlock()
}

func newEventID() string {
	var buf [12]byte
	_, _ = rand.Read(buf[:])
	return "evt_" + hex.EncodeToString(buf[:])
}
