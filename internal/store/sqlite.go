package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/sivakumar455/lightedm/internal/model"
)

// SQLiteStore implements Store using SQLite in WAL mode.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) a SQLite database at dsn/path configured for WAL mode.
func OpenSQLite(path string) (*SQLiteStore, error) {
	if path == "" {
		return nil, errors.New("sqlite path cannot be empty")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// Single connection avoids writer contention inside a single-node broker.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &SQLiteStore{db: db}
	if err := withInitLock(path, func() error {
		return s.init(context.Background())
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLiteStore) init(ctx context.Context) error {
	// Set busy_timeout BEFORE journal_mode=WAL so concurrent processes opening
	// the same DB wait instead of failing immediately with SQLITE_BUSY.
	pragmas := []string{
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA foreign_keys = ON;",
	}
	for _, p := range pragmas {
		if _, err := s.db.ExecContext(ctx, p); err != nil {
			return fmt.Errorf("exec %q: %w", p, err)
		}
	}

	schema := `
CREATE TABLE IF NOT EXISTS topics (
	name        TEXT PRIMARY KEY,
	partitions  INTEGER NOT NULL,
	mode        TEXT NOT NULL,
	max_retries INTEGER NOT NULL,
	created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS partition_state (
	topic       TEXT NOT NULL,
	partition   INTEGER NOT NULL,
	next_offset INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (topic, partition),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS events (
	topic          TEXT NOT NULL,
	partition      INTEGER NOT NULL,
	offset         INTEGER NOT NULL,
	id             TEXT NOT NULL,
	key            TEXT NOT NULL DEFAULT '',
	type           TEXT NOT NULL DEFAULT '',
	agent_id       TEXT NOT NULL DEFAULT '',
	session_id     TEXT NOT NULL DEFAULT '',
	trace_id       TEXT NOT NULL DEFAULT '',
	correlation_id TEXT NOT NULL DEFAULT '',
	attempt        INTEGER NOT NULL DEFAULT 1,
	headers_json   TEXT NOT NULL DEFAULT '{}',
	payload_json   TEXT NOT NULL,
	timestamp      TEXT NOT NULL,
	PRIMARY KEY (topic, partition, offset),
	UNIQUE (topic, id),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_events_topic_trace ON events (topic, trace_id);
CREATE INDEX IF NOT EXISTS idx_events_topic_session ON events (topic, session_id);

CREATE TABLE IF NOT EXISTS compact_kv (
	topic      TEXT NOT NULL,
	key        TEXT NOT NULL,
	partition  INTEGER NOT NULL,
	offset     INTEGER NOT NULL,
	event_json TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (topic, key),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS group_subscriptions (
	group_name TEXT NOT NULL,
	topic      TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY (group_name, topic),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS group_offsets (
	group_name  TEXT NOT NULL,
	topic       TEXT NOT NULL,
	partition   INTEGER NOT NULL,
	next_offset INTEGER NOT NULL DEFAULT 0,
	updated_at  TEXT NOT NULL,
	PRIMARY KEY (group_name, topic, partition),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS group_acked (
	group_name TEXT NOT NULL,
	topic      TEXT NOT NULL,
	partition  INTEGER NOT NULL,
	offset     INTEGER NOT NULL,
	PRIMARY KEY (group_name, topic, partition, offset),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS in_flight (
	group_name   TEXT NOT NULL,
	topic        TEXT NOT NULL,
	partition    INTEGER NOT NULL,
	offset       INTEGER NOT NULL,
	attempt      INTEGER NOT NULL DEFAULT 1,
	leased_until TEXT NOT NULL DEFAULT '',
	available_at TEXT NOT NULL DEFAULT '',
	last_error   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (group_name, topic, partition, offset),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS dlq (
	group_name TEXT NOT NULL,
	topic      TEXT NOT NULL,
	partition  INTEGER NOT NULL,
	offset     INTEGER NOT NULL,
	attempts   INTEGER NOT NULL,
	last_error TEXT NOT NULL DEFAULT '',
	event_json TEXT NOT NULL,
	failed_at  TEXT NOT NULL,
	PRIMARY KEY (group_name, topic, partition, offset),
	FOREIGN KEY (topic) REFERENCES topics(name) ON DELETE CASCADE
);
`
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("init schema: %w", err)
	}
	return nil
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) CreateTopic(ctx context.Context, topic model.Topic) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO topics (name, partitions, mode, max_retries, created_at)
		VALUES (?, ?, ?, ?, ?)
	`, topic.Name, topic.Partitions, string(topic.Mode), topic.MaxRetries, topic.CreatedAt.UTC().Format(time.RFC3339Nano))
	if err != nil {
		if isUniqueConstraint(err) {
			return model.ErrTopicExists
		}
		return err
	}

	for p := 0; p < topic.Partitions; p++ {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO partition_state (topic, partition, next_offset) VALUES (?, ?, 0)
		`, topic.Name, p); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *SQLiteStore) GetTopic(ctx context.Context, name string) (model.Topic, error) {
	var t model.Topic
	var mode, createdAt string
	err := s.db.QueryRowContext(ctx, `
		SELECT name, partitions, mode, max_retries, created_at
		FROM topics WHERE name = ?
	`, name).Scan(&t.Name, &t.Partitions, &mode, &t.MaxRetries, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Topic{}, model.ErrTopicNotFound
	}
	if err != nil {
		return model.Topic{}, err
	}
	t.Mode = model.TopicMode(mode)
	t.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdAt)
	return t, nil
}

func (s *SQLiteStore) ListTopics(ctx context.Context) ([]model.Topic, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT name, partitions, mode, max_retries, created_at
		FROM topics ORDER BY name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Topic
	for rows.Next() {
		var t model.Topic
		var mode, createdAt string
		if err := rows.Scan(&t.Name, &t.Partitions, &mode, &t.MaxRetries, &createdAt); err != nil {
			return nil, err
		}
		t.Mode = model.TopicMode(mode)
		t.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdAt)
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) DeleteTopic(ctx context.Context, name string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM topics WHERE name = ?`, name)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return model.ErrTopicNotFound
	}
	return nil
}

func (s *SQLiteStore) AppendEvent(ctx context.Context, ev model.Event) (model.ProduceResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.ProduceResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Idempotency check: if (topic, id) already exists, return the existing offset.
	var existingPartition int
	var existingOffset int64
	err = tx.QueryRowContext(ctx, `
		SELECT partition, offset FROM events WHERE topic = ? AND id = ?
	`, ev.Topic, ev.ID).Scan(&existingPartition, &existingOffset)
	if err == nil {
		return model.ProduceResult{
			ID:        ev.ID,
			Topic:     ev.Topic,
			Partition: existingPartition,
			Offset:    existingOffset,
			Duplicate: true,
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return model.ProduceResult{}, err
	}

	var mode string
	if err := tx.QueryRowContext(ctx, `SELECT mode FROM topics WHERE name = ?`, ev.Topic).Scan(&mode); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.ProduceResult{}, model.ErrTopicNotFound
		}
		return model.ProduceResult{}, err
	}

	var offset int64
	if err := tx.QueryRowContext(ctx, `
		SELECT next_offset FROM partition_state WHERE topic = ? AND partition = ?
	`, ev.Topic, ev.Partition).Scan(&offset); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.ProduceResult{}, fmt.Errorf("%w: partition %d", model.ErrTopicNotFound, ev.Partition)
		}
		return model.ProduceResult{}, err
	}

	ev.Offset = offset
	headersBytes := []byte("{}")
	if len(ev.Headers) > 0 {
		b, err := json.Marshal(ev.Headers)
		if err != nil {
			return model.ProduceResult{}, err
		}
		headersBytes = b
	}
	ts := ev.Timestamp.UTC().Format(time.RFC3339Nano)

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (
			topic, partition, offset, id, key, type,
			agent_id, session_id, trace_id, correlation_id,
			attempt, headers_json, payload_json, timestamp
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		ev.Topic, ev.Partition, ev.Offset, ev.ID, ev.Key, ev.Type,
		ev.AgentID, ev.SessionID, ev.TraceID, ev.CorrelationID,
		ev.Attempt, string(headersBytes), string(ev.Payload), ts,
	); err != nil {
		return model.ProduceResult{}, err
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE partition_state SET next_offset = ? WHERE topic = ? AND partition = ?
	`, offset+1, ev.Topic, ev.Partition); err != nil {
		return model.ProduceResult{}, err
	}

	if model.TopicMode(mode) == model.TopicModeCompact && ev.Key != "" {
		raw, err := json.Marshal(ev)
		if err != nil {
			return model.ProduceResult{}, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO compact_kv (topic, key, partition, offset, event_json, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(topic, key) DO UPDATE SET
				partition = excluded.partition,
				offset = excluded.offset,
				event_json = excluded.event_json,
				updated_at = excluded.updated_at
		`, ev.Topic, ev.Key, ev.Partition, ev.Offset, string(raw), ts); err != nil {
			return model.ProduceResult{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return model.ProduceResult{}, err
	}

	return model.ProduceResult{
		ID:        ev.ID,
		Topic:     ev.Topic,
		Partition: ev.Partition,
		Offset:    ev.Offset,
	}, nil
}

func (s *SQLiteStore) SubscribeGroup(ctx context.Context, group string, topics []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, topic := range topics {
		var partitions int
		if err := tx.QueryRowContext(ctx, `SELECT partitions FROM topics WHERE name = ?`, topic).Scan(&partitions); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: %s", model.ErrTopicNotFound, topic)
			}
			return err
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO group_subscriptions (group_name, topic, created_at)
			VALUES (?, ?, ?)
		`, group, topic, now); err != nil {
			return err
		}

		for p := 0; p < partitions; p++ {
			if _, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO group_offsets (group_name, topic, partition, next_offset, updated_at)
				VALUES (?, ?, ?, 0, ?)
			`, group, topic, p, now); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

func (s *SQLiteStore) GetGroupSubscriptions(ctx context.Context, group string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT topic FROM group_subscriptions WHERE group_name = ? ORDER BY topic ASC
	`, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var topics []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		topics = append(topics, t)
	}
	return topics, rows.Err()
}

func (s *SQLiteStore) ListGroups(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT group_name FROM group_subscriptions ORDER BY group_name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var groups []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	return groups, rows.Err()
}

func (s *SQLiteStore) PollGroup(ctx context.Context, group string, limit int, visibility time.Duration) ([]model.Event, error) {
	if limit <= 0 {
		limit = 50
	}
	if visibility <= 0 {
		visibility = 30 * time.Second
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	leasedUntil := now.Add(visibility).Format(time.RFC3339Nano)

	rows, err := tx.QueryContext(ctx, `
		SELECT e.topic, e.partition, e.offset, e.id, e.key, e.type,
		       e.agent_id, e.session_id, e.trace_id, e.correlation_id,
		       COALESCE(inf.attempt, 0), e.headers_json, e.payload_json, e.timestamp
		FROM events e
		INNER JOIN group_offsets go
		  ON go.group_name = ?
		 AND go.topic = e.topic
		 AND go.partition = e.partition
		LEFT JOIN group_acked ga
		  ON ga.group_name = go.group_name
		 AND ga.topic = e.topic
		 AND ga.partition = e.partition
		 AND ga.offset = e.offset
		LEFT JOIN in_flight inf
		  ON inf.group_name = go.group_name
		 AND inf.topic = e.topic
		 AND inf.partition = e.partition
		 AND inf.offset = e.offset
		WHERE e.offset >= go.next_offset
		  AND ga.offset IS NULL
		  AND (inf.leased_until IS NULL OR inf.leased_until = '' OR inf.leased_until <= ?)
		  AND (inf.available_at IS NULL OR inf.available_at = '' OR inf.available_at <= ?)
		ORDER BY e.timestamp ASC, e.topic ASC, e.partition ASC, e.offset ASC
		LIMIT ?
	`, group, nowStr, nowStr, limit)
	if err != nil {
		return nil, err
	}

	var out []model.Event
	for rows.Next() {
		var ev model.Event
		var prevAttempt int
		var headersJSON, payloadJSON, ts string
		if err := rows.Scan(
			&ev.Topic, &ev.Partition, &ev.Offset, &ev.ID, &ev.Key, &ev.Type,
			&ev.AgentID, &ev.SessionID, &ev.TraceID, &ev.CorrelationID,
			&prevAttempt, &headersJSON, &payloadJSON, &ts,
		); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ev.Attempt = prevAttempt + 1
		if headersJSON != "" && headersJSON != "{}" {
			_ = json.Unmarshal([]byte(headersJSON), &ev.Headers)
		}
		ev.Payload = json.RawMessage(payloadJSON)
		ev.Timestamp, _ = time.Parse(time.RFC3339Nano, ts)
		out = append(out, ev)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, ev := range out {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO in_flight (group_name, topic, partition, offset, attempt, leased_until, available_at, last_error)
			VALUES (?, ?, ?, ?, ?, ?, '', '')
			ON CONFLICT(group_name, topic, partition, offset) DO UPDATE SET
				attempt = excluded.attempt,
				leased_until = excluded.leased_until,
				available_at = ''
		`, group, ev.Topic, ev.Partition, ev.Offset, ev.Attempt, leasedUntil); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *SQLiteStore) AckGroup(ctx context.Context, group string, items []model.AckItem) error {
	if len(items) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, item := range items {
		if err := markOffsetDoneTx(ctx, tx, group, item.Topic, item.Partition, item.Offset, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) NackGroup(ctx context.Context, group string, items []model.NackItem, baseBackoff, maxBackoff time.Duration) ([]model.NackOutcome, error) {
	if len(items) == 0 {
		return []model.NackOutcome{}, nil
	}
	if baseBackoff <= 0 {
		baseBackoff = time.Second
	}
	if maxBackoff <= 0 {
		maxBackoff = 5 * time.Minute
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	outcomes := make([]model.NackOutcome, 0, len(items))

	for _, item := range items {
		var maxRetries int
		if err := tx.QueryRowContext(ctx, `SELECT max_retries FROM topics WHERE name = ?`, item.Topic).Scan(&maxRetries); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("%w: %s", model.ErrTopicNotFound, item.Topic)
			}
			return nil, err
		}

		var attempt int
		err := tx.QueryRowContext(ctx, `
			SELECT attempt FROM in_flight
			WHERE group_name = ? AND topic = ? AND partition = ? AND offset = ?
		`, group, item.Topic, item.Partition, item.Offset).Scan(&attempt)
		if errors.Is(err, sql.ErrNoRows) {
			attempt = 1
		} else if err != nil {
			return nil, err
		}

		// Total allowed attempts = initial (1) + maxRetries.
		if attempt > maxRetries {
			ev, err := getEventTx(ctx, tx, item.Topic, item.Partition, item.Offset)
			if err != nil {
				return nil, err
			}
			ev.Attempt = attempt
			raw, err := json.Marshal(ev)
			if err != nil {
				return nil, err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO dlq (group_name, topic, partition, offset, attempts, last_error, event_json, failed_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(group_name, topic, partition, offset) DO UPDATE SET
					attempts = excluded.attempts,
					last_error = excluded.last_error,
					event_json = excluded.event_json,
					failed_at = excluded.failed_at
			`, group, item.Topic, item.Partition, item.Offset, attempt, item.Error, string(raw), nowStr); err != nil {
				return nil, err
			}
			if err := markOffsetDoneTx(ctx, tx, group, item.Topic, item.Partition, item.Offset, nowStr); err != nil {
				return nil, err
			}
			outcomes = append(outcomes, model.NackOutcome{
				Topic:     item.Topic,
				Partition: item.Partition,
				Offset:    item.Offset,
				Attempt:   attempt,
				Status:    "dlq",
			})
			continue
		}

		delay := computeBackoff(attempt, baseBackoff, maxBackoff)
		if item.Delay != "" {
			d, err := time.ParseDuration(item.Delay)
			if err != nil || d < 0 {
				return nil, fmt.Errorf("%w: invalid retry delay %q", model.ErrInvalidEvent, item.Delay)
			}
			delay = d
		}
		nextAt := now.Add(delay)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO in_flight (group_name, topic, partition, offset, attempt, leased_until, available_at, last_error)
			VALUES (?, ?, ?, ?, ?, '', ?, ?)
			ON CONFLICT(group_name, topic, partition, offset) DO UPDATE SET
				attempt = excluded.attempt,
				leased_until = '',
				available_at = excluded.available_at,
				last_error = excluded.last_error
		`, group, item.Topic, item.Partition, item.Offset, attempt, nextAt.Format(time.RFC3339Nano), item.Error); err != nil {
			return nil, err
		}
		outcomes = append(outcomes, model.NackOutcome{
			Topic:     item.Topic,
			Partition: item.Partition,
			Offset:    item.Offset,
			Attempt:   attempt,
			Status:    "retry",
			NextAt:    nextAt,
		})
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (s *SQLiteStore) ListDLQ(ctx context.Context, topic, group string, limit int) ([]model.DLQEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	var rows *sql.Rows
	var err error
	if group != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
			FROM dlq WHERE topic = ? AND group_name = ?
			ORDER BY failed_at ASC, partition ASC, offset ASC
			LIMIT ?
		`, topic, group, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
			FROM dlq WHERE topic = ?
			ORDER BY failed_at ASC, partition ASC, offset ASC
			LIMIT ?
		`, topic, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.DLQEntry
	for rows.Next() {
		var e model.DLQEntry
		var raw, failedAt string
		if err := rows.Scan(&e.Group, &e.Topic, &e.Partition, &e.Offset, &e.Attempts, &e.LastError, &raw, &failedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(raw), &e.Event)
		e.FailedAt, _ = time.Parse(time.RFC3339Nano, failedAt)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) TakeDLQForReplay(ctx context.Context, topic string, req model.DLQReplayRequest) ([]model.DLQEntry, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var entries []model.DLQEntry
	if len(req.Offsets) > 0 {
		for _, off := range req.Offsets {
			var e model.DLQEntry
			var raw, failedAt string
			var err error
			if req.Group != "" {
				err = tx.QueryRowContext(ctx, `
					SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
					FROM dlq WHERE topic = ? AND group_name = ? AND partition = ? AND offset = ?
				`, topic, req.Group, off.Partition, off.Offset).Scan(
					&e.Group, &e.Topic, &e.Partition, &e.Offset, &e.Attempts, &e.LastError, &raw, &failedAt,
				)
			} else {
				err = tx.QueryRowContext(ctx, `
					SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
					FROM dlq WHERE topic = ? AND partition = ? AND offset = ?
					LIMIT 1
				`, topic, off.Partition, off.Offset).Scan(
					&e.Group, &e.Topic, &e.Partition, &e.Offset, &e.Attempts, &e.LastError, &raw, &failedAt,
				)
			}
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, err
			}
			_ = json.Unmarshal([]byte(raw), &e.Event)
			e.FailedAt, _ = time.Parse(time.RFC3339Nano, failedAt)
			entries = append(entries, e)
		}
	} else {
		var rows *sql.Rows
		if req.Group != "" {
			rows, err = tx.QueryContext(ctx, `
				SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
				FROM dlq WHERE topic = ? AND group_name = ?
				ORDER BY failed_at ASC, partition ASC, offset ASC
			`, topic, req.Group)
		} else {
			rows, err = tx.QueryContext(ctx, `
				SELECT group_name, topic, partition, offset, attempts, last_error, event_json, failed_at
				FROM dlq WHERE topic = ?
				ORDER BY failed_at ASC, partition ASC, offset ASC
			`, topic)
		}
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var e model.DLQEntry
			var raw, failedAt string
			if err := rows.Scan(&e.Group, &e.Topic, &e.Partition, &e.Offset, &e.Attempts, &e.LastError, &raw, &failedAt); err != nil {
				_ = rows.Close()
				return nil, err
			}
			_ = json.Unmarshal([]byte(raw), &e.Event)
			e.FailedAt, _ = time.Parse(time.RFC3339Nano, failedAt)
			entries = append(entries, e)
		}
		_ = rows.Close()
	}

	for _, e := range entries {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM dlq WHERE group_name = ? AND topic = ? AND partition = ? AND offset = ?
		`, e.Group, e.Topic, e.Partition, e.Offset); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return entries, nil
}

func markOffsetDoneTx(ctx context.Context, tx *sql.Tx, group, topic string, partition int, offset int64, now string) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM in_flight WHERE group_name = ? AND topic = ? AND partition = ? AND offset = ?
	`, group, topic, partition, offset); err != nil {
		return err
	}

	var curNext int64
	err := tx.QueryRowContext(ctx, `
		SELECT next_offset FROM group_offsets WHERE group_name = ? AND topic = ? AND partition = ?
	`, group, topic, partition).Scan(&curNext)
	if errors.Is(err, sql.ErrNoRows) {
		curNext = 0
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO group_offsets (group_name, topic, partition, next_offset, updated_at)
			VALUES (?, ?, ?, 0, ?)
		`, group, topic, partition, now); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	if offset < curNext {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO group_acked (group_name, topic, partition, offset)
		VALUES (?, ?, ?, ?)
	`, group, topic, partition, offset); err != nil {
		return err
	}

	// Advance next_offset across contiguous acked offsets.
	next := curNext
	for {
		var exists int
		err := tx.QueryRowContext(ctx, `
			SELECT 1 FROM group_acked WHERE group_name = ? AND topic = ? AND partition = ? AND offset = ?
		`, group, topic, partition, next).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		next++
	}

	if next > curNext {
		if _, err := tx.ExecContext(ctx, `
			UPDATE group_offsets SET next_offset = ?, updated_at = ?
			WHERE group_name = ? AND topic = ? AND partition = ?
		`, next, now, group, topic, partition); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM group_acked
			WHERE group_name = ? AND topic = ? AND partition = ? AND offset < ?
		`, group, topic, partition, next); err != nil {
			return err
		}
	}
	return nil
}

func getEventTx(ctx context.Context, tx *sql.Tx, topic string, partition int, offset int64) (model.Event, error) {
	var ev model.Event
	var headersJSON, payloadJSON, ts string
	err := tx.QueryRowContext(ctx, `
		SELECT topic, partition, offset, id, key, type,
		       agent_id, session_id, trace_id, correlation_id,
		       attempt, headers_json, payload_json, timestamp
		FROM events WHERE topic = ? AND partition = ? AND offset = ?
	`, topic, partition, offset).Scan(
		&ev.Topic, &ev.Partition, &ev.Offset, &ev.ID, &ev.Key, &ev.Type,
		&ev.AgentID, &ev.SessionID, &ev.TraceID, &ev.CorrelationID,
		&ev.Attempt, &headersJSON, &payloadJSON, &ts,
	)
	if err != nil {
		return model.Event{}, err
	}
	if headersJSON != "" && headersJSON != "{}" {
		_ = json.Unmarshal([]byte(headersJSON), &ev.Headers)
	}
	ev.Payload = json.RawMessage(payloadJSON)
	ev.Timestamp, _ = time.Parse(time.RFC3339Nano, ts)
	return ev, nil
}

func computeBackoff(attempt int, base, max time.Duration) time.Duration {
	if attempt <= 1 {
		if base > max {
			return max
		}
		return base
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= max/2 {
			return max
		}
		d *= 2
	}
	if d > max {
		return max
	}
	return d
}

func (s *SQLiteStore) GetGroupOffsets(ctx context.Context, group string) ([]model.GroupOffset, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT go.group_name, go.topic, go.partition, go.next_offset, ps.next_offset, go.updated_at
		FROM group_offsets go
		INNER JOIN partition_state ps
		  ON ps.topic = go.topic AND ps.partition = go.partition
		WHERE go.group_name = ?
		ORDER BY go.topic ASC, go.partition ASC
	`, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.GroupOffset
	for rows.Next() {
		var o model.GroupOffset
		var updatedAt string
		if err := rows.Scan(&o.Group, &o.Topic, &o.Partition, &o.NextOffset, &o.HighWater, &updatedAt); err != nil {
			return nil, err
		}
		if o.HighWater > o.NextOffset {
			o.Lag = o.HighWater - o.NextOffset
		}
		o.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedAt)
		out = append(out, o)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) ResetGroupOffset(ctx context.Context, group string, req model.ResetOffsetRequest) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var partitions []int
	if req.Partition != nil {
		partitions = []int{*req.Partition}
	} else {
		rows, err := tx.QueryContext(ctx, `
			SELECT partition FROM partition_state WHERE topic = ? ORDER BY partition ASC
		`, req.Topic)
		if err != nil {
			return err
		}
		for rows.Next() {
			var p int
			if err := rows.Scan(&p); err != nil {
				_ = rows.Close()
				return err
			}
			partitions = append(partitions, p)
		}
		_ = rows.Close()
		if len(partitions) == 0 {
			return model.ErrTopicNotFound
		}
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, p := range partitions {
		var target int64
		switch {
		case req.Offset != nil:
			target = *req.Offset
		case req.Position == "latest":
			if err := tx.QueryRowContext(ctx, `
				SELECT next_offset FROM partition_state WHERE topic = ? AND partition = ?
			`, req.Topic, p).Scan(&target); err != nil {
				return err
			}
		default: // "earliest"
			target = 0
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO group_offsets (group_name, topic, partition, next_offset, updated_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(group_name, topic, partition) DO UPDATE SET
				next_offset = excluded.next_offset,
				updated_at = excluded.updated_at
		`, group, req.Topic, p, target, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM in_flight WHERE group_name = ? AND topic = ? AND partition = ?
		`, group, req.Topic, p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM group_acked WHERE group_name = ? AND topic = ? AND partition = ?
		`, group, req.Topic, p); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *SQLiteStore) GetCompact(ctx context.Context, topic, key string) (model.Event, error) {
	var raw string
	err := s.db.QueryRowContext(ctx, `
		SELECT event_json FROM compact_kv WHERE topic = ? AND key = ?
	`, topic, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Event{}, model.ErrKeyNotFound
	}
	if err != nil {
		return model.Event{}, err
	}
	var ev model.Event
	if err := json.Unmarshal([]byte(raw), &ev); err != nil {
		return model.Event{}, err
	}
	return ev, nil
}

func (s *SQLiteStore) QueryEvents(ctx context.Context, q model.EventQuery) ([]model.Event, error) {
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	var clauses []string
	var args []any
	if q.Topic != "" {
		clauses = append(clauses, "topic = ?")
		args = append(args, q.Topic)
	}
	if q.TraceID != "" {
		clauses = append(clauses, "trace_id = ?")
		args = append(args, q.TraceID)
	}
	if q.SessionID != "" {
		clauses = append(clauses, "session_id = ?")
		args = append(args, q.SessionID)
	}

	query := `
		SELECT topic, partition, offset, id, key, type,
		       agent_id, session_id, trace_id, correlation_id,
		       attempt, headers_json, payload_json, timestamp
		FROM events`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY timestamp ASC, topic ASC, partition ASC, offset ASC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.Event
	for rows.Next() {
		var ev model.Event
		var headersJSON, payloadJSON, ts string
		if err := rows.Scan(
			&ev.Topic, &ev.Partition, &ev.Offset, &ev.ID, &ev.Key, &ev.Type,
			&ev.AgentID, &ev.SessionID, &ev.TraceID, &ev.CorrelationID,
			&ev.Attempt, &headersJSON, &payloadJSON, &ts,
		); err != nil {
			return nil, err
		}
		if headersJSON != "" && headersJSON != "{}" {
			_ = json.Unmarshal([]byte(headersJSON), &ev.Headers)
		}
		ev.Payload = json.RawMessage(payloadJSON)
		ev.Timestamp, _ = time.Parse(time.RFC3339Nano, ts)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func isUniqueConstraint(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "PRIMARY KEY constraint failed")
}
