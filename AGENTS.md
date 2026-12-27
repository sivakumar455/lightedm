# AGENTS.md

Instructions for AI coding agents working on `github.com/sivakumar455/lightedm`.

## Project Goal

Build a lightweight, single-node, **agent-native event broker** in Go using Kafka concepts (topics, partitions, consumer groups, offsets, compaction, replay) over **HTTP/JSON + SSE** backed by **SQLite (WAL mode)**. Do not implement distributed consensus/clustering or the Kafka binary wire protocol unless explicitly requested.

## Environment & Commands

- Go module: `github.com/sivakumar455/lightedm` (Go `1.25.5`)
- SQLite driver: `modernc.org/sqlite` (pure Go, no CGO)
- Build: `go build ./...`
- Vet & Test: `go vet ./... && go test -v ./...`
- Run locally: `go run ./cmd/lightedm -addr :8080 -db lightedm.db`

### Testing Convention (Sandbox-Friendly)

In `internal/api/server_test.go`, tests call `http.Handler.ServeHTTP` directly using `httptest.NewRecorder()` (and an `io.Pipe`-backed `http.ResponseWriter` for SSE) instead of `httptest.NewServer()`. Keep this pattern so tests do not require loopback port binding permissions.

## Code Conventions & Invariants

- **Keep layers thin and decoupled:**
  - `internal/model` — pure structs & sentinel errors (no DB/HTTP imports)
  - `internal/store` — `Store` interface + SQLite implementation
  - `internal/broker` — orchestration, validation, partitioning, watcher hub
  - `internal/api` — HTTP routing, JSON/SSE encoding, domain error → HTTP status mapping
- **Never skip unacked offsets:** Always go through `markOffsetDoneTx` when acknowledging or dead-lettering an offset so `group_offsets.next_offset` advances contiguously.
- **Transactional writes:** Keep offset assignment, event insert, and `compact_kv` upsert inside a single SQLite transaction.
- **Single SQLite connection:** Do not raise `db.SetMaxOpenConns(1)` in `OpenSQLite` without verifying writer contention behavior.
- **No silent errors:** Map domain errors in `writeDomainError` (`ErrTopicNotFound` / `ErrGroupNotFound` / `ErrKeyNotFound` → `404`, `ErrTopicExists` → `409`, `ErrInvalidTopic` / `ErrInvalidEvent` → `400`).

## Phase Status

- **Phase 1 — Done:** Core models, SQLite WAL store, Admin/Producer/Consumer HTTP + SSE APIs, compacted blackboard reads, offset reset/replay.
- **Phase 2 — Done:** Visibility timeout leases (`in_flight`), out-of-order safe acks (`group_acked`), `nack` with exponential backoff or explicit `delay`, DLQ (`GET /v1/topics/{name}/dlq`, `POST /v1/topics/{name}/dlq/replay`).
- **Phase 3 — Done:** `pkg/client` Go SDK (remote HTTP/SSE + `NewEmbedded` in-process mode), CLI subcommands in `cmd/lightedm` (`serve`, `topic`, `produce`, `tail`, `group`, `replay`), and `broker.scheduleNotify` retry wakeup timers for delayed `nack` retries.
- **Phase 4 — Done:** Built-in stdio MCP server adapter (`internal/mcp`, `lightedm mcp`), trace/session query API (`GET /v1/events`), and minimal embedded web UI (`internal/ui`, `GET /ui`).
