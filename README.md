# lightedm

A lightweight, single-node, **agent-native event broker** written in Go — inspired by Apache Kafka's **Admin / Producer / Consumer** mental model (topics, partitions, consumer groups, offsets, compaction, replay), without the JVM, KRaft, or distributed cluster overhead.

Built for multi-agent systems where LLM calls are slow, tool calls fail or hit rate limits, and replayable event logs make debugging non-deterministic behavior straightforward.

## Features

- **Single Go binary, zero external dependencies** — backed by pure-Go SQLite (`modernc.org/sqlite`) in WAL mode (no CGO required).
- **Kafka-shaped HTTP/JSON + SSE APIs** — works cleanly from Go, Python, TypeScript, curl, or any agent framework.
- **Agent-native event envelope** — first-class `id`, `key`, `type`, `agent_id`, `session_id`, `trace_id`, `correlation_id`, `attempt`, `headers`, `payload`, `timestamp`.
- **Idempotent produce** — duplicate `(topic, id)` returns the existing offset with `duplicate: true`.
- **Compacted "Blackboard" topics** — `mode: "compact"` maintains latest state per `key` for shared agent memory.
- **Resilient consumption** — visibility timeouts (in-flight leases), out-of-order safe acks, `nack` with exponential backoff retries (or explicit `delay`), and Dead-Letter Queue (DLQ) inspection & replay.
- **Instant wakeup** — long-poll (`?wait=`) and Server-Sent Events (`GET /v1/groups/{group}/stream`).

## Quickstart

```bash
go run ./cmd/lightedm serve -addr :8080 -db lightedm.db
```

CLI subcommands:

```bash
lightedm topic create -name tasks.research -partitions 2 -mode log
lightedm produce -topic tasks.research -key sess-1 -payload '{"query":"event-driven agents"}'
lightedm tail -group workers -topics tasks.research -ack
lightedm group lag -group workers
lightedm group reset -group workers -topic tasks.research -position earliest
lightedm replay -topic tasks.research -group workers -list
lightedm replay -topic tasks.research -group workers
lightedm mcp -db lightedm.db            # stdio MCP server (embedded mode)
lightedm mcp -url http://localhost:8080 # stdio MCP server (remote mode)
```

Web dashboard (zero external dependencies): open `http://localhost:8080/ui` while `lightedm serve` is running.

Go SDK (`pkg/client`):

```go
// Connect to a running server, or run in-process with zero TCP ports:
c, err := client.NewEmbedded("lightedm.db") // or client.New("http://localhost:8080")
defer c.Close()
```

Run tests:

```bash
go vet ./... && go test -v ./...
```

## Example Flow (`curl`)

```bash
# 1. Create a topic (mode: log | compact)
curl -X POST http://localhost:8080/v1/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"tasks.research","partitions":2,"mode":"log","max_retries":3}'

# 2. Produce an event (idempotent on id)
curl -X POST http://localhost:8080/v1/topics/tasks.research/events \
  -H 'Content-Type: application/json' \
  -d '{
    "id": "evt-001",
    "key": "session-42",
    "type": "task.requested",
    "agent_id": "orchestrator",
    "session_id": "session-42",
    "trace_id": "tr-1",
    "payload": {"query": "event-driven agents"}
  }'

# 3. Subscribe a consumer group
curl -X POST http://localhost:8080/v1/groups/workers/subscribe \
  -H 'Content-Type: application/json' \
  -d '{"topics":["tasks.research"]}'

# 4. Poll (or stream via SSE at /v1/groups/workers/stream)
curl 'http://localhost:8080/v1/groups/workers/poll?limit=10&wait=5s&visibility=30s'

# 5. Ack or Nack
curl -X POST http://localhost:8080/v1/groups/workers/ack \
  -H 'Content-Type: application/json' \
  -d '{"acks":[{"topic":"tasks.research","partition":0,"offset":0}]}'

curl -X POST http://localhost:8080/v1/groups/workers/nack \
  -H 'Content-Type: application/json' \
  -d '{"nacks":[{"topic":"tasks.research","partition":0,"offset":0,"error":"429 rate limit","delay":"5s"}]}'
```

## API Overview

| Area | Method & Path | Description |
| :--- | :--- | :--- |
| Health | `GET /healthz` | Liveness check |
| Admin | `POST /v1/topics` | Create a topic (`log` or `compact`) |
| Admin | `GET /v1/topics` | List all topics |
| Admin | `GET /v1/topics/{name}` | Get topic metadata |
| Admin | `DELETE /v1/topics/{name}` | Delete topic and associated state |
| Admin | `GET /v1/groups` | List consumer groups |
| Admin | `GET /v1/groups/{group}/lag` | Per-partition offset, high water, and lag |
| Admin | `POST /v1/groups/{group}/reset` | Reset offsets (`earliest`, `latest`, or explicit `offset`) |
| Producer | `POST /v1/topics/{name}/events` | Append a single event or `{"events":[...]}` batch |
| Consumer | `POST /v1/groups/{group}/subscribe` | Subscribe group to topics |
| Consumer | `GET /v1/groups/{group}/poll` | Pull events (`limit`, `wait`, `visibility`) |
| Consumer | `GET /v1/groups/{group}/stream` | Stream events over SSE (`limit`, `visibility`) |
| Consumer | `POST /v1/groups/{group}/ack` | Acknowledge processed offsets |
| Consumer | `POST /v1/groups/{group}/nack` | Fail an attempt (schedule retry or move to DLQ) |
| DLQ | `GET /v1/topics/{name}/dlq` | Inspect dead-letter entries (`group`, `limit`) |
| DLQ | `POST /v1/topics/{name}/dlq/replay` | Re-enqueue dead-letter entries back onto the topic |
| Blackboard | `GET /v1/topics/{name}/compact/{key}` | Read latest compacted event for `key` |
| Observability | `GET /v1/events` | Query events by `topic`, `trace_id`, `session_id`, `limit` |
| Web UI | `GET /ui` | Embedded dashboard (topics, produce, subscribe/poll/stream, ack/nack, lag, trace query, DLQ) |

## Roadmap

- **Phase 1 (Done):** Core models, SQLite WAL store, Admin/Producer/Consumer HTTP + SSE APIs, compacted blackboard topics, offset replay.
- **Phase 2 (Done):** Visibility timeout leases, out-of-order safe acks, `nack` with exponential backoff, DLQ inspection & replay.
- **Phase 3 (Done):** `pkg/client` Go SDK (remote HTTP/SSE + embedded in-process mode), CLI subcommands (`serve`, `topic`, `produce`, `tail`, `group`, `replay`), and retry wakeup timers in `broker`.
- **Phase 4 (Done):** Built-in stdio MCP server adapter (`lightedm mcp`), `GET /v1/events` query endpoint (`trace_id`, `session_id`, `topic`), and minimal embedded web UI (`GET /ui`).

See [ARCHITECTURE.md](ARCHITECTURE.md) for internals and [AGENTS.md](AGENTS.md) if you are an AI agent continuing development.
