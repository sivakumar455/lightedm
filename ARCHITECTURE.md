# Architecture

`lightedm` is a single-node, persistent, Kafka-inspired event broker designed specifically for AI agent workloads. It trades multi-node distributed consensus and the Kafka binary wire protocol for operational simplicity (one Go binary + one SQLite WAL file) and agent-native reliability semantics.

## High-Level Design

```mermaid
flowchart LR
    P["Producer Agent"] --> API["internal/api HTTP and SSE"]
    C["Consumer Agent"] --> API
    A["Admin CLI and MCP"] --> API
    API --> B["internal/broker"]
    B --> S["internal/store"]
    S --> DB[("SQLite WAL")]
```

### Package Layout

```text
lightedm/
├── cmd/lightedm/main.go          # Server, CLI, and MCP stdio entrypoint
├── pkg/client/
│   ├── client.go                 # Public Go SDK (remote HTTP/SSE + NewEmbedded in-process)
│   └── client_test.go            # Embedded client, SSE stream, and retry wakeup tests
├── internal/
│   ├── mcp/
│   │   ├── server.go             # JSON-RPC 2.0 MCP stdio server adapter (13 agent tools)
│   │   └── server_test.go        # End-to-end stdio MCP tests
│   ├── ui/
│   │   ├── handler.go            # Embedded HTTP handler serving GET /ui
│   │   └── index.html            # Zero-dependency dashboard (topics, lag, trace, DLQ)
│   ├── model/types.go            # Shared DTOs, Event envelope, sentinel errors
│   ├── store/
│   │   ├── store.go              # Storage interface (swappable backend)
│   │   └── sqlite.go             # SQLite WAL implementation & schema
│   ├── broker/broker.go          # Admin/Producer/Consumer coordination, partitioning, watchers
│   └── api/
│       ├── server.go             # Go 1.22+ ServeMux HTTP/JSON + SSE handlers
│       └── server_test.go        # End-to-end handler tests (no port binding required)
├── go.mod
├── README.md
├── ARCHITECTURE.md
└── AGENTS.md
```

## Event Delivery Lifecycle

Unlike classic Kafka consumers that rely on auto-committed offsets, LLM/tool-calling agents frequently run for seconds to minutes, fail transiently (429/timeouts), and process concurrently.

```mermaid
stateDiagram-v2
    [*] --> Pending : Produce
    Pending --> InFlight : Poll or SSE lease
    InFlight --> Acked : Ack advances offset
    InFlight --> Pending : Lease expired
    InFlight --> RetryWait : Nack with retry
    RetryWait --> InFlight : Backoff elapsed
    InFlight --> DLQ : Nack max retries exceeded
    DLQ --> Pending : DLQ Replay
    Acked --> [*]
```

## Key Invariants

1. **Idempotent Produce:** `events` enforces `UNIQUE (topic, id)`. Re-publishing the same `(topic, id)` returns the existing `(partition, offset)` with `duplicate: true` and does not wake watchers.
2. **Monotonic Partition Offsets:** `partition_state.next_offset` assigns strictly increasing offsets per `(topic, partition)` inside a transaction.
3. **Partition Routing:** Events with a non-empty `key` are routed via FNV-1a hash modulo `partitions` (preserving per-session/per-key ordering). Keyless events round-robin across partitions.
4. **Out-of-Order Safe Acks:** `group_offsets.next_offset` only advances across *contiguous* acknowledged offsets. Out-of-order acks above `next_offset` are temporarily held in `group_acked` and pruned as soon as the gap closes. This prevents concurrent workers from skipping unacked events.
5. **Visibility Leases & Retries:** `PollGroup` skips any event present in `group_acked` or in `in_flight` where `leased_until > now` or `available_at > now`. Each delivery increments `in_flight.attempt`.
6. **Retry Policy & DLQ:** Topic `max_retries` (default `3`) defines retries after the initial attempt (`total attempts = 1 + max_retries`). `Nack` schedules exponential backoff (`base=1s`, capped at `5m`) unless an explicit `delay` is supplied. Exceeding `max_retries` copies the event into `dlq` and marks the offset done so the partition is never head-of-line blocked.
7. **Compacted Blackboard Mode:** Topics with `mode: "compact"` keep the append-only log in `events` *and* upsert the latest event per `key` into `compact_kv` in the same transaction for O(1) reads.
8. **Single Writer Connection:** SQLite runs with `SetMaxOpenConns(1)`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA busy_timeout = 5000`, and `PRAGMA foreign_keys = ON`.

## SQLite Schema Summary

| Table | Primary Key | Purpose |
| :--- | :--- | :--- |
| `topics` | `(name)` | Topic metadata (`partitions`, `mode`, `max_retries`) |
| `partition_state` | `(topic, partition)` | Next monotonic offset counter |
| `events` | `(topic, partition, offset)` | Immutable event log (`UNIQUE (topic, id)`) |
| `compact_kv` | `(topic, key)` | Latest event JSON for `compact` topics |
| `group_subscriptions` | `(group_name, topic)` | Consumer group topic subscriptions |
| `group_offsets` | `(group_name, topic, partition)` | Contiguous high-water ack cursor |
| `group_acked` | `(group_name, topic, partition, offset)` | Temporary out-of-order acks above `next_offset` |
| `in_flight` | `(group_name, topic, partition, offset)` | Active leases, attempt counts, retry `available_at`, `last_error` |
| `dlq` | `(group_name, topic, partition, offset)` | Exhausted events awaiting inspection/replay |

## Intentional Non-Goals (For Now)

- **No clustering / Raft replication:** Designed as a single-node local or sidecar broker for agent workflows.
- **No Kafka binary wire protocol:** Uses HTTP/JSON + SSE so any language or agent runtime can talk to it cleanly.
- **No separate background retry daemon:** Retry eligibility (`available_at <= now`) is checked on poll/stream, and `broker.scheduleNotify` arms a lightweight `time.AfterFunc` timer for each delayed `nack` so idle long-poll/SSE consumers wake up right when the retry matures (pending timers are stopped on `Broker.Close`).
