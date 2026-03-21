# SlackMQ — Implementation Design

**Date:** 2026-03-21
**Status:** Approved
**Source Spec:** [`protocol-spec.md`](protocol-spec.md) (v0.1.0-draft)

---

## 1. Scope

Build the full SlackMQ system as described in `slackmq-spec.md`, with the following inclusions and exclusions:

**In scope:**
- Protocol package (reactions, metadata, channel ref parsing)
- State store (SQLite via `modernc.org/sqlite`, migrations, Store interface)
- Broker core (fan-out, ACK tracking, redelivery, DLQ routing, event bus)
- Go SDK (Publisher + Consumer)
- Python SDK (Publisher + Consumer)
- Full control plane (slash commands, modals, App Home, dashboard, notifications, digests, bookmarks)
- Prometheus metrics
- Fake Slack test server + comprehensive test suite
- Web dashboard with SSE real-time activity feed, topology view, and pause/resume controls
- Config, Dockerfile, Makefile, examples

**Out of scope:**
- Workflow Builder integration (spec section 9.12)
- Future considerations (spec section 13)

**Additions beyond the source spec:**
- `:lock:` reaction added to the emoji protocol (broker-confirmed claims)
- Delivery guarantee promoted: shared-token topology provides exactly-once; separate-token topology retains at-least-once (source spec section 8.1 describes only at-least-once)
- `claimed_by` column and `locked`/`redelivered` status values added to `delivery_log` schema to support the `:lock:` protocol
- `internal/fakeslack/` package — fake Slack test server (test infrastructure, not in source spec project structure)
- `pkg/web/` package — web dashboard with SSE (not in source spec project structure)

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────┐
│                    Slack (Socket Mode)                │
│  ┌──────────┐  ┌──────────┐  ┌───────────────────┐  │
│  │ Messages  │  │Reactions │  │ Slash Cmds/Modals │  │
│  └────┬─────┘  └────┬─────┘  └────────┬──────────┘  │
└───────┼──────────────┼─────────────────┼─────────────┘
        │              │                 │
┌───────▼──────────────▼─────────────────▼─────────────┐
│                   smqbroker                            │
│  ┌─────────────────────────────────────────────────┐  │
│  │              Broker Core                         │  │
│  │  ┌────────┐ ┌────────┐ ┌──────────┐ ┌────────┐ │  │
│  │  │Fan-out │ │Tracker │ │Redelivery│ │  DLQ   │ │  │
│  │  └───┬────┘ └───┬────┘ └────┬─────┘ └───┬────┘ │  │
│  │      └──────────┴───────────┴────────────┘      │  │
│  │                     │ emit                       │  │
│  │              ┌──────▼──────┐                     │  │
│  │              │  Event Bus  │                     │  │
│  │              └──────┬──────┘                     │  │
│  │     ┌───────┬───────┼───────┬──────────┐        │  │
│  │     ▼       ▼       ▼       ▼          ▼        │  │
│  │  Metrics  SSE   Notifier  Digest   Delivery     │  │
│  │  (Prom)  (Web)  (Slack)   (Slack)    Log        │  │
│  └─────────────────────────────────────────────────┘  │
│  ┌──────────┐  ┌───────────┐  ┌──────────────────┐   │
│  │  SQLite  │  │ HTTP :9090│  │  Control Plane   │   │
│  │  (state) │  │ /metrics  │  │  (cmds, modals,  │   │
│  │          │  │ /events   │  │   App Home)      │   │
│  │          │  │ /  (UI)   │  │                  │   │
│  └──────────┘  └───────────┘  └──────────────────┘   │
└───────────────────────────────────────────────────────┘
```

The broker connects to Slack via Socket Mode (WebSocket). All Slack interactions (messages, reactions, slash commands, modals) arrive over this connection — no public HTTP endpoint needed for Slack.

The broker runs a single HTTP server on port 9090 serving:
- Prometheus metrics (`GET /metrics`)
- SSE event stream (`GET /events`)
- REST API for topology and controls (`GET /api/topology`, `GET /api/stats`, `POST /api/queues/{id}/pause`, `POST /api/queues/{id}/resume`)
- Static web dashboard (`GET /`)

The central **event bus** decouples broker actions from their observers. Every significant action emits a typed event. Subscribers (metrics, SSE, notifications, digest) react independently.

---

## 3. Emoji Protocol & Delivery Lifecycle

### 3.1 Reaction Definitions

| Emoji | Code | Meaning | Added By |
|---|---|---|---|
| `:package:` | `package` | Delivered to queue | Broker |
| `:eyes:` | `eyes` | Claim attempted | Consumer |
| `:lock:` | `lock` | Claim confirmed | Broker |
| `:thumbsup:` | `+1` | ACK — successfully processed | Consumer |
| `:thumbsdown:` | `-1` | NACK — processing failed | Consumer |
| `:arrows_counterclockwise:` | `arrows_counterclockwise` | Redelivered (marks old copy) | Broker |
| `:skull:` | `skull` | Dead-lettered | Broker |

### 3.2 Happy Path

```
Publisher posts to #topic
  → Broker copies to #queue, adds :package:
    → Consumer adds :eyes:
      → Broker confirms with :lock:
        → Consumer processes, adds :thumbsup:
```

### 3.3 Delivery Guarantees via Token Topology

The same protocol supports two delivery guarantees depending on deployment:

**Exactly-once (shared bot token):**

All consumer instances share a single Slack bot token. `reactions.add("eyes")` is atomic per user — only one consumer succeeds, others get `already_reacted` and back off. Broker confirms with `:lock:`.

```
Consumer A adds :eyes:        → succeeds → waits for :lock: → processes
Consumer B adds :eyes:        → already_reacted → backs off
Broker sees :eyes:            → adds :lock:
```

**At-least-once (separate bot tokens):**

Each consumer instance has its own Slack app/token. Multiple consumers can each add `:eyes:` (different Slack users). Broker picks the winner (first `reaction_added` event by timestamp), adds `:lock:`, and posts a thread reply identifying the winner: `{"smq_lock": "U0CONSUMER_A", "locked_at": "..."}`. Losers check this and back off, removing their `:eyes:`. Consumers must be idempotent.

```
Consumer A (token A) adds :eyes:  → succeeds
Consumer B (token B) adds :eyes:  → succeeds (different user)
Broker sees first :eyes: event    → adds :lock:, posts lock thread reply
Consumer A sees :lock:            → processes
Consumer B sees :lock:            → checks thread, not winner → backs off
```

### 3.4 Lock Thread Reply (At-Least-Once Only)

In the separate-token topology, the broker posts a **distinct thread reply** on the queue message when confirming a lock. This is separate from the `smq_meta` thread reply (which contains source channel, source ts, and attempt number).

```json
{
  "smq_lock": true,
  "winner": "U0CONSUMER_A",
  "locked_at": "2026-03-21T10:00:06Z"
}
```

Consumer SDKs in the at-least-once topology detect the lock reply by scanning thread replies for `"smq_lock": true` and checking the `winner` field against their own Slack user ID. If they are not the winner, they remove their `:eyes:` reaction and skip the message.

In the shared-token topology, **no lock thread reply is posted**. The `already_reacted` error from `reactions.add("eyes")` is sufficient — losers never get past the claim step.

### 3.5 Consumer Message Eligibility

A queue message is eligible for consumption if ALL of the following are true:

1. It has a `:package:` reaction (broker delivered it)
2. It does **not** have any of: `:eyes:`, `:lock:`, `:thumbsup:`, `:thumbsdown:`, `:skull:`, `:arrows_counterclockwise:`

The consumer SDK filters on these criteria when polling `conversations.history`. After filtering, the consumer attempts to add `:eyes:`. If successful, it waits for the broker to add `:lock:` before invoking the handler.

### 3.6 Reaction Removal

The broker subscribes to `reaction_removed` events. If a consumer removes `:eyes:` before the broker has added `:lock:`, the broker treats the message as unclaimed and does not add `:lock:`. If `:eyes:` is removed after `:lock:` has been added, the broker ignores the removal — `:lock:` is authoritative. Removal of `:lock:`, `:package:`, `:thumbsup:`, or `:thumbsdown:` by non-broker users is ignored.

### 3.7 Timeouts

- **Claim timeout** (default 60s): `:package:` present, no `:eyes:` → broker adds `:arrows_counterclockwise:`, posts new copy with incremented attempt
- **Processing timeout** (default 300s): `:lock:` present, no `:thumbsup:`/`:-1:` → same redelivery flow
- **Max attempts** (default 3): exceeded → broker adds `:skull:`, routes to DLQ if configured; otherwise message stays in queue marked with `:skull:`

---

## 4. State Store

### 4.1 Technology

SQLite via `modernc.org/sqlite` (pure Go, no CGO). Single-file database. Zero operational overhead.

### 4.2 Schema

```sql
CREATE TABLE topics (
    channel_id   TEXT PRIMARY KEY,
    channel_name TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    created_by   TEXT NOT NULL
);

CREATE TABLE subscriptions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id        TEXT NOT NULL REFERENCES topics(channel_id),
    queue_id        TEXT NOT NULL,
    queue_name      TEXT NOT NULL,
    dlq_id          TEXT,
    dlq_name        TEXT,
    paused          INTEGER DEFAULT 0,
    created_at      TEXT NOT NULL,
    created_by      TEXT NOT NULL,
    UNIQUE(topic_id, queue_id)
);

CREATE TABLE delivery_log (
    source_ts       TEXT NOT NULL,
    topic_id        TEXT NOT NULL,
    queue_id        TEXT NOT NULL,
    queue_ts        TEXT NOT NULL,
    attempt         INTEGER DEFAULT 1,
    status          TEXT DEFAULT 'delivered',
    claimed_by      TEXT,
    claimed_at      TEXT,
    resolved_at     TEXT,
    created_at      TEXT NOT NULL,
    PRIMARY KEY(source_ts, topic_id, queue_id)
);
```

Valid `status` values: `delivered`, `claimed`, `locked`, `acked`, `nacked`, `deadlettered`, `redelivered`.

### 4.3 Store Interface

```go
type Store interface {
    // Topics
    AddTopic(ctx context.Context, channelID, channelName, createdBy string) error
    RemoveTopic(ctx context.Context, channelID string) error
    GetTopic(ctx context.Context, channelID string) (*Topic, error)
    ListTopics(ctx context.Context) ([]Topic, error)

    // Subscriptions
    AddSubscription(ctx context.Context, topicID, queueID, queueName, createdBy string) error
    RemoveSubscription(ctx context.Context, topicID, queueID string) error
    SetDLQ(ctx context.Context, queueID, dlqID, dlqName string) error
    SetPaused(ctx context.Context, topicID, queueID string, paused bool) error
    GetSubscriptionsForTopic(ctx context.Context, topicID string) ([]Subscription, error)
    GetSubscriptionByQueue(ctx context.Context, queueID string) (*Subscription, error)
    ListSubscriptions(ctx context.Context) ([]Subscription, error)

    // Delivery log
    RecordDelivery(ctx context.Context, d *DeliveryRecord) error
    UpdateDeliveryStatus(ctx context.Context, sourceTS, topicID, queueID, status string) error
    SetClaimed(ctx context.Context, sourceTS, topicID, queueID, claimedBy string) error
    GetDelivery(ctx context.Context, sourceTS, topicID, queueID string) (*DeliveryRecord, error)
    GetInflightDeliveries(ctx context.Context) ([]DeliveryRecord, error)
    GetDeliveryStats(ctx context.Context, queueID string) (*QueueStats, error)
    GetDailyStats(ctx context.Context, since time.Time) ([]TopicStats, error)
}
```

### 4.4 Schema Extensions

The schema extends the source spec's `delivery_log` table with:
- `claimed_by TEXT` — Slack user ID of the consumer that holds the lock. Set at `:eyes:` time in shared-token topology, or at `:lock:` time (winner determination) in separate-token topology.
- `locked` status value — set when the broker confirms a claim with `:lock:`
- `redelivered` status value — set when a message is redelivered after timeout

### 4.5 Store Method Semantics

- `SetClaimed()` — called when the broker sees `:eyes:` and is about to add `:lock:`. Sets `status = 'locked'`, `claimed_by`, and `claimed_at` in a single operation. In the shared-token case, `claimed_by` is the bot user ID. In the separate-token case, it is the winning consumer's user ID.
- `UpdateDeliveryStatus()` — handles all other status transitions (`delivered` → `claimed`, `locked` → `acked`/`nacked`, etc.)

---

## 5. Broker Startup & Recovery

### 5.1 Startup Sequence

1. Open SQLite database. Run migrations if schema is outdated.
2. Load all topics and subscriptions into an in-memory map.
3. Verify the bot is a member of all registered channels via `conversations.info`. Log warnings for inaccessible channels.
4. For each active subscription, scan recent queue channel messages for in-flight deliveries (`:package:` present, no terminal reaction). Reconcile against `delivery_log` — update any stale records.
5. Resume timeout tracking for in-flight deliveries (re-arm claim and processing timers based on `created_at`/`claimed_at` timestamps).
6. Start watching topic channels for new messages via Socket Mode.
7. Start the HTTP server (metrics, SSE, web dashboard).
8. Post a startup notification to the control channel.

### 5.2 Crash Recovery

The SQLite database survives restarts — topology is preserved. In-flight deliveries are reconciled against actual Slack reactions on startup (step 4). The worst case is a brief window where timeouts aren't tracked; the broker catches up on restart by computing elapsed time against stored timestamps.

### 5.3 Graceful Shutdown

On SIGTERM/SIGINT:
1. Stop accepting new Socket Mode events.
2. Post a shutdown notification to the control channel with in-flight delivery count.
3. Close the HTTP server.
4. Close the SQLite database.

---

## 6. Event Bus

In-memory typed pub/sub within the broker process.

```go
type EventType string

const (
    EventPublished       EventType = "published"
    EventDelivered       EventType = "delivered"
    EventClaimed         EventType = "claimed"
    EventLocked          EventType = "locked"
    EventAcked           EventType = "acked"
    EventNacked          EventType = "nacked"
    EventRedelivered     EventType = "redelivered"
    EventDeadLettered    EventType = "dead_lettered"
    EventTopologyChanged EventType = "topology_changed"
)

type Event struct {
    Type         EventType
    Timestamp    time.Time
    TopicChannel string
    QueueChannel string
    MessageTS    string
    Detail       any
}

type Bus interface {
    Publish(event Event)
    Subscribe(name string) <-chan Event
    Unsubscribe(name string)
}
```

Each subscriber gets a buffered channel. Subscribers: Prometheus metrics, SSE broadcaster, control channel notifier, digest aggregator.

---

## 7. Fake Slack Test Server

A lightweight HTTP server (`internal/fakeslack/`) implementing the Slack Web API subset we use. Maintains in-memory state and simulates Socket Mode events.

### 7.1 Endpoints

| Slack API Method | Fake Behavior |
|---|---|
| `chat.postMessage` | Stores message, returns ts |
| `conversations.history` | Returns messages, supports oldest/latest |
| `conversations.replies` | Returns thread replies |
| `conversations.info` | Returns channel metadata |
| `conversations.list` | Returns all channels |
| `conversations.join` | Marks bot as member |
| `reactions.add` | Adds reaction; returns `already_reacted` if duplicate user+emoji |
| `reactions.get` | Returns reactions on a message |
| `views.open` | Stores modal view |
| `views.update` | Updates stored modal |
| `views.publish` | Stores App Home view |
| `chat.scheduleMessage` | Stores scheduled message |
| `bookmarks.add` | Stores bookmark |
| `pins.add` | Stores pin |
| `users.info` | Returns fake user |

### 7.2 In-Memory State

```go
type FakeSlack struct {
    mu          sync.RWMutex
    channels    map[string]*Channel    // channelID → messages, members, topic, pins, bookmarks
    reactions   map[string][]Reaction  // channelID:ts → reactions
    views       map[string]*View       // viewID → modal/app home
    users       map[string]*User
    scheduled   []ScheduledMessage
    eventCh     chan any               // Socket Mode event simulation
}
```

### 7.3 Socket Mode Simulation

Rather than a real WebSocket server, the fake exposes `EmitEvent(event)` and a channel the broker reads from. When a test calls `fake.UserPost(channel, user, text)`, the fake stores the message AND emits a `message.channels` event. `fake.AddReaction()` emits `reaction_added`.

### 7.4 Test Helper API

```go
fake := fakeslack.New()
defer fake.Close()

fake.CreateChannel("C001", "order-events")
fake.CreateChannel("C002", "billing")

ts := fake.UserPost("C001", "U_HUMAN", "Order ORD-9042 confirmed")

msgs := fake.GetMessages("C002")
assert.Len(t, msgs, 1)

reactions := fake.GetReactions("C002", msgs[0].TS)
assert.Contains(t, reactions, "package")
```

The `slack-go` client connects via `slack.OptionAPIURL(fake.URL())`.

---

## 8. Web Dashboard

### 8.1 HTTP Server (port 9090)

| Route | Purpose |
|---|---|
| `GET /` | Embedded HTML dashboard |
| `GET /events` | SSE stream of broker events |
| `GET /api/topology` | JSON topology graph |
| `GET /api/stats` | JSON queue stats |
| `POST /api/queues/{queueID}/pause` | Pause fan-out to a queue |
| `POST /api/queues/{queueID}/resume` | Resume fan-out to a queue |
| `GET /metrics` | Prometheus metrics |

### 8.2 SSE Event Format

```
event: delivered
data: {"topic":"#order-events","queue":"#billing","message_ts":"1711000530.000100","text":"Order ORD-9042...","attempt":1,"timestamp":"2026-03-21T10:00:05Z"}

event: topology_changed
data: {"action":"subscribe","topic":"#order-events","queue":"#analytics","by":"U0XYZ","timestamp":"2026-03-21T10:00:12Z"}
```

### 8.3 Dashboard Layout

Single `index.html` with vanilla JS, CSS grid, `EventSource` API. Embedded in Go binary via `go:embed`.

Three panels:
- **Left:** Live topology tree (updates on `topology_changed` events) with pause/resume buttons per queue and queue stats
- **Right:** Scrolling activity feed, color-coded by event type
- **Bottom bar:** Summary stats (topics, queues, DLQs, in-flight, uptime)

---

## 9. Testing Strategy

**Layer 1 — Unit tests (mock-based):**
All broker/SDK code depends on a `SlackClient` interface. Unit tests use a mock implementation for isolated component testing. Protocol parsing, channel ref resolution, message filtering, state store queries.

**Layer 2 — Integration tests (fake-slack):**
End-to-end tests exercising the full broker flow against the fake Slack server. Publish → fan-out → claim → lock → ACK/NACK → DLQ. These are the primary confidence tests.

**Layer 3 — Real Slack (manual/CI smoke):**
Optional. Dedicated test workspace. Not part of the default test suite.

---

## 10. Agent Decomposition

| # | Agent | Scope | Depends On |
|---|---|---|---|
| 1 | `protocol` | `pkg/protocol/`, `internal/slackutil/` | — |
| 2 | `state` | `pkg/state/` (Store interface, SQLite, migrations) | — |
| 3 | `fake-slack` | `internal/fakeslack/` | 1 |
| 4 | `sdk-go` | `pkg/publisher/`, `pkg/consumer/` | 1, 3 |
| 5 | `sdk-py` | `python/pyslackmq/` | — |
| 6 | `broker-core` | `pkg/broker/`, `config/`, `cmd/smqbroker/` | 1, 2, 3 |
| 7 | `control-plane` | `pkg/control/` | 6 |
| 8 | `web-ui` | `pkg/web/` (HTTP, SSE, dashboard) | 6 |
| 9 | `infra` | `go.mod`, Makefile, Dockerfile, examples | all |

### Execution Waves

```
Wave 1 (parallel):  protocol + state + sdk-py
Wave 2:             fake-slack
Wave 3 (parallel):  sdk-go + broker-core
Wave 4 (parallel):  control-plane + web-ui
Wave 5:             infra
```

---

## 11. Key Dependencies

### Go
```
github.com/slack-go/slack           # Slack SDK
modernc.org/sqlite                  # Pure Go SQLite
github.com/prometheus/client_golang  # Metrics
gopkg.in/yaml.v3                    # Config
github.com/rs/zerolog               # Structured logging
```

### Python
```
slack-sdk>=3.0
```

---

## 12. Configuration

Single YAML config file (`smqbroker.yaml`). Topology is NOT in config — it is managed at runtime via `/smq` slash commands and persisted in SQLite.

```yaml
slack:
  bot_token: "${SLACK_BOT_TOKEN}"       # xoxb-...
  app_token: "${SLACK_APP_TOKEN}"       # xapp-... (for Socket Mode)
  socket_mode: true

broker:
  poll_interval: 5s                     # Fallback if Socket Mode unavailable
  claim_timeout: 60s                    # Time for a consumer to add :eyes:
  processing_timeout: 300s              # Time for :lock: → :thumbsup:/:thumbsdown:
  max_attempts: 3                       # Redelivery attempts before dead-lettering

state:
  driver: sqlite
  sqlite:
    path: "./smqbroker.db"

control:
  channel: "#smq-ctrl"
  daily_digest:
    enabled: true
    time: "09:00"
    timezone: "Australia/Sydney"
  stall_warnings:
    enabled: true
    threshold_pct: 80
  app_home:
    enabled: true
    refresh_on_open: true
  bookmarks:
    prometheus_url: "http://smqbroker:9090/metrics"
    docs_url: ""
    config_url: ""
  notifications:
    dead_letter: true
    subscription_changes: true
    broker_lifecycle: true
    consumer_stalls: true

logging:
  level: info
  format: json

metrics:
  enabled: true
  port: 9090
```
