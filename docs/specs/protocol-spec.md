# SlackMQ — Message Queue Protocol over Slack

**Version:** 0.1.0-draft
**Status:** Specification / Implementation Brief
**Date:** 2026-03-20

---

## 1. Overview

SlackMQ is a message queue system that uses Slack as its transport layer. It implements publish/subscribe semantics with fan-out, at-least-once delivery, consumer acknowledgement, and dead-letter routing — all backed by Slack channels, messages, and emoji reactions.

**Messages are opaque.** SlackMQ imposes no structure on message content. A message is whatever someone (or something) posts to a topic channel — plain text, JSON, a file upload, a rambling paragraph. The protocol lives entirely in the topology wiring (which channels fan out to which) and emoji reactions. The content is none of the broker's business.

The system consists of three components:

1. **smqbroker** — A Go service that orchestrates fan-out, tracks acknowledgements, and handles dead-letter routing.
2. **smq-go** — A Go client SDK for publishing and consuming.
3. **smq-py** — A Python client SDK for publishing and consuming.

### 1.1 Why

Because someone said "we basically use Slack as a message bus" and now we're calling their bluff.

---

## 2. Concepts & Terminology

| Term | Definition |
|---|---|
| **Topic** | A Slack channel the broker watches. New messages are fanned out to subscriber queues. Any existing channel can be a topic. |
| **Queue** | A Slack channel that receives copies of messages from a topic. Any existing channel can be a queue. Consumers claim and ACK/NACK messages here via reactions. |
| **Subscription** | A directional link from a topic to a queue. Created via `/smq subscribe`. |
| **Consumer Group** | Effectively synonymous with a queue channel. All consumers reading from the same queue channel compete for messages. |
| **Publisher** | Any process (or human) that posts a message to a topic channel. |
| **Consumer** | Any process that reads messages from a queue channel and acknowledges them. |
| **Broker** | The `smqbroker` service. Watches topic channels, fans messages out to subscriber queues, monitors reactions for ACK/NACK, routes dead letters. Maintains persistent state for topology. |
| **Dead Letter Queue (DLQ)** | A channel where messages that could not be processed are routed after NACK or max retries. Must be explicitly assigned via `/smq dlq`. Optional — if no DLQ is configured, failed messages are simply marked with `:skull:` and left in the queue channel. |
| **ACK** | Acknowledgement that a message was successfully processed. |
| **NACK** | Negative acknowledgement — the consumer could not process the message. |
| **Control Channel** | A configured Slack channel where the broker posts status updates, notifications, and digests. Slash commands work from any channel. |

---

## 3. Topology Model

### 3.1 Design Principle: Your Channels, Our Semantics

SlackMQ does **not** require specially named channels. Any existing Slack channel can become a topic or a queue — you wire the topology at runtime using `/smq` commands. The broker maintains a small persistent state store that maps the relationships between channels.

This means `#deployments` can be a topic, `#ops-alerts` can be a subscriber queue, and `#platform-incidents` can be a dead letter queue. They're just regular channels that people already use. The broker watches the ones you tell it about and applies message bus semantics on top.

### 3.2 Channel Roles

A channel can have one or more of the following roles:

| Role | Meaning |
|---|---|
| **Topic** | The broker watches this channel. New messages are fanned out to all subscriber queues. |
| **Queue** | The broker posts copies of topic messages here. Consumers claim and ACK/NACK via reactions. |
| **DLQ** | Failed messages from a specific queue are routed here. |

A single channel can serve multiple roles. For example, `#order-events` could be a topic, and also be subscribed as a queue to `#all-events` (a higher-level topic). Circular subscriptions are detected and rejected by the broker.

### 3.3 Topology Setup

All topology is configured via `/smq` slash commands in the control channel (or any channel — the slash commands are global). The broker resolves Slack's rich channel references (`<#C0123ABCD|channel-name>`) from the slash command input.

**Register a topic:**
```
/smq topic #deployments
```
Tells the broker to start watching `#deployments` for new messages. The broker joins the channel if not already a member.

**Subscribe a queue to a topic:**
```
/smq subscribe #ops-alerts to #deployments
```
Every new message in `#deployments` will be copied to `#ops-alerts`. The broker joins `#ops-alerts` if not already a member.

**Assign a DLQ (optional):**
```
/smq dlq #ops-alerts-failures for #ops-alerts
```
Messages that are NACK'd or exhaust retries in `#ops-alerts` are routed to `#ops-alerts-failures`. DLQs are **opt-in** — if no DLQ is assigned, failed messages remain in the queue channel marked with `:skull:` and are not copied anywhere. This avoids the need for the broker to create channels, which may not be permitted in tightly controlled workspaces.

**Remove a subscription:**
```
/smq unsubscribe #ops-alerts from #deployments
```

**Remove a topic (stops watching):**
```
/smq untopic #deployments
```
Does not delete the channel — just removes it from the broker's watch list. Existing subscriptions are orphaned and warned about.

### 3.4 Broker State Store

Since the topology is no longer derivable from channel names, the broker needs persistent state. This should be as simple as possible:

**Option A (Recommended): SQLite** — A single file. Zero operational overhead. The broker is already a single process.

**Option B: JSON file** — Even simpler. The broker reads on startup, writes on topology change. Risk of corruption on crash, but the topology changes infrequently.

**Option C: PostgreSQL / Redis** — If you want to run multiple broker instances (HA). Overkill for v0.1.

**Schema (SQLite):**

```sql
CREATE TABLE topics (
    channel_id   TEXT PRIMARY KEY,       -- Slack channel ID (e.g., C0123ABCD)
    channel_name TEXT NOT NULL,          -- Human-readable name (e.g., deployments)
    created_at   TEXT NOT NULL,          -- ISO 8601
    created_by   TEXT NOT NULL           -- Slack user ID who ran /smq topic
);

CREATE TABLE subscriptions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id        TEXT NOT NULL REFERENCES topics(channel_id),
    queue_id        TEXT NOT NULL,       -- Slack channel ID of the queue
    queue_name      TEXT NOT NULL,       -- Human-readable name
    dlq_id          TEXT,                -- Slack channel ID of the DLQ (nullable — no DLQ if null)
    dlq_name        TEXT,
    paused          INTEGER DEFAULT 0,   -- 1 = fan-out paused
    created_at      TEXT NOT NULL,
    created_by      TEXT NOT NULL,
    UNIQUE(topic_id, queue_id)
);

CREATE TABLE delivery_log (
    source_ts       TEXT NOT NULL,       -- Slack ts of the topic message
    topic_id        TEXT NOT NULL,       -- Topic channel ID
    queue_id        TEXT NOT NULL,       -- Queue channel ID
    queue_ts        TEXT NOT NULL,       -- Slack ts of the queue copy
    attempt         INTEGER DEFAULT 1,
    status          TEXT DEFAULT 'delivered',  -- delivered | claimed | acked | nacked | deadlettered
    claimed_at      TEXT,
    resolved_at     TEXT,
    created_at      TEXT NOT NULL,
    PRIMARY KEY(source_ts, topic_id, queue_id)
);
```

The `delivery_log` table replaces the previous "derive everything from reactions" approach. The broker still uses reactions as the signaling mechanism, but records state transitions in the database for reliable tracking, dashboard queries, and digest generation. On startup, the broker reconciles the database against actual Slack reactions for any in-flight deliveries.

### 3.5 The Broker Needs to Be Invited

The broker bot must be a member of every channel it interacts with. When a user runs `/smq topic #foo` or `/smq subscribe #bar to #foo`, the broker attempts to join both channels. If it can't (e.g., private channel it hasn't been invited to), it responds with an error asking the user to invite the bot first.

### 3.6 Example Topology

```
/smq topic #deployments
/smq topic #order-events
/smq subscribe #ops-alerts to #deployments
/smq subscribe #deploy-audit-log to #deployments
/smq subscribe #billing to #order-events
/smq subscribe #analytics-ingest to #order-events
/smq dlq #billing-failures for #billing
```

Resulting topology:

```
#deployments (topic)
├── #ops-alerts (queue, no DLQ)
└── #deploy-audit-log (queue, no DLQ)

#order-events (topic)
├── #billing (queue)
│   └── #billing-failures (DLQ)
└── #analytics-ingest (queue, no DLQ)
```

Queues without a DLQ still get full delivery semantics — messages are fanned out, claimed, ACK'd/NACK'd. The only difference is that failed messages stay in the queue channel (marked with `:skull:`) rather than being copied elsewhere. You can add a DLQ at any time with `/smq dlq`.

---

## 4. Message Format

### 4.1 Design Principle: Messages Are Opaque

SlackMQ imposes **no structure on message content**. Messages are regular Slack messages — plain text, rich text, links, images, file uploads, code blocks, whatever Slack supports. The protocol exists entirely in the topology (§3) and the emoji reaction protocol (§5). The message payload is none of the broker's business.

This is the entire point. Slack is not a message bus, but we're going to bolt message bus semantics onto it without asking anyone to change how they post messages.

### 4.2 Published Message (Topic Channel)

A publisher posts any valid Slack message to a topic channel. The broker does not inspect or parse the content. Examples of valid "messages":

- `Deployment of order-service v2.4.1 complete`
- A JSON blob pasted into the channel
- A message with file attachments
- A Slack Block Kit formatted message
- `hey can someone restart the staging db`
- Literally anything

The broker identifies messages by their Slack message timestamp (`ts`), which is unique within a channel and serves as the message's natural ID.

### 4.3 Fan-Out Message (Queue Channel)

When the broker fans a message out to a queue channel, it posts a **verbatim copy** of the original message text. If the original contained Slack Block Kit blocks, those are copied too. File attachments are referenced (not re-uploaded — Slack files are accessible by URL across channels the bot is in).

The broker then posts a **thread reply** on the queue message containing delivery metadata:

```json
{
  "smq_meta": true,
  "source_channel": "C0123ABCD",
  "source_ts": "1711000530.000100",
  "attempt": 1
}
```

This metadata reply is a housekeeping detail — consumers can ignore it. The broker uses it for redelivery tracking and traceability. Consumers that want to inspect metadata (e.g., which topic channel the message originated from) can read the thread, but the primary message content is always the top-level message.

**Why a thread reply?** It keeps the top-level message clean and human-readable in Slack. Someone glancing at a queue channel sees the actual messages, not protocol envelopes.

### 4.4 Deduplication

Since messages have no application-level ID, the broker deduplicates on `(source_channel, source_ts, queue_channel)` using the `delivery_log` table. Each topic message is fanned out to each subscribed queue exactly once.

---

## 5. Emoji Reaction Protocol

Message lifecycle is tracked entirely through Slack emoji reactions on messages **in queue channels**.

### 5.1 Reaction Definitions

| Emoji | Reaction Code | Meaning | Who Adds |
|---|---|---|---|
| :eyes: | `eyes` | **Claimed** — A consumer has picked up this message and is processing it. | Consumer |
| :thumbsup: | `+1` | **ACK** — Successfully processed. Terminal state. | Consumer |
| :thumbsdown: | `-1` | **NACK** — Processing failed. Broker will route to DLQ. Terminal state. | Consumer |
| :arrows_counterclockwise: | `arrows_counterclockwise` | **Redelivered** — Broker has redelivered this message (new copy posted). Marks the OLD message. | Broker |
| :skull: | `skull` | **Dead-lettered** — Broker has moved this to the DLQ. | Broker |
| :package: | `package` | **Delivered** — Broker has confirmed fan-out to this queue. | Broker |

### 5.2 Message Lifecycle (Happy Path)

```
Topic Channel              Queue Channel                   Consumer
─────────────              ─────────────                   ────────
Publisher posts msg ──►
                           Broker copies msg
                           Broker adds :package:
                                                           Consumer reads msg
                                                           Consumer adds :eyes:
                                                           Consumer processes...
                                                           Consumer adds :thumbsup:
                                                           (Message complete)
```

### 5.3 Message Lifecycle (Failure Path — with DLQ)

```
Topic Channel              Queue Channel            DLQ Channel
─────────────              ─────────────            ───────────
Publisher posts msg ──►
                           Broker copies msg
                           Broker adds :package:
                                                    Consumer reads msg
                                                    Consumer adds :eyes:
                                                    Consumer fails...
                                                    Consumer adds :thumbsdown:
                           Broker sees :thumbsdown:
                           Broker adds :skull:
                                                    Broker copies to DLQ
                                                    (Message in DLQ for inspection)
```

### 5.3a Message Lifecycle (Failure Path — no DLQ configured)

```
Topic Channel              Queue Channel
─────────────              ─────────────
Publisher posts msg ──►
                           Broker copies msg
                           Broker adds :package:
                                                    Consumer reads msg
                                                    Consumer adds :eyes:
                                                    Consumer fails...
                                                    Consumer adds :thumbsdown:
                           Broker sees :thumbsdown:
                           Broker adds :skull:
                           (Message stays in queue, marked 💀.
                            No DLQ — nothing else happens.)
```
```

### 5.4 Unclaimed Message Timeout

If a message in a queue channel has a `:package:` reaction but no `:eyes:` reaction within the **claim timeout** (default: 60 seconds, configurable), the broker treats it as unclaimed:

1. Broker adds `:arrows_counterclockwise:` to the old message.
2. Broker posts a new copy with `attempt` incremented.
3. After `max_attempts` (default: 3), broker NACKs the message and routes to DLQ.

### 5.5 Stale Claim Timeout

If a message has `:eyes:` but neither `:thumbsup:` nor `:thumbsdown:` within the **processing timeout** (default: 300 seconds, configurable), the broker treats it as a stale claim and follows the redelivery flow above.

---

## 6. Broker (smqbroker)

### 6.1 Responsibilities

1. **Topology Management** — On startup, load topology from persistent state (SQLite). Build an in-memory map of topics → queues → DLQs. Watch for `/smq` commands that modify topology at runtime.
2. **Fan-Out** — Watch all registered topic channels for new messages. For each message, post a verbatim copy of the message text (and blocks, if any) to every subscribed queue channel. Add a thread reply with broker metadata. Add `:package:` reaction to each delivery. Record the delivery in the `delivery_log`.
3. **Deduplication** — Check `delivery_log` for existing `(source_ts, topic_id, queue_id)` before fanning out. Ignore duplicates.
4. **Acknowledgement Tracking** — Watch for emoji reactions on queue channel messages. Update delivery state in the `delivery_log`.
5. **Redelivery** — Monitor for claim and processing timeouts. Redeliver as described in §5.4 and §5.5.
6. **Dead Letter Routing** — On NACK or max attempts exceeded, mark the queue message with `:skull:`. If the subscription has an assigned DLQ, copy the message there. If not, the message stays in the queue channel with the `:skull:` marker — no channel creation occurs.
7. **Zero Channel Creation** — The broker never creates Slack channels. All channels (topics, queues, DLQs) must already exist and be wired via `/smq` commands. This ensures compatibility with workspaces that restrict channel creation.

### 6.2 Slack API Usage

The broker uses a **Slack Bot Token** with the following scopes:

```
channels:read
channels:history
channels:join                      # Join public channels when registered via /smq
channels:manage                    # Set channel topic/description (§9.8) on public channels
groups:read
groups:history
groups:write                       # Set channel topic/description on private channels
chat:write
chat:write.public
reactions:read
reactions:write
commands                           # Slash commands
users:read                         # Resolve user names for notifications
bookmarks:read                     # Manage channel bookmarks
bookmarks:write
pins:read                          # Pin status dashboard
pins:write
files:read                         # Copy file attachments during fan-out
```

**Note:** The broker never creates or archives channels. `channels:manage` and `groups:write` are only used to update channel topics and descriptions when a channel is registered with SlackMQ.

**Event Subscriptions** (Socket Mode recommended for simplicity):

```
message.channels       # New messages in public channels
message.groups         # New messages in private channels
reaction_added         # Emoji reactions
reaction_removed       # Emoji reaction removal (handle gracefully)
app_home_opened        # Refresh App Home tab when user opens it
```

**Interactivity:**

```
Interactivity:         ON    # Required for buttons, modals, dropdowns
Request URL:           (handled via Socket Mode)
Slash Commands:        /smq
```

### 6.3 Configuration

```yaml
# smqbroker.yaml
slack:
  bot_token: "${SLACK_BOT_TOKEN}"       # xoxb-...
  app_token: "${SLACK_APP_TOKEN}"       # xapp-... (for Socket Mode)
  socket_mode: true

broker:
  poll_interval: 5s                     # Fallback if Socket Mode unavailable
  claim_timeout: 60s                    # Time for a consumer to add :eyes:
  processing_timeout: 300s              # Time for :eyes: → :thumbsup:/:thumbsdown:
  max_attempts: 3                       # Redelivery attempts before dead-lettering

state:
  driver: sqlite                        # sqlite | postgres (postgres for HA, future)
  sqlite:
    path: "./smqbroker.db"              # Path to SQLite database file
  # postgres:                           # Future: for multi-instance HA
  #   dsn: "${DATABASE_URL}"

control:
  channel: "#smq-ctrl"                  # Control channel for notifications & digests
  daily_digest:
    enabled: true
    time: "09:00"                       # Workspace local time
    timezone: "Australia/Sydney"
  stall_warnings:
    enabled: true
    threshold_pct: 80                   # Warn at 80% of processing timeout
  app_home:
    enabled: true
    refresh_on_open: true
  bookmarks:
    prometheus_url: "http://smqbroker:9090/metrics"
    docs_url: ""                        # Optional: link to docs site
    config_url: ""                      # Optional: link to config repo
  notifications:
    dead_letter: true                   # Post to control channel on DLQ events
    subscription_changes: true          # Post on subscribe/unsubscribe
    broker_lifecycle: true              # Post on start/stop
    consumer_stalls: true               # Post stall warnings

logging:
  level: info                           # debug | info | warn | error
  format: json

metrics:
  enabled: true
  port: 9090                            # Prometheus /metrics endpoint
```

Topology is **not** declared in the config file. It is managed entirely at runtime via `/smq` slash commands and persisted in the state store. The config only tells the broker how to connect to Slack, where to keep its database, and which channel to use for notifications.

### 6.4 Broker State & Recovery

The broker's persistent state (SQLite) is the source of truth for topology. Slack messages and reactions remain the source of truth for individual message delivery status. The two are reconciled on startup.

**Startup sequence:**

1. Open the SQLite database. Run migrations if needed.
2. Load all topics and subscriptions into an in-memory map.
3. Verify the bot is a member of all registered channels. Log warnings for any it can't access.
4. For each active subscription, scan recent queue channel messages for in-flight deliveries (`:package:` but no terminal reaction). Reconcile against `delivery_log`.
5. Resume timeout tracking for any in-flight deliveries.
6. Start watching topic channels for new messages via Socket Mode events.
7. Post a startup notification to the control channel.

**Crash recovery:** The SQLite database survives restarts. In-flight deliveries are reconciled against Slack reactions. The worst case is a brief window where timeouts aren't tracked — the broker catches up on restart.

### 6.5 Metrics (Prometheus)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `smq_messages_published_total` | counter | `topic_channel` | Messages received on topic channels |
| `smq_messages_delivered_total` | counter | `topic_channel`, `queue_channel` | Fan-out deliveries |
| `smq_messages_acked_total` | counter | `topic_channel`, `queue_channel` | Successful ACKs |
| `smq_messages_nacked_total` | counter | `topic_channel`, `queue_channel` | NACKs |
| `smq_messages_deadlettered_total` | counter | `topic_channel`, `queue_channel` | Dead-lettered |
| `smq_messages_redelivered_total` | counter | `topic_channel`, `queue_channel` | Redeliveries |
| `smq_delivery_latency_seconds` | histogram | `topic_channel`, `queue_channel` | Time from publish to fan-out |
| `smq_processing_duration_seconds` | histogram | `topic_channel`, `queue_channel` | Time from :eyes: to ACK/NACK |
| `smq_active_deliveries` | gauge | `topic_channel`, `queue_channel` | In-flight (claimed but unresolved) |

---

## 7. Client SDKs

### 7.1 Publisher Interface

Publishers are trivially simple — they post a Slack message to a topic channel. The SDK is a thin convenience wrapper around `chat.postMessage`.

**Go:**

```go
package smq

type Publisher struct {
    client  *slack.Client
    topicID string // Slack channel ID
}

// NewPublisher creates a publisher for the given channel.
// channel can be a Slack channel ID ("C0123ABCD") or a channel name ("deployments").
// If a name is given, it is resolved via conversations.list.
func NewPublisher(client *slack.Client, channel string) (*Publisher, error)

// Publish posts a plain text message. Returns the Slack message timestamp (ts).
func (p *Publisher) Publish(ctx context.Context, text string) (slackTS string, err error)

// PublishBlocks posts a message with Slack Block Kit blocks.
func (p *Publisher) PublishBlocks(ctx context.Context, text string, blocks ...slack.Block) (slackTS string, err error)
```

**Python:**

```python
class Publisher:
    def __init__(self, client: WebClient, channel: str): ...

    def publish(self, text: str, blocks: list[dict] | None = None) -> str:
        """Post a message to the topic channel. Returns the Slack ts."""
        ...
```

A publisher is optional — anything that posts to the topic channel works, including a human typing into Slack. The SDK just saves you from looking up the channel ID.

### 7.2 Consumer Interface

Consumers read from a queue channel. The SDK handles the claim-and-react protocol. The consumer doesn't need to know about the topic — it just reads from whatever channel you point it at.

**Go:**

```go
package smq

type Consumer struct {
    client  *slack.Client
    queueID string // Slack channel ID for the queue
}

// NewConsumer creates a consumer for the given channel.
// channel can be a Slack channel ID ("C0123ABCD") or a channel name ("ops-alerts").
func NewConsumer(client *slack.Client, channel string) (*Consumer, error)

// Delivery represents a message delivered to the consumer.
type Delivery struct {
    Text       string            // The raw Slack message text
    Blocks     []slack.Block     // Slack Block Kit blocks (if any)
    Files      []slack.File      // Attached files (if any)
    SlackTS    string            // Slack ts of the queue message
    TopicTS    string            // Slack ts of the original topic message (from broker metadata)
    Attempt    int               // Delivery attempt (from broker metadata thread reply)
    TopicChannel string          // Source topic channel ID (from broker metadata)

    consumer *Consumer
}

// Ack acknowledges successful processing. Adds :thumbsup:.
func (d *Delivery) Ack(ctx context.Context) error

// Nack signals processing failure. Adds :thumbsdown:.
func (d *Delivery) Nack(ctx context.Context) error

// Consume starts polling for messages. Calls handler for each.
// The handler receives a Delivery. It MUST call Ack() or Nack() before returning.
// Automatically adds :eyes: before invoking handler.
func (c *Consumer) Consume(ctx context.Context, handler func(ctx context.Context, d *Delivery) error) error

// ConsumeBatch reads up to batchSize unclaimed messages. For bulk processors.
func (c *Consumer) ConsumeBatch(ctx context.Context, batchSize int) ([]*Delivery, error)
```

**Python:**

```python
@dataclass
class Delivery:
    text: str                   # Raw Slack message text
    blocks: list[dict]          # Block Kit blocks (if any)
    files: list[dict]           # Attached files (if any)
    slack_ts: str               # Slack ts of the queue message
    topic_ts: str               # Slack ts of the original topic message
    attempt: int                # Delivery attempt number
    topic_channel: str          # Source topic channel ID

    def ack(self) -> None:
        """Acknowledge successful processing."""
        ...

    def nack(self) -> None:
        """Negative acknowledge — processing failed."""
        ...

class Consumer:
    def __init__(self, client: WebClient, channel: str): ...

    def consume(self, handler: Callable[[Delivery], None]) -> None:
        """
        Blocking. Polls for new messages and calls handler for each.
        Automatically adds :eyes: before calling handler.
        Handler MUST call delivery.ack() or delivery.nack().
        """
        ...

    async def consume_async(self, handler: Callable[[Delivery], Awaitable[None]]) -> None:
        """Async variant using asyncio."""
        ...
```

### 7.3 Consumer Message Selection

Consumers read messages from their queue channel using `conversations.history`. A message is eligible for consumption if:

1. It has a `:package:` reaction (broker delivered it).
2. It does **not** have `:eyes:`, `:thumbsup:`, `:thumbsdown:`, `:skull:`, or `:arrows_counterclockwise:`.

The consumer SDK adds `:eyes:` **before** invoking the handler. If adding the reaction fails (409 conflict — another consumer beat us), the consumer skips the message and moves on. This provides competitive consumption within a consumer group.

---

## 8. Operational Semantics

### 8.1 Delivery Guarantees

**At-least-once delivery.** Messages may be delivered more than once (timeout + redelivery). Consumers must be idempotent or use the Slack `topic_ts` (original message timestamp) for deduplication.

### 8.2 Ordering

**No ordering guarantee.** Slack message ordering is approximately chronological but not strictly guaranteed under concurrent load. The broker fans out messages as they arrive but makes no ordering promises across queue channels.

### 8.3 Throughput & Rate Limits

Slack API rate limits are the primary constraint:

| Operation | Slack Tier | Approx Limit |
|---|---|---|
| `chat.postMessage` | Tier 4 (special) | ~1 msg/sec per channel |
| `reactions.add` | Tier 3 | ~50 req/min |
| `conversations.history` | Tier 3 | ~50 req/min |

**Practical throughput:** Approximately 1 message/second per topic with 3 subscriber queues ≈ 4 Slack API calls per message (1 publish + 3 fan-outs). The broker must implement rate-limit backoff.

This is not designed for high-throughput workloads. Target use cases are low-volume event-driven workflows (tens of messages per minute, not thousands).

### 8.4 Retention

Messages persist as long as Slack retains them (workspace plan dependent). The broker does not manage message retention. DLQ messages remain in the DLQ channel until manually reviewed and cleared.

---

## 9. Control Channel (smq-ctrl)

The `smq-ctrl` channel is the broker's cockpit. It uses the full depth of Slack's interactive feature set — Block Kit messages, interactive buttons, modals, slash commands, app home tabs, and scheduled messages. If Slack built it, we're using it.

### 9.1 Slash Commands

The broker registers a single `/smq` slash command. All subcommands use Slack's rich channel references (`#channel-name`) which Slack auto-resolves to `<#C0123ABCD|channel-name>` in the payload — giving the broker both the channel ID and display name for free.

| Command | Description |
|---|---|
| `/smq topic #channel` | Register an existing channel as a topic. Broker starts watching it for new messages. |
| `/smq untopic #channel` | Unregister a channel as a topic. Stops fan-out. Warns about orphaned subscriptions. |
| `/smq subscribe #queue to #topic` | Subscribe a channel to a topic. Messages in the topic are fanned out to the queue. |
| `/smq unsubscribe #queue from #topic` | Remove a subscription. Does not delete or archive the channel. |
| `/smq dlq #dlq-channel for #queue` | Assign an explicit DLQ channel for a queue. |
| `/smq inspect #channel` | Show details for a channel — its role (topic/queue/DLQ), subscriptions, depth, in-flight count. |
| `/smq replay #queue from #topic [since]` | Replay topic messages into a queue. Opens a modal with date/time pickers if `since` is omitted. |
| `/smq purge-dlq #dlq-channel` | Clear a dead letter queue (with confirmation modal). |
| `/smq pause #queue` | Pause fan-out to a queue. Broker stops delivering but topic messages keep arriving. |
| `/smq resume #queue` | Resume fan-out. Catches up on any messages published while paused. |
| `/smq topology` | Show the full topology graph — all topics, queues, DLQs, and their relationships. |
| `/smq status` | Show a live dashboard of broker health, throughput, and in-flight counts. |
| `/smq help` | Show all commands with descriptions and examples. |

All slash command responses are **ephemeral** (visible only to the invoker) unless the user clicks "Share to channel".

**Parsing channel references:** Slack delivers channel mentions in the format `<#C0123ABCD|channel-name>`. The broker parses this with a simple regex (`<#(C[A-Z0-9]+)\|([^>]+)>`), extracting the channel ID and name. If the user types a bare name without the `#` prefix, the broker responds with a helpful error: _"Use the #channel format so I can resolve the channel — e.g. `/smq topic #deployments`"_.

### 9.2 Status Dashboard (Block Kit)

`/smq status` responds with a rich Block Kit message. The broker posts this as an ephemeral message to the invoker and also maintains a **pinned, auto-updating message** in `#smq-ctrl` that refreshes every 60 seconds.

```
┌─────────────────────────────────────────────────────────────────┐
│  🚀  SlackMQ Broker — Status Dashboard                         │
│  ─────────────────────────────────────────────────────────────  │
│  Uptime: 4d 7h 23m  •  Version: 0.1.0  •  Socket Mode: ✅     │
│                                                                 │
│  📊  Topics                                                     │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  #deployments           2 subscribers   7 msg/hr        │    │
│  │  #order-events          3 subscribers   12 msg/hr       │    │
│  │  #user-signups          2 subscribers    4 msg/hr       │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│  [ 📋 View All Queues ]  [ 💀 View DLQs ]  [ 🔄 Refresh ]     │
│  [ 🗺️ Show Topology ]                                          │
└─────────────────────────────────────────────────────────────────┘
```

**Block Kit structure:**

```json
{
  "blocks": [
    {
      "type": "header",
      "text": { "type": "plain_text", "text": "🚀 SlackMQ Broker — Status Dashboard", "emoji": true }
    },
    {
      "type": "context",
      "elements": [
        { "type": "mrkdwn", "text": "Uptime: *4d 7h 23m*  •  Version: `0.1.0`  •  Socket Mode: ✅" }
      ]
    },
    { "type": "divider" },
    {
      "type": "section",
      "text": { "type": "mrkdwn", "text": "📊 *Topics*" }
    },
    {
      "type": "section",
      "fields": [
        { "type": "mrkdwn", "text": "*<#C0123|deployments>*\n2 subscribers • 7 msg/hr" },
        { "type": "mrkdwn", "text": "*<#C0456|order-events>*\n3 subscribers • 12 msg/hr" }
      ]
    },
    {
      "type": "actions",
      "elements": [
        {
          "type": "button",
          "text": { "type": "plain_text", "text": "📋 View All Queues", "emoji": true },
          "action_id": "smq_view_queues"
        },
        {
          "type": "button",
          "text": { "type": "plain_text", "text": "💀 View DLQs", "emoji": true },
          "action_id": "smq_view_dlqs",
          "style": "danger"
        },
        {
          "type": "button",
          "text": { "type": "plain_text", "text": "🔄 Refresh", "emoji": true },
          "action_id": "smq_refresh_status"
        }
      ]
    }
  ]
}
```

### 9.3 Queue Inspection Modal

Clicking **"View All Queues"** or running `/smq inspect #channel` opens a Slack modal with per-queue details:

```
┌──── Channel Inspector ─────────────────────────────────────────┐
│                                                                 │
│  Channel:  [ 🔍 #billing               ▾ ]                    │
│                                                                 │
│  Role: 📥 Queue                                                 │
│  Subscribed to: #order-events                                   │
│  DLQ: #billing-failures                                         │
│                                                                 │
│  ─────────────────────────────────────────────────────────────  │
│                                                                 │
│  📦 Delivered:       142                                        │
│  👀 In-Flight:         3                                        │
│  👍 Acknowledged:    136                                        │
│  👎 NACKed:            2                                        │
│  💀 Dead-Lettered:     1                                        │
│  🔄 Redelivered:       4                                        │
│                                                                 │
│  ⏱️  Avg Processing:  2.4s                                      │
│  📈 Throughput:       12.3 msg/hr                               │
│                                                                 │
│  ─────────────────────────────────────────────────────────────  │
│                                                                 │
│  Recent Messages (last 5):                                      │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │ 👍 "Order ORD-9042 confirmed..."           2m ago       │    │
│  │ 👍 "Order ORD-9041 confirmed..."           5m ago       │    │
│  │ 👀 "Order ORD-9043 confirmed..."           12s ago      │    │
│  │ 💀 "Order ORD-9038 confirmed..."           14m ago      │    │
│  │ 👍 "Order ORD-9040 confirmed..."           18m ago      │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│           [ 🔁 Replay Messages ]  [ 🗑️ Purge DLQ ]            │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

The channel dropdown is a `conversations_select` element. Selecting a channel updates the modal via `views.update` with that channel's role, relationships, and stats. If the selected channel is a topic, the modal shows subscriber queues instead of delivery stats.

### 9.4 Subscribe / Unsubscribe Modals

`/smq subscribe` (with no arguments) opens a modal with channel selectors. These use Slack's native `conversations_select` elements, which render as searchable channel pickers:

```
┌──── New Subscription ───────────────────────────────────────────┐
│                                                                 │
│  Topic Channel *                                                │
│  [ 🔍 Select a channel...             ▾ ]                      │
│  (must already be registered as a topic)                        │
│                                                                 │
│  Queue Channel *                                                │
│  [ 🔍 Select a channel...             ▾ ]                      │
│  (any existing channel — messages from the topic will be        │
│   copied here)                                                  │
│                                                                 │
│  Dead Letter Queue (optional)                                   │
│  [ 🔍 Select a channel...             ▾ ]                      │
│  (leave blank — failed messages will stay in the queue channel  │
│   marked with 💀. You can add a DLQ later with /smq dlq)       │
│                                                                 │
│                                        [ Cancel ] [ Subscribe ] │
└─────────────────────────────────────────────────────────────────┘
```

On submit, the broker:

1. Validates the topic channel is registered as a topic.
2. Checks for circular subscriptions (queue is already a topic that eventually fans back to this topic).
3. Joins the queue channel (and DLQ channel if specified) if not already a member.
4. Creates the subscription in the state store.
5. Updates the channel descriptions for the queue (see §9.8).
6. Posts a confirmation message to the control channel with a summary.
7. Sends a DM to the invoker confirming the subscription is live.

`/smq unsubscribe` (with no arguments) opens a modal with a dropdown of existing subscriptions formatted as `#queue → #topic`. The **submit button is `"style": "danger"`** and the modal includes a checkbox:

```
  ☑ I understand this will stop message delivery to the queue channel
```

Unsubscribing does **not** delete or archive the queue channel — it only removes the fan-out link. The channel remains with all its history.

### 9.5 Purge DLQ Confirmation Modal

`/smq purge-dlq #channel` is destructive, so it opens a confirmation modal:

```
┌──── Purge Dead Letter Queue ────────────────────────────────────┐
│                                                                 │
│  ⚠️  You are about to purge the dead letter queue:              │
│                                                                 │
│      DLQ Channel:     #billing-failures                         │
│      Queue:           #billing                                  │
│      Topic:           #order-events                             │
│      Messages:        7 unresolved                              │
│                                                                 │
│  This will add ✅ reactions to all DLQ messages, marking them   │
│  as reviewed. The messages remain in the channel for history    │
│  but will no longer appear as unresolved.                       │
│                                                                 │
│  Type the channel name to confirm:                              │
│  [ billing-failures                    ]                        │
│                                                                 │
│                                  [ Cancel ] [ 🗑️ Purge DLQ ]   │
└─────────────────────────────────────────────────────────────────┘
```

The confirm button only works if the typed name matches. Classic "type the thing to delete the thing."

### 9.6 Replay Modal

`/smq replay` opens a modal with channel selectors and date/time pickers:

```
┌──── Replay Messages ───────────────────────────────────────────┐
│                                                                 │
│  Topic *            [ 🔍 Select channel...  ▾ ]                │
│  Queue *            [ 🔍 Select channel...  ▾ ]                │
│                                                                 │
│  Replay From *      [ 📅 2026-03-19 ] [ 🕐 00:00 ]            │
│  Replay To          [ 📅 2026-03-20 ] [ 🕐 12:00 ]            │
│                     (leave blank for "up to now")               │
│                                                                 │
│  ⚠️  This will re-deliver messages from the topic channel.      │
│  Consumers will receive duplicates — ensure they are            │
│  idempotent or use topic_ts for deduplication.                  │
│                                                                 │
│                                    [ Cancel ] [ 🔁 Replay ]    │
└─────────────────────────────────────────────────────────────────┘
```

The broker uses `conversations.history` with `oldest` and `latest` parameters to fetch the topic messages in the date range, then re-fans them out to the specified queue. Each replayed delivery has its metadata thread reply tagged with `"replay": true`.

### 9.7 Event Notifications in #smq-ctrl

The broker posts rich notifications to `#smq-ctrl` for significant lifecycle events. These are not ephemeral — they're visible to everyone in the channel for auditability.

**Subscription Created:**
```
🎉 *New Subscription*
> *Topic:* <#C0123DEPLOY|deployments>
> *Queue:* <#C0456RECO|recommendations>
> *DLQ:* none (failed messages stay in queue)
> *Created by:* <@U0123USER>
```

**Dead Letter Alert** (posted when a message is dead-lettered, uses `:warning:` emoji and `"style": "danger"` attachment color):
```
💀 *Message Dead-Lettered*
> *Topic:* <#C0123|order-events>
> *Queue:* <#C0456|billing>
> *Attempts:* 3/3
> *Original Message:* "Order ORD-9038 confirmed — $82.50, shipping to Sydney"
> *DLQ:* <#C0789|billing-failures>
>
> [ 👁️ View in DLQ ]  [ 🔁 Retry Now ]
```

The **"Retry Now"** button triggers an immediate redelivery of that specific message back to the queue, bypassing the DLQ.

**Consumer Stall Warning** (posted when a message has been claimed for > 80% of the processing timeout):
```
⏰ *Consumer Stall Warning*
> *Queue:* <#C0456|billing> (subscribed to <#C0123|order-events>)
> *Message claimed:* 4m 12s ago (timeout: 5m)
> *Message:* "Order ORD-9043 confirmed — $149.99..."
>
> [ ⏳ Extend Timeout ]  [ 🔄 Force Redeliver ]
```

**"Extend Timeout"** adds another full processing timeout period. **"Force Redeliver"** immediately marks it stale and redelivers.

**Broker Started / Stopped:**
```
🟢 *SlackMQ Broker Online*
> Version `0.1.0` • Socket Mode • 3 topics • 6 queues
> Recovered 2 in-flight deliveries from previous session
```

```
🔴 *SlackMQ Broker Shutting Down*
> Graceful shutdown initiated • 1 in-flight delivery will resume on restart
```

### 9.8 Channel Topic & Description Management

When a channel is registered with SlackMQ, the broker **appends** to the existing channel description (not replaces it — it's someone's real channel). It also updates the channel topic with a concise SlackMQ status line.

**Topic channel (e.g. #deployments):**
```
Topic:       📡 SlackMQ Topic — fanning out to #ops-alerts, #deploy-audit-log
Description: [existing description]
             ───
             🤖 SlackMQ: This channel is a topic. Messages are fanned out to 2 subscribers.
             Managed by SlackMQ broker.
```

**Queue channel (e.g. #billing):**
```
Topic:       📥 SlackMQ Queue — subscribed to #order-events | 👀 = claimed, 👍 = done, 👎 = failed
Description: [existing description]
             ───
             🤖 SlackMQ: This channel is a queue subscribed to #order-events.
             DLQ: #billing-failures. Managed by SlackMQ broker.
```

**DLQ channel (e.g. #billing-failures):**
```
Topic:       💀 SlackMQ DLQ — failed messages from #billing | use /smq purge-dlq to clear
Description: [existing description]
             ───
             🤖 SlackMQ: Dead letter queue for #billing (subscribed to #order-events).
             Messages here have exhausted all delivery attempts. Review and resolve manually.
```

When a channel is unregistered (via `/smq untopic` or `/smq unsubscribe`), the broker removes its appended description lines and resets the topic if it was the only thing there.

### 9.9 App Home Tab

The broker registers an **App Home** tab that serves as a persistent dashboard. When a user clicks on the SlackMQ bot in the sidebar, they see:

```
┌──── SlackMQ — Home ─────────────────────────────────────────────┐
│                                                                 │
│  🚀 SlackMQ Broker v0.1.0                                      │
│  Status: 🟢 Online • Uptime: 4d 7h 23m                         │
│                                                                 │
│  ═══════════════════════════════════════════════════════════════ │
│  📊 Subscriptions                                               │
│  ─────────────────────────────────────────────────────────────  │
│                                                                 │
│  #order-events → #billing                                       │
│  ├ Queue depth: 0  │  In-flight: 1  │  DLQ: 0                  │
│  ├ Throughput: 12 msg/hr  │  Avg latency: 2.4s                  │
│  └ [ Inspect ] [ Pause ] [ Replay ]                             │
│                                                                 │
│  #order-events → #audit-log                                     │
│  ├ Queue depth: 3  │  In-flight: 0  │  DLQ: 1  ⚠️              │
│  ├ Throughput: 8 msg/hr  │  Avg latency: 1.1s                   │
│  └ [ Inspect ] [ Pause ] [ Replay ] [ View DLQ ⚠️ ]            │
│                                                                 │
│  #deployments → #ops-alerts                                     │
│  ├ Queue depth: 0  │  In-flight: 0  │  DLQ: 0                  │
│  ├ Throughput: 7 msg/hr  │  Avg latency: 0.3s                   │
│  └ [ Inspect ] [ Pause ] [ Replay ]                             │
│                                                                 │
│  ═══════════════════════════════════════════════════════════════ │
│  🛠️ Quick Actions                                               │
│  ─────────────────────────────────────────────────────────────  │
│  [ 📡 Register Topic ]  [ ➕ New Subscription ]                  │
│  [ 🗺️ Topology ]  [ 📊 Full Status ]  [ 📖 Help ]              │
│                                                                 │
│  ═══════════════════════════════════════════════════════════════ │
│  📜 Recent Activity                                             │
│  ─────────────────────────────────────────────────────────────  │
│  💀  #order-events → #audit-log      DLQ'd message     2m ago   │
│  👍  #order-events → #billing        Processed msg      5m ago   │
│  🎉  #deployments → #ops-alerts      Subscription added 1h ago  │
│  🟢  Broker                          Started            4d ago  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

The App Home refreshes via `views.publish` whenever the user opens it, or on a `app_home_opened` event. Every button opens the corresponding modal or triggers the corresponding action.

### 9.10 Scheduled Digests

The broker posts a **daily digest** to `#smq-ctrl` as a scheduled message (using `chat.scheduleMessage`) at a configurable time (default: 09:00 local workspace time):

```
📊 *SlackMQ Daily Digest — 20 Mar 2026*

*#order-events* (topic)
> Published: 287  │  Delivered: 861  │  ACK'd: 854  │  NACK'd: 5  │  DLQ'd: 2
> → #billing ✅, #audit-log ⚠️ (2 DLQ), #notification-engine ✅

*#deployments* (topic)
> Published: 43  │  Delivered: 86  │  ACK'd: 86  │  NACK'd: 0  │  DLQ'd: 0
> → #ops-alerts ✅, #deploy-audit-log ✅

*#user-signups* (topic)
> Published: 7  │  Delivered: 7  │  ACK'd: 7  │  NACK'd: 0  │  DLQ'd: 0
> → #welcome-email ✅

*Summary:* 337 published → 954 deliveries → 99.4% success rate
⚠️ 2 messages in dead letter queues — use `/smq inspect` to review

[ 📋 View All Queues ]  [ 💀 View DLQs ]  [ 🗺️ Topology ]
```

### 9.11 Slack Bookmarks

The broker adds **bookmarks** to the `#smq-ctrl` channel for quick access:

- 📊 **Prometheus Metrics** → `http://smqbroker:9090/metrics`
- 📖 **SlackMQ Docs** → link to README or docs site
- 🔧 **Broker Config** → link to config repo or file (if configured)

### 9.12 Workflow Builder Integration

The broker exposes **Slack Workflow Steps** so that Slack Workflow Builder can interact with SlackMQ:

| Workflow Step | Description |
|---|---|
| **Publish to SlackMQ Topic** | Posts a message (from workflow variables) to a registered topic channel. Useful for "when a form is submitted, publish to `#form-submissions`." |
| **Wait for SlackMQ Delivery** | Pauses the workflow until a specific message is ACK'd or NACK'd. |
| **Create SlackMQ Subscription** | Subscribes a channel to a topic from within a workflow. |

---

## 10. Project Structure

```
slackmq/
├── cmd/
│   └── smqbroker/
│       └── main.go                 # Broker entrypoint
├── pkg/
│   ├── broker/
│   │   ├── broker.go               # Core broker logic, event loop
│   │   ├── fanout.go               # Fan-out engine
│   │   ├── tracker.go              # Delivery state tracking
│   │   ├── redelivery.go           # Timeout & redelivery logic
│   │   └── deadletter.go           # DLQ routing (if configured)
│   ├── control/
│   │   ├── handler.go              # Slash command dispatcher (/smq ...)
│   │   ├── interactions.go         # Button/modal callback handler
│   │   ├── modals.go               # Modal view builders (subscribe, inspect, purge, replay)
│   │   ├── dashboard.go            # Status dashboard Block Kit builder
│   │   ├── topology_cmd.go         # /smq topic, subscribe, unsubscribe, dlq commands
│   │   ├── apphome.go              # App Home tab view builder
│   │   ├── notifications.go        # Lifecycle event notifications (DLQ, stall, start/stop)
│   │   ├── digest.go               # Daily digest scheduled message
│   │   └── bookmarks.go            # Channel bookmark management
│   ├── state/
│   │   ├── store.go                # Store interface (topics, subscriptions, delivery log)
│   │   ├── sqlite.go               # SQLite implementation
│   │   └── migrations.go           # Schema migrations
│   ├── protocol/
│   │   ├── metadata.go             # Broker metadata struct (thread reply JSON)
│   │   └── reactions.go            # Emoji constants & helpers
│   ├── publisher/
│   │   └── publisher.go            # Go publisher SDK
│   └── consumer/
│       └── consumer.go             # Go consumer SDK
├── config/
│   └── config.go                   # Configuration loading
├── internal/
│   └── slackutil/
│       ├── ratelimit.go            # Rate limit handling
│       ├── resolve.go              # Channel name/ID resolution
│       ├── blockkit.go             # Block Kit builder helpers
│       └── chanref.go              # Parse Slack channel references (<#C123|name>)
├── python/
│   ├── pyslackmq/
│   │   ├── __init__.py
│   │   ├── publisher.py
│   │   ├── consumer.py
│   │   ├── protocol.py             # Delivery dataclass, metadata parsing
│   │   └── reactions.py            # Emoji constants
│   ├── pyproject.toml
│   └── tests/
│       ├── test_publisher.py
│       └── test_consumer.py
├── examples/
│   ├── go/
│   │   ├── publish/main.go
│   │   └── consume/main.go
│   └── python/
│       ├── publish.py
│       └── consume.py
├── smqbroker.yaml                  # Example config
├── go.mod
├── go.sum
├── Makefile
├── Dockerfile
└── README.md
```

---

## 11. Implementation Notes for Claude Code

### 11.1 Go Dependencies

```
github.com/slack-go/slack           # Slack SDK
github.com/mattn/go-sqlite3         # SQLite driver (CGO) or modernc.org/sqlite (pure Go)
github.com/prometheus/client_golang  # Metrics
gopkg.in/yaml.v3                    # Config parsing
github.com/rs/zerolog               # Structured logging
```

### 11.2 Python Dependencies

```
slack-sdk>=3.0
```

### 11.3 Key Implementation Priorities

1. **Start with the protocol package** — emoji constants, metadata struct, channel reference parser. Everything else depends on this.
2. **Build the state store** — SQLite schema, migrations, `Store` interface with methods for topics, subscriptions, and delivery log. This is the backbone of the new topology model.
3. **Build the publisher first** — simplest SDK component. Resolve channel name, post text to it.
4. **Build the consumer next** — poll `conversations.history`, filter by reactions, claim with `:eyes:`, read broker metadata from thread reply, invoke handler, ACK/NACK.
5. **Build the topology commands** — `/smq topic`, `/smq subscribe`, `/smq unsubscribe`, `/smq dlq`. These write to the state store and are needed before fan-out works.
6. **Build the broker fan-out** — watch registered topic channels (Socket Mode preferred), copy message text verbatim to subscribed queues, post metadata thread reply, add `:package:`, write to delivery log.
7. **Add timeout tracking** — query delivery log for in-flight messages. Goroutine sweeps for expired entries.
8. **Add DLQ routing** — on NACK reaction or max attempts, add `:skull:`. If a DLQ is configured for the subscription, copy the message there.
9. **Add the control plane UI** — `/smq status`, `/smq inspect`, `/smq topology`, App Home. Start with Block Kit status, then add modals.
10. **Add notifications and digests** — lifecycle event posts to the control channel, stall warnings, daily digest via `chat.scheduleMessage`.
11. **Add metrics** — instrument all the above with Prometheus counters/histograms.
12. **Add polish** — channel bookmarks, channel topic/description management, pinned status dashboard.

### 11.4 Testing Strategy

- **Unit tests**: Protocol parsing, channel name resolution, message filtering logic.
- **Integration tests**: Use a dedicated Slack workspace (or Slack's sandbox). Create real channels, post real messages, verify reactions.
- **Mock tests**: Mock the Slack API client for broker logic tests without hitting Slack.

### 11.5 Race Condition: Competitive Consumption

Multiple consumers in the same group will race to claim messages. The `:eyes:` reaction acts as a distributed lock:

1. Consumer reads message without `:eyes:`.
2. Consumer calls `reactions.add("eyes", ...)`.
3. If another consumer already added `:eyes:`, the API returns `already_reacted` — but only for the same user. Since all consumers share the bot token, true competitive consumption requires a workaround.

**Workaround options (pick one during implementation):**

- **Option A (Recommended):** Each consumer instance has its own Slack bot token (separate Slack app per instance). `:eyes:` from different bots is distinguishable.
- **Option B:** Use a Slack message thread reply as a claim. Consumer posts a claim reply; first reply wins. Other consumers check for existing replies before processing.
- **Option C:** Use external coordination (Redis lock, etc.) — but this defeats the joke.

Option B is the most "Slack-native" and keeps the spirit of the project. Spec it as:

```
Consumer posts thread reply: {"smq_claim": "consumer-instance-id", "claimed_at": "..."}
Consumer checks for existing claim replies before processing.
First claim reply (by Slack ts) wins.
```

---

## 12. Example Walkthrough

### Setup (one-time, via Slack)

```
/smq topic #order-events
/smq subscribe #billing to #order-events
/smq subscribe #audit-log to #order-events
/smq dlq #billing-failures for #billing
```

### Publish (Go)

```go
pub, _ := smq.NewPublisher(slackClient, "order-events")
pub.Publish(ctx, "Order ORD-9042 confirmed — $149.99, shipping to Melbourne")
```

### Publish (just a human)

Someone types into `#order-events`:

> Order ORD-9042 confirmed — $149.99, shipping to Melbourne

That works too. The broker doesn't care who posted it or what it says.

### Consume (Python)

```python
from pyslackmq import Consumer

def handle(delivery):
    try:
        print(f"Got message: {delivery.text}")
        # ... do work ...
        delivery.ack()
    except Exception as e:
        print(f"Failed: {e}")
        delivery.nack()

consumer = Consumer(slack_client, channel="billing")
consumer.consume(handler=handle)
```

### What Happens in Slack

```
#order-events (topic)
  ┌──────────────────────────────────────────────────────────┐
  │ Order ORD-9042 confirmed — $149.99, shipping to Melbourne│
  └──────────────────────────────────────────────────────────┘

#billing (queue, subscribed to #order-events)
  ┌──────────────────────────────────────────────────────────┐
  │ Order ORD-9042 confirmed — $149.99, shipping to Melbourne│
  │                                                          │
  │  📦  👀  👍                                              │
  │                                                          │
  │  └─ 🧵 {"smq_meta":true,                                │
  │         "source_channel":"C0123ORDER",                   │
  │         "source_ts":"1711000530.000100","attempt":1}     │
  └──────────────────────────────────────────────────────────┘

#audit-log (queue, subscribed to #order-events, NO DLQ configured)
  ┌──────────────────────────────────────────────────────────┐
  │ Order ORD-9042 confirmed — $149.99, shipping to Melbourne│
  │                                                          │
  │  📦  👀  👎  💀                                          │
  │  ↑ message stays here — no DLQ to copy it to             │
  │                                                          │
  │  └─ 🧵 {"smq_meta":true,                                │
  │         "source_channel":"C0123ORDER",                   │
  │         "source_ts":"1711000530.000100","attempt":3}     │
  └──────────────────────────────────────────────────────────┘

  (If #audit-log DID have a DLQ configured, e.g. via
   /smq dlq #audit-log-failures for #audit-log
   the message would also be copied there — same as how
   #billing-failures works below.)

#billing-failures (DLQ for #billing — explicitly configured)
  ┌──────────────────────────────────────────────────────────┐
  │ Order ORD-9099 confirmed — $82.50, shipping to Sydney    │
  │                                                          │
  │  📦                                                      │
  │                                                          │
  │  └─ 🧵 {"smq_meta":true,                                │
  │         "source_channel":"C0123ORDER",                   │
  │         "source_ts":"1711000899.000200","attempt":3,     │
  │         "dead_lettered":true,"reason":"max_attempts"}    │
  └──────────────────────────────────────────────────────────┘
```

---

## 13. Future Considerations (Out of Scope for v0.1)

- **Message filtering** — Consumers subscribe with a filter expression matched against message text.
- **Delayed delivery** — Publish with a delay; broker holds and delivers later.
- **Priority queues** — Use Slack message pinning or a thread-reply priority marker with broker-side ordering.
- **Structured envelope mode** — Optional opt-in JSON envelope format for applications that want headers, content types, and application-level message IDs.
- **Exactly-once delivery** — Transactional outbox pattern, likely requiring external state.
- **Multi-workspace federation** — Topics spanning Slack Connect channels.
- **Slack Workflow integration** — Trigger Slack workflows from SlackMQ events.
- **Web UI** — Dashboard for inspecting topics, queues, DLQs, and delivery state. (Could itself be a Slack canvas.)

---

## 14. License

TBD — but the real license is the look on your colleagues' faces when they realise `#deployments` has emoji-driven delivery semantics now.
