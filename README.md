<p align="center">
  <img src="docs/assets/logo.png" alt="SlackMQ" width="400">
</p>

<h1 align="center">SlackMQ</h1>

<p align="center">
  <strong>Message queue system using Slack as its transport layer.</strong>
</p>

<p align="center">
  Publish/subscribe semantics with fan-out, at-least-once delivery, consumer acknowledgement, and dead-letter routing — all backed by Slack channels, messages, and emoji reactions.
</p>

---

## Why

Because someone said "we basically use Slack as a message bus" and now we're calling their bluff.

## How It Works

1. **Topics** are Slack channels the broker watches for new messages
2. **Queues** are Slack channels that receive copies of topic messages
3. **Subscriptions** link topics to queues — messages fan out automatically
4. Consumers **claim** messages with emoji reactions, then **ACK** or **NACK**
5. Failed messages route to a **dead-letter queue** (optional)

Messages are opaque — SlackMQ imposes no structure on content. The protocol lives entirely in topology wiring and emoji reactions.

## Components

| Component | Description |
|-----------|-------------|
| **smqbroker** | Go service that orchestrates fan-out, tracks acknowledgements, and handles dead-letter routing |
| **smq-go** | Go client SDK for publishing and consuming |
| **smq-py** | Python client SDK for publishing and consuming |

## Quick Start

Register a topic and subscribe a queue using Slack slash commands:

```
/smq topic #deployments
/smq subscribe #ops-alerts to #deployments
```

Every message posted to `#deployments` is now automatically copied to `#ops-alerts` for consumers to process.

### Emoji Protocol

The delivery lifecycle is driven entirely by emoji reactions:

| Emoji | Meaning | Applied By |
|-------|---------|------------|
| :package: | Fan-out — message copied to subscriber queues | Broker |
| :eyes: | Claim — consumer is working on this message | Consumer |
| :lock: | Locked — broker confirms the claim | Broker |
| :thumbsup: | ACK — successfully processed | Consumer |
| :thumbsdown: | NACK — processing failed | Consumer |
| :repeat: | Redelivery — message is being retried | Broker |
| :skull: | Dead letter — all retries exhausted | Broker |

## Installation

### Docker

```bash
docker pull ghcr.io/goodtune/slackmq:latest

docker run -e SLACK_BOT_TOKEN=xoxb-... \
           -e SLACK_APP_TOKEN=xapp-... \
           -p 9090:9090 \
           ghcr.io/goodtune/slackmq:latest
```

### Pre-built Binaries

Download from [GitHub Releases](https://github.com/goodtune/SlackMQ/releases) for Linux, macOS, and Windows (amd64/arm64).

### Build from Source

Requires Go 1.25+:

```bash
git clone https://github.com/goodtune/SlackMQ.git
cd SlackMQ
make build
./bin/smqbroker --config smqbroker.yaml
```

## SDK Usage

### Go

```go
pub := publisher.New(slackClient, "C_TOPIC_ID")
pub.Publish(ctx, "deploy v2.3.1 rolling out")
```

```go
cons := consumer.New(slackClient, "C_QUEUE_ID")
cons.Consume(ctx, func(d consumer.Delivery) {
    log.Printf("got: %s", d.Text())
    d.Ack(ctx)
})
```

### Python

```python
pub = Publisher(slack_client, "C_TOPIC_ID")
pub.publish("deploy v2.3.1 rolling out")
```

```python
cons = Consumer(slack_client, "C_QUEUE_ID")
for delivery in cons.consume():
    print(delivery.text)
    delivery.ack()
```

## Slack App Setup

The broker requires a Slack app with **Socket Mode** enabled.

**Required Bot Token Scopes:**
`channels:history`, `channels:join`, `chat:write`, `reactions:read`, `reactions:write`, `commands`

**Required Event Subscriptions:**
`message.channels`, `reaction_added`, `reaction_removed`

## Documentation

Full documentation is available at **[goodtune.github.io/SlackMQ](https://goodtune.github.io/SlackMQ/)**, including:

- [Installation](docs/getting-started/installation.md)
- [Configuration](docs/getting-started/configuration.md)
- [Protocol](docs/protocol.md)
- [Go SDK](docs/sdks/go.md)
- [Python SDK](docs/sdks/python.md)
- [Deployment](docs/deployment.md)

## Specifications

- [Protocol Specification](docs/specs/protocol-spec.md) — full protocol definition (v0.1.0-draft)
- [Implementation Design](docs/specs/implementation-design.md) — approved architecture and design decisions

## License

See [LICENSE](LICENSE) for details.
