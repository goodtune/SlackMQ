# Python SDK

The Python SDK provides `Publisher` and `Consumer` classes for interacting with SlackMQ.

## Installation

```bash
pip install pyslackmq
```

Or install from source:

```bash
cd python
pip install -e ".[dev]"
```

## Publishing

```python
import os
from slack_sdk import WebClient
from pyslackmq import Publisher

client = WebClient(os.environ["SLACK_BOT_TOKEN"])
pub = Publisher(client, "order-events")

ts = pub.publish("Order ORD-9042 confirmed — $149.99, shipping to Melbourne")
print(f"Published message: ts={ts}")
```

## Consuming

```python
import os
from slack_sdk import WebClient
from pyslackmq import Consumer

client = WebClient(os.environ["SLACK_BOT_TOKEN"])
consumer = Consumer(client, "billing")

def handle(delivery):
    try:
        print(f"Received: {delivery.text} (attempt {delivery.attempt})")
        delivery.ack()
    except Exception as e:
        print(f"Failed: {e}")
        delivery.nack()

consumer.consume(handler=handle)
```

## Key Classes

### Publisher

- `Publisher(client, channel)` — create a publisher for a topic channel
- `publish(text) -> str` — post a message, returns the Slack timestamp

### Consumer

- `Consumer(client, channel)` — create a consumer for a queue channel
- `consume(handler)` — start consuming messages, calling `handler(delivery)` for each

### Delivery

- `text` — the message content
- `attempt` — current delivery attempt number
- `ack()` — acknowledge successful processing
- `nack()` — signal processing failure
