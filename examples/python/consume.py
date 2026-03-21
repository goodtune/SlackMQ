import os

from slack_sdk import WebClient

from pyslackmq import Consumer

token = os.environ["SLACK_BOT_TOKEN"]
channel = os.environ.get("SMQ_QUEUE_CHANNEL", "billing")

client = WebClient(token=token)
consumer = Consumer(client, channel)


def handle(delivery):
    try:
        print(f"Received: {delivery.text} (attempt {delivery.attempt})")
        delivery.ack()
    except Exception as e:
        print(f"Failed: {e}")
        delivery.nack()


print(f"Consuming from {channel}...")
consumer.consume(handler=handle)
