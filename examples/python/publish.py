import os

from slack_sdk import WebClient

from pyslackmq import Publisher

token = os.environ["SLACK_BOT_TOKEN"]
channel = os.environ.get("SMQ_TOPIC_CHANNEL", "order-events")

client = WebClient(token=token)
pub = Publisher(client, channel)

ts = pub.publish("Order ORD-9042 confirmed — $149.99, shipping to Melbourne")
print(f"Published message: ts={ts}")
