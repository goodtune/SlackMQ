package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/garysassano/slackmq/pkg/publisher"
	"github.com/slack-go/slack"
)

func main() {
	token := os.Getenv("SLACK_BOT_TOKEN")
	channel := os.Getenv("SMQ_TOPIC_CHANNEL") // e.g., "order-events" or "C0123ABCD"
	if token == "" || channel == "" {
		log.Fatal("SLACK_BOT_TOKEN and SMQ_TOPIC_CHANNEL must be set")
	}

	client := slack.New(token)
	pub, err := publisher.NewPublisher(client, channel)
	if err != nil {
		log.Fatalf("create publisher: %v", err)
	}

	ts, err := pub.Publish(context.Background(), "Order ORD-9042 confirmed — $149.99, shipping to Melbourne")
	if err != nil {
		log.Fatalf("publish: %v", err)
	}
	fmt.Printf("Published message: ts=%s topic=%s\n", ts, pub.TopicID())
}
