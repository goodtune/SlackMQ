package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/garysassano/slackmq/pkg/consumer"
	"github.com/slack-go/slack"
)

func main() {
	token := os.Getenv("SLACK_BOT_TOKEN")
	channel := os.Getenv("SMQ_QUEUE_CHANNEL")
	if token == "" || channel == "" {
		log.Fatal("SLACK_BOT_TOKEN and SMQ_QUEUE_CHANNEL must be set")
	}

	client := slack.New(token)
	cons, err := consumer.NewConsumer(client, channel)
	if err != nil {
		log.Fatalf("create consumer: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	fmt.Printf("Consuming from %s...\n", cons.QueueID())
	err = cons.Consume(ctx, func(ctx context.Context, d *consumer.Delivery) error {
		fmt.Printf("Received: %s (attempt %d, from %s)\n", d.Text, d.Attempt, d.TopicChannel)
		// Process the message...
		return d.Ack(ctx)
	})
	if err != nil && err != context.Canceled {
		log.Fatalf("consume: %v", err)
	}
	fmt.Println("Shutting down.")
}
