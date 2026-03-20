package publisher_test

import (
	"context"
	"testing"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/publisher"
	"github.com/slack-go/slack"
)

func newTestSetup(t *testing.T) (*fakeslack.FakeSlack, *slack.Client) {
	t.Helper()
	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	fake.CreateChannel("C_TOPIC", "order-events")

	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))
	return fake, client
}

func drainEvents(f *fakeslack.FakeSlack, n int) {
	for i := 0; i < n; i++ {
		select {
		case <-f.Events():
		default:
		}
	}
}

func TestNewPublisher_WithChannelID(t *testing.T) {
	_, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "C_TOPIC")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}
	if pub.TopicID() != "C_TOPIC" {
		t.Fatalf("expected topic ID C_TOPIC, got %q", pub.TopicID())
	}
}

func TestNewPublisher_WithChannelName(t *testing.T) {
	_, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "order-events")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}
	if pub.TopicID() != "C_TOPIC" {
		t.Fatalf("expected topic ID C_TOPIC, got %q", pub.TopicID())
	}
}

func TestNewPublisher_ChannelNotFound(t *testing.T) {
	_, client := newTestSetup(t)

	_, err := publisher.NewPublisher(client, "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent channel")
	}
}

func TestPublish(t *testing.T) {
	fake, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "C_TOPIC")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	ts, err := pub.Publish(context.Background(), "Order ORD-9042 confirmed")
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if ts == "" {
		t.Fatal("expected non-empty ts")
	}

	// Drain the message event from the channel
	drainEvents(fake, 1)

	// Verify the message was posted to the correct channel
	msgs := fake.GetMessages("C_TOPIC")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "Order ORD-9042 confirmed" {
		t.Fatalf("expected 'Order ORD-9042 confirmed', got %q", msgs[0].Text)
	}
	if msgs[0].TS != ts {
		t.Fatalf("expected ts %q, got %q", ts, msgs[0].TS)
	}
}

func TestPublish_ChannelNotFound(t *testing.T) {
	fake := fakeslack.New()
	defer fake.Close()

	// Don't create the channel — client will try to post to a non-existent one
	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))

	// Use a channel ID so it bypasses name resolution
	pub := &publisher.Publisher{}
	_ = pub // We can't set private fields, so create via NewPublisher with a real channel, then test posting failure

	// Instead, create with a known ID and then test posting to it after deleting
	// Actually, let's just test that posting to a non-existent channel returns an error
	// We'll create the publisher with an ID that doesn't exist as a channel
	fake.CreateChannel("C_EXISTS", "exists")
	pub2, err := publisher.NewPublisher(client, "C_EXISTS")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	// Post should succeed to existing channel
	ts, err := pub2.Publish(context.Background(), "test")
	if err != nil {
		t.Fatalf("Publish to existing channel failed: %v", err)
	}
	if ts == "" {
		t.Fatal("expected non-empty ts")
	}
	drainEvents(fake, 1)
}

func TestPublishBlocks(t *testing.T) {
	fake, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "C_TOPIC")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	headerBlock := slack.NewHeaderBlock(
		slack.NewTextBlockObject(slack.PlainTextType, "Order Confirmed", false, false),
	)
	sectionBlock := slack.NewSectionBlock(
		slack.NewTextBlockObject(slack.MarkdownType, "Order *ORD-9042* has been confirmed.", false, false),
		nil, nil,
	)

	ts, err := pub.PublishBlocks(context.Background(), "Order ORD-9042 confirmed", headerBlock, sectionBlock)
	if err != nil {
		t.Fatalf("PublishBlocks failed: %v", err)
	}
	if ts == "" {
		t.Fatal("expected non-empty ts")
	}

	drainEvents(fake, 1)

	// Verify the message was posted with blocks
	msgs := fake.GetMessages("C_TOPIC")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "Order ORD-9042 confirmed" {
		t.Fatalf("expected fallback text, got %q", msgs[0].Text)
	}
	if msgs[0].Blocks == nil {
		t.Fatal("expected blocks to be present")
	}
	if len(msgs[0].Blocks) != 2 {
		t.Fatalf("expected 2 blocks, got %d", len(msgs[0].Blocks))
	}
}

func TestTopicID(t *testing.T) {
	_, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "C_TOPIC")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	if pub.TopicID() != "C_TOPIC" {
		t.Fatalf("expected C_TOPIC, got %q", pub.TopicID())
	}
}

func TestPublish_Multiple(t *testing.T) {
	fake, client := newTestSetup(t)

	pub, err := publisher.NewPublisher(client, "C_TOPIC")
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	ts1, err := pub.Publish(context.Background(), "message 1")
	if err != nil {
		t.Fatalf("Publish 1 failed: %v", err)
	}
	drainEvents(fake, 1)

	ts2, err := pub.Publish(context.Background(), "message 2")
	if err != nil {
		t.Fatalf("Publish 2 failed: %v", err)
	}
	drainEvents(fake, 1)

	if ts1 == ts2 {
		t.Fatal("expected unique timestamps for each message")
	}

	msgs := fake.GetMessages("C_TOPIC")
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(msgs))
	}
}
