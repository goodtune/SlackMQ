package consumer_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/consumer"
	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/slack-go/slack"
)

// testSetup creates a fake Slack server with a queue channel and returns the
// client, fake server, and a function to simulate broker behavior (adding :lock:
// when :eyes: is seen).
func testSetup(t *testing.T) (*fakeslack.FakeSlack, *slack.Client) {
	t.Helper()
	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	fake.CreateChannel("C_QUEUE", "billing-queue")

	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))
	return fake, client
}

// simulateBroker runs a goroutine that watches for :eyes: reactions and responds with :lock:.
// Returns a cancel function and a counter of locks added.
func simulateBroker(fake *fakeslack.FakeSlack) (cancel func(), lockCount *atomic.Int32) {
	ctx, cancelFn := context.WithCancel(context.Background())
	count := &atomic.Int32{}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case evt, ok := <-fake.Events():
				if !ok {
					return
				}
				if re, ok := evt.(fakeslack.ReactionAddedEvent); ok && re.Reaction == protocol.ReactionClaimed {
					fake.AddReaction(re.Item.Channel, re.Item.TS, protocol.ReactionLocked, fake.BotUserID())
					count.Add(1)
				}
			}
		}
	}()

	return cancelFn, count
}

// drainEvents reads and discards events from the fake server's event channel.
func drainEvents(f *fakeslack.FakeSlack, n int) {
	for i := 0; i < n; i++ {
		select {
		case <-f.Events():
		default:
		}
	}
}

// postQueueMessage simulates the broker delivering a message to the queue:
// posts the message, posts broker metadata as a thread reply, and adds :package:.
func postQueueMessage(t *testing.T, fake *fakeslack.FakeSlack, client *slack.Client, text string, topicChannel string, topicTS string, attempt int) string {
	t.Helper()

	// Post the message to the queue channel
	_, queueTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText(text, false),
	)
	if err != nil {
		t.Fatalf("PostMessage to queue failed: %v", err)
	}
	drainEvents(fake, 1)

	// Post broker metadata as thread reply
	meta := &protocol.BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: topicChannel,
		SourceTS:      topicTS,
		Attempt:       attempt,
	}
	_, _, err = client.PostMessage("C_QUEUE",
		slack.MsgOptionText(meta.String(), false),
		slack.MsgOptionTS(queueTS),
	)
	if err != nil {
		t.Fatalf("PostMessage (meta thread) failed: %v", err)
	}
	drainEvents(fake, 1)

	// Add :package: reaction
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)

	return queueTS
}

func TestNewConsumer_WithChannelID(t *testing.T) {
	_, client := testSetup(t)

	c, err := consumer.NewConsumer(client, "C_QUEUE")
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}
	if c.QueueID() != "C_QUEUE" {
		t.Fatalf("expected queue ID C_QUEUE, got %q", c.QueueID())
	}
}

func TestNewConsumer_WithChannelName(t *testing.T) {
	_, client := testSetup(t)

	c, err := consumer.NewConsumer(client, "billing-queue")
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}
	if c.QueueID() != "C_QUEUE" {
		t.Fatalf("expected queue ID C_QUEUE, got %q", c.QueueID())
	}
}

func TestNewConsumer_ChannelNotFound(t *testing.T) {
	_, client := testSetup(t)

	_, err := consumer.NewConsumer(client, "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent channel")
	}
}

func TestNewConsumer_WithOptions(t *testing.T) {
	_, client := testSetup(t)

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithPollInterval(5*time.Second),
		consumer.WithLockWaitTimeout(30*time.Second),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}
	if c.QueueID() != "C_QUEUE" {
		t.Fatalf("expected queue ID C_QUEUE, got %q", c.QueueID())
	}
}

func TestQueueID(t *testing.T) {
	_, client := testSetup(t)

	c, err := consumer.NewConsumer(client, "C_QUEUE")
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}
	if c.QueueID() != "C_QUEUE" {
		t.Fatalf("expected C_QUEUE, got %q", c.QueueID())
	}
}

func TestConsumeBatch_EligibleMessage_HappyPath(t *testing.T) {
	fake, client := testSetup(t)

	// Post a delivered message to the queue
	queueTS := postQueueMessage(t, fake, client, "Order ORD-9042 confirmed", "C_TOPIC", "1700000000.000001", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	// Create consumer with fast polling for tests
	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithPollInterval(100*time.Millisecond),
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	// Consume batch
	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}

	d := deliveries[0]
	if d.Text != "Order ORD-9042 confirmed" {
		t.Fatalf("expected 'Order ORD-9042 confirmed', got %q", d.Text)
	}
	if d.SlackTS != queueTS {
		t.Fatalf("expected SlackTS %q, got %q", queueTS, d.SlackTS)
	}
	if d.TopicTS != "1700000000.000001" {
		t.Fatalf("expected TopicTS '1700000000.000001', got %q", d.TopicTS)
	}
	if d.Attempt != 1 {
		t.Fatalf("expected Attempt 1, got %d", d.Attempt)
	}
	if d.TopicChannel != "C_TOPIC" {
		t.Fatalf("expected TopicChannel 'C_TOPIC', got %q", d.TopicChannel)
	}
}

func TestConsumeBatch_IneligibleMessages_Skipped(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message that already has :eyes: (claimed by another consumer)
	_, claimedTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("already claimed", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	// Add :package: and :eyes:
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", claimedTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", claimedTS, protocol.ReactionClaimed, "U_OTHER")
	drainEvents(fake, 1)

	// Post a message that already has :thumbsup: (acked)
	_, ackedTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("already acked", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", ackedTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", ackedTS, protocol.ReactionAcked, "U_OTHER")
	drainEvents(fake, 1)

	// Post a message that already has :skull: (dead-lettered)
	_, dlqTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("dead-lettered", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", dlqTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", dlqTS, protocol.ReactionDeadLettered, "U_BROKER")
	drainEvents(fake, 1)

	// Post a message that already has :arrows_counterclockwise: (redelivered)
	_, redelivTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("redelivered", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", redelivTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", redelivTS, protocol.ReactionRedelivered, "U_BROKER")
	drainEvents(fake, 1)

	// Post a message without :package: (not delivered yet)
	_, _, err = client.PostMessage("C_QUEUE",
		slack.MsgOptionText("not delivered", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)

	// Start broker simulator (won't be needed but won't hurt)
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(1*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (all ineligible), got %d", len(deliveries))
	}
}

func TestConsumeBatch_AlreadyClaimed(t *testing.T) {
	fake, client := testSetup(t)

	// Post a delivered message
	_, queueTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("test message", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)

	// Add :package:
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)

	// The bot (which the consumer uses) will try to add :eyes:.
	// Pre-add :eyes: from the bot user so the consumer gets already_reacted.
	err = client.AddReaction(protocol.ReactionClaimed, slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (eyes) failed: %v", err)
	}
	drainEvents(fake, 1)

	// No broker simulator needed — the message already has :eyes: so it's ineligible.
	// But actually, :eyes: makes it ineligible at the filtering step. Let's test a
	// different scenario: what if the message appears eligible but claiming fails.
	// That can't happen with the fake server in the current setup because the filtering
	// step already catches :eyes:. The already_reacted path is for race conditions
	// where two consumers see the same eligible message simultaneously.

	// For this test, we verify that messages with :eyes: are filtered out.
	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(1*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (already claimed), got %d", len(deliveries))
	}
}

func TestConsumeBatch_LockTimeout(t *testing.T) {
	fake, client := testSetup(t)

	// Post a delivered message
	queueTS := postQueueMessage(t, fake, client, "test message", "C_TOPIC", "1700000000.000001", 1)
	_ = queueTS

	// Do NOT start the broker simulator — no :lock: will be added.
	// Drain events instead to prevent the channel from blocking.
	go func() {
		for range fake.Events() {
			// discard
		}
	}()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(500*time.Millisecond),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (lock timeout), got %d", len(deliveries))
	}
}

func TestDelivery_Ack(t *testing.T) {
	fake, client := testSetup(t)

	// Post a delivered message
	queueTS := postQueueMessage(t, fake, client, "test ack", "C_TOPIC", "1700000000.000001", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}

	// Ack the delivery
	err = deliveries[0].Ack(context.Background())
	if err != nil {
		t.Fatalf("Ack failed: %v", err)
	}

	// Drain the ack reaction event
	drainEvents(fake, 1)

	// Verify :thumbsup: was added
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	found := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionAcked {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected :thumbsup: reaction after Ack")
	}
}

func TestDelivery_Nack(t *testing.T) {
	fake, client := testSetup(t)

	// Post a delivered message
	queueTS := postQueueMessage(t, fake, client, "test nack", "C_TOPIC", "1700000000.000001", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}

	// Nack the delivery
	err = deliveries[0].Nack(context.Background())
	if err != nil {
		t.Fatalf("Nack failed: %v", err)
	}

	// Drain the nack reaction event
	drainEvents(fake, 1)

	// Verify :thumbsdown: was added
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	found := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionNacked {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected :thumbsdown: reaction after Nack")
	}
}

func TestConsumeBatch_MultipleBatch(t *testing.T) {
	fake, client := testSetup(t)

	// Post multiple delivered messages
	ts1 := postQueueMessage(t, fake, client, "message 1", "C_TOPIC", "1700000000.000001", 1)
	ts2 := postQueueMessage(t, fake, client, "message 2", "C_TOPIC", "1700000000.000002", 1)
	ts3 := postQueueMessage(t, fake, client, "message 3", "C_TOPIC", "1700000000.000003", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 3 {
		t.Fatalf("expected 3 deliveries, got %d", len(deliveries))
	}

	// Verify all three messages were delivered
	tsSet := map[string]bool{ts1: false, ts2: false, ts3: false}
	for _, d := range deliveries {
		if _, ok := tsSet[d.SlackTS]; ok {
			tsSet[d.SlackTS] = true
		}
	}
	for ts, found := range tsSet {
		if !found {
			t.Fatalf("expected delivery for ts %q", ts)
		}
	}
}

func TestConsumeBatch_BatchSizeLimit(t *testing.T) {
	fake, client := testSetup(t)

	// Post 5 delivered messages
	for i := 0; i < 5; i++ {
		postQueueMessage(t, fake, client, "message", "C_TOPIC", "1700000000.00000"+string(rune('1'+i)), 1)
	}

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	// Only request 2
	deliveries, err := c.ConsumeBatch(context.Background(), 2)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 2 {
		t.Fatalf("expected 2 deliveries (batch limit), got %d", len(deliveries))
	}
}

func TestConsume_ContextCancellation(t *testing.T) {
	fake, client := testSetup(t)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithPollInterval(50*time.Millisecond),
		consumer.WithLockWaitTimeout(1*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	var mu sync.Mutex
	var received []string

	err = c.Consume(ctx, func(ctx context.Context, d *consumer.Delivery) error {
		mu.Lock()
		received = append(received, d.Text)
		mu.Unlock()
		return d.Ack(ctx)
	})

	if err != context.DeadlineExceeded {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestConsume_ProcessesMessages(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message before starting the consumer
	postQueueMessage(t, fake, client, "consume me", "C_TOPIC", "1700000000.000001", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithPollInterval(50*time.Millisecond),
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var mu sync.Mutex
	var received []string

	err = c.Consume(ctx, func(ctx context.Context, d *consumer.Delivery) error {
		mu.Lock()
		received = append(received, d.Text)
		mu.Unlock()

		if err := d.Ack(ctx); err != nil {
			return err
		}

		// Cancel context after processing the first message
		cancel()
		return nil
	})

	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 received message, got %d", len(received))
	}
	if received[0] != "consume me" {
		t.Fatalf("expected 'consume me', got %q", received[0])
	}
}

func TestConsumeBatch_BrokerMetadataParsing(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message with specific metadata
	queueTS := postQueueMessage(t, fake, client, "test metadata", "C_ORDERS", "1700000000.000042", 3)
	_ = queueTS

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}

	d := deliveries[0]
	if d.TopicChannel != "C_ORDERS" {
		t.Fatalf("expected TopicChannel 'C_ORDERS', got %q", d.TopicChannel)
	}
	if d.TopicTS != "1700000000.000042" {
		t.Fatalf("expected TopicTS '1700000000.000042', got %q", d.TopicTS)
	}
	if d.Attempt != 3 {
		t.Fatalf("expected Attempt 3, got %d", d.Attempt)
	}
}

func TestConsumeBatch_NoMetadata(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message without broker metadata (no thread reply)
	_, queueTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("no metadata", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)

	// Add :package: only — no metadata thread reply
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}

	d := deliveries[0]
	// Without metadata, these fields should be zero values
	if d.TopicChannel != "" {
		t.Fatalf("expected empty TopicChannel, got %q", d.TopicChannel)
	}
	if d.TopicTS != "" {
		t.Fatalf("expected empty TopicTS, got %q", d.TopicTS)
	}
	if d.Attempt != 0 {
		t.Fatalf("expected Attempt 0, got %d", d.Attempt)
	}
}

func TestConsumeBatch_MixedEligibility(t *testing.T) {
	fake, client := testSetup(t)

	// Post an eligible message
	postQueueMessage(t, fake, client, "eligible message", "C_TOPIC", "1700000000.000001", 1)

	// Post an ineligible message (has :eyes:)
	_, ineligibleTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("ineligible - eyes", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", ineligibleTS))
	if err != nil {
		t.Fatalf("AddReaction failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", ineligibleTS, protocol.ReactionClaimed, "U_OTHER")
	drainEvents(fake, 1)

	// Post another eligible message
	postQueueMessage(t, fake, client, "another eligible", "C_TOPIC", "1700000000.000002", 1)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 2 {
		t.Fatalf("expected 2 deliveries (skipping ineligible), got %d", len(deliveries))
	}
}

func TestConsumeBatch_IneligibleWithLock(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message with :lock: (already locked)
	_, lockedTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("already locked", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", lockedTS))
	if err != nil {
		t.Fatalf("AddReaction failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", lockedTS, protocol.ReactionLocked, fake.BotUserID())
	drainEvents(fake, 1)

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(500*time.Millisecond),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (locked messages ineligible), got %d", len(deliveries))
	}
}

func TestConsumeBatch_IneligibleWithNack(t *testing.T) {
	fake, client := testSetup(t)

	// Post a message with :thumbsdown: (nacked)
	_, nackedTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText("already nacked", false),
	)
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	drainEvents(fake, 1)
	err = client.AddReaction(protocol.ReactionDelivered, slack.NewRefToMessage("C_QUEUE", nackedTS))
	if err != nil {
		t.Fatalf("AddReaction failed: %v", err)
	}
	drainEvents(fake, 1)
	fake.AddReaction("C_QUEUE", nackedTS, protocol.ReactionNacked, "U_CONSUMER")
	drainEvents(fake, 1)

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(500*time.Millisecond),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (nacked messages ineligible), got %d", len(deliveries))
	}
}

func TestConsumeBatch_EmptyQueue(t *testing.T) {
	_, client := testSetup(t)

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithLockWaitTimeout(500*time.Millisecond),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	deliveries, err := c.ConsumeBatch(context.Background(), 10)
	if err != nil {
		t.Fatalf("ConsumeBatch failed: %v", err)
	}

	if len(deliveries) != 0 {
		t.Fatalf("expected 0 deliveries (empty queue), got %d", len(deliveries))
	}
}

func TestConsume_FullLifecycle(t *testing.T) {
	fake, client := testSetup(t)

	// Start broker simulator
	cancelBroker, _ := simulateBroker(fake)
	defer cancelBroker()

	c, err := consumer.NewConsumer(client, "C_QUEUE",
		consumer.WithPollInterval(50*time.Millisecond),
		consumer.WithLockWaitTimeout(5*time.Second),
		consumer.WithLockPollInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var mu sync.Mutex
	var received []string

	// Start consuming in background
	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Consume(ctx, func(ctx context.Context, d *consumer.Delivery) error {
			mu.Lock()
			received = append(received, d.Text)
			mu.Unlock()

			if err := d.Ack(ctx); err != nil {
				return err
			}

			// After processing 2 messages, cancel
			mu.Lock()
			count := len(received)
			mu.Unlock()
			if count >= 2 {
				cancel()
			}
			return nil
		})
	}()

	// Post messages while consumer is running
	time.Sleep(50 * time.Millisecond) // Let consumer start polling
	postQueueMessage(t, fake, client, "first message", "C_TOPIC", "1700000000.000001", 1)
	time.Sleep(200 * time.Millisecond) // Give time for processing
	postQueueMessage(t, fake, client, "second message", "C_TOPIC", "1700000000.000002", 1)

	// Wait for consumer to finish
	err = <-errCh
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) < 2 {
		t.Fatalf("expected at least 2 received messages, got %d", len(received))
	}
}
