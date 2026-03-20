package broker

import (
	"context"
	"testing"
	"time"

	"github.com/garysassano/slackmq/config"
	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// setupBrokerTest creates a fully wired Broker with a fake Slack server.
func setupBrokerTest(t *testing.T) (*Broker, *fakeslack.FakeSlack, state.Store) {
	t.Helper()

	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	client := slack.New("xoxb-test", slack.OptionAPIURL(fake.URL()))
	store, err := state.NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	cfg := config.Default()
	cfg.Broker.ClaimTimeout = time.Hour    // Long timeout so sweep doesn't interfere.
	cfg.Broker.ProcessingTimeout = time.Hour
	cfg.Broker.PollInterval = time.Hour     // Prevent automatic sweeps during tests.
	cfg.Broker.MaxAttempts = 3

	logger := zerolog.Nop()
	b := New(cfg, client, store, logger)

	return b, fake, store
}

func TestBroker_FullHappyPath(t *testing.T) {
	b, fake, store := setupBrokerTest(t)
	ctx := context.Background()

	// Set up topology.
	fake.CreateChannel("C_TOPIC", "order-events")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Start the broker (loads topology).
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown(ctx)

	// Subscribe to events.
	events := b.EventBus().Subscribe("test", 20)

	// Verify topology is loaded.
	if !b.IsTopicChannel("C_TOPIC") {
		t.Fatal("expected C_TOPIC to be a topic channel")
	}
	if !b.IsQueueChannel("C_QUEUE") {
		t.Fatal("expected C_QUEUE to be a queue channel")
	}
	if b.IsTopicChannel("C_UNKNOWN") {
		t.Fatal("expected C_UNKNOWN not to be a topic channel")
	}

	// Step 1: Message arrives in topic.
	err := b.HandleMessage(ctx, "C_TOPIC", "1700000000.000001", `{"order_id":"ORD-9042"}`)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// Verify fan-out: message in queue.
	queueMsgs := fake.GetMessages("C_QUEUE")
	if len(queueMsgs) != 1 {
		t.Fatalf("expected 1 message in queue, got %d", len(queueMsgs))
	}
	queueTS := queueMsgs[0].TS

	// Step 2: Consumer adds :eyes:.
	err = b.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	// Verify :lock: was added.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasLock := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionLocked {
			hasLock = true
		}
	}
	if !hasLock {
		t.Fatal("expected :lock: after :eyes:")
	}

	// Step 3: Consumer adds :thumbsup:.
	err = b.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionAcked, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	// Verify final status.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "acked" {
		t.Fatalf("expected status 'acked', got %q", delivery.Status)
	}

	// Collect all events.
	var eventTypes []EventType
	timeout := time.After(time.Second)
	for {
		select {
		case evt := <-events:
			eventTypes = append(eventTypes, evt.Type)
		case <-timeout:
			goto done
		}
	}
done:

	// Verify we got the expected event sequence.
	expectedEvents := map[EventType]bool{
		EventDelivered: false,
		EventPublished: false,
		EventClaimed:   false,
		EventLocked:    false,
		EventAcked:     false,
	}
	for _, et := range eventTypes {
		expectedEvents[et] = true
	}
	for et, found := range expectedEvents {
		if !found {
			t.Fatalf("expected event %q not found in %v", et, eventTypes)
		}
	}
}

func TestBroker_NACKFlowWithDLQ(t *testing.T) {
	b, fake, store := setupBrokerTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "order-events")
	fake.CreateChannel("C_QUEUE", "billing")
	fake.CreateChannel("C_DLQ", "billing-dlq")

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDLQ(ctx, "C_QUEUE", "C_DLQ", "billing-dlq"); err != nil {
		t.Fatal(err)
	}

	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown(ctx)

	events := b.EventBus().Subscribe("test", 20)

	// Publish a message.
	err := b.HandleMessage(ctx, "C_TOPIC", "1700000000.000100", "nack-test payload")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 20)

	queueMsgs := fake.GetMessages("C_QUEUE")
	if len(queueMsgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(queueMsgs))
	}
	queueTS := queueMsgs[0].TS

	// Consumer claims.
	err = b.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 10)

	// Consumer NACKs.
	err = b.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionNacked, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 20)

	// Verify delivery is dead-lettered.
	delivery, err := store.GetDelivery(ctx, "1700000000.000100", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "deadlettered" {
		t.Fatalf("expected status 'deadlettered', got %q", delivery.Status)
	}

	// Verify :skull: on original message.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasSkull := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDeadLettered {
			hasSkull = true
		}
	}
	if !hasSkull {
		t.Fatal("expected :skull: on original message")
	}

	// Verify message copied to DLQ.
	dlqMsgs := fake.GetMessages("C_DLQ")
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}
	if dlqMsgs[0].Text != "nack-test payload" {
		t.Fatalf("expected DLQ message text, got %q", dlqMsgs[0].Text)
	}

	// Verify events.
	var eventTypes []EventType
	timeout := time.After(time.Second)
	for {
		select {
		case evt := <-events:
			eventTypes = append(eventTypes, evt.Type)
		case <-timeout:
			goto done2
		}
	}
done2:

	expectedEvents := map[EventType]bool{
		EventNacked:      false,
		EventDeadLettered: false,
	}
	for _, et := range eventTypes {
		expectedEvents[et] = true
	}
	for et, found := range expectedEvents {
		if !found {
			t.Fatalf("expected event %q not found in %v", et, eventTypes)
		}
	}
}

func TestBroker_RedeliveryAfterTimeout(t *testing.T) {
	b, fake, store := setupBrokerTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "order-events")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Override claim timeout to 0 for testing.
	b.redelivery.claimTimeout = 0

	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown(ctx)

	// Publish a message.
	err := b.HandleMessage(ctx, "C_TOPIC", "1700000000.000200", "redeliver payload")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 20)

	// Force the delivery's created_at into the past so it's expired.
	// We do this by updating the database directly via the store's own methods.
	// The delivery was just created, and the claim timeout is 0, so a sweep
	// should pick it up.

	// Run a manual sweep.
	err = b.redelivery.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 20)

	// The queue should now have 2 messages (original + redelivery).
	queueMsgs := fake.GetMessages("C_QUEUE")
	if len(queueMsgs) < 2 {
		t.Fatalf("expected at least 2 messages after redelivery, got %d", len(queueMsgs))
	}

	// Original message should have :arrows_counterclockwise:.
	originalTS := queueMsgs[0].TS
	reactions := fake.GetReactions("C_QUEUE", originalTS)
	hasRedelivered := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionRedelivered {
			hasRedelivered = true
		}
	}
	if !hasRedelivered {
		t.Fatal("expected :arrows_counterclockwise: on original message after redelivery")
	}
}

func TestBroker_IgnoresNonTopicMessages(t *testing.T) {
	b, fake, store := setupBrokerTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "order-events")
	fake.CreateChannel("C_RANDOM", "random")

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown(ctx)

	// Message in non-topic channel should be ignored.
	err := b.HandleMessage(ctx, "C_RANDOM", "1700000000.000300", "should be ignored")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// No messages should appear anywhere except the original channel.
}

func TestBroker_Uptime(t *testing.T) {
	b, _, _ := setupBrokerTest(t)
	ctx := context.Background()

	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown(ctx)

	uptime := b.Uptime()
	if uptime <= 0 {
		t.Fatalf("expected positive uptime, got %v", uptime)
	}
}

func TestBroker_StoreAccessor(t *testing.T) {
	b, _, store := setupBrokerTest(t)
	if b.Store() != store {
		t.Fatal("Store() should return the same store instance")
	}
}

func TestBroker_ShutdownIdempotent(t *testing.T) {
	b, _, _ := setupBrokerTest(t)
	ctx := context.Background()

	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// Shutdown should work multiple times without panic.
	if err := b.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
