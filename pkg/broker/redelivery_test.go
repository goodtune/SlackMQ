package broker

import (
	"context"
	"testing"
	"time"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// setupRedeliveryTest creates a Redelivery engine with the given timeouts.
func setupRedeliveryTest(t *testing.T, claimTimeout, processingTimeout time.Duration, maxAttempts int) (
	*Redelivery, *EventBus, *fakeslack.FakeSlack, state.Store, *slack.Client,
) {
	t.Helper()

	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	client := slack.New("xoxb-test", slack.OptionAPIURL(fake.URL()))
	store, err := state.NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	bus := NewEventBus()
	t.Cleanup(bus.Close)

	logger := zerolog.Nop()
	dl := NewDeadLetter(client, store, bus, logger)
	fo := NewFanOut(client, store, bus, logger)
	redelivery := NewRedelivery(client, store, bus, fo, dl, logger, claimTimeout, processingTimeout, maxAttempts)

	return redelivery, bus, fake, store, client
}

func TestRedelivery_ClaimTimeout(t *testing.T) {
	// Set a very short claim timeout so we can trigger it immediately.
	redelivery, bus, fake, store, _ := setupRedeliveryTest(t, 0, time.Hour, 3)
	ctx := context.Background()

	// Set up topology.
	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Create a "delivered" message in the queue.
	queueTS := fake.UserPost("C_QUEUE", "UBOT", "order payload")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000001",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC().Add(-2 * time.Minute), // Created in the past.
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	events := bus.Subscribe("test", 10)

	// Run a sweep.
	err := redelivery.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// The delivery record is updated in-place: new queue_ts, attempt 2, status 'delivered'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected redelivered record status 'delivered', got %q", delivery.Status)
	}
	if delivery.Attempt != 2 {
		t.Fatalf("expected attempt 2, got %d", delivery.Attempt)
	}
	if delivery.QueueTS == queueTS {
		t.Fatal("expected new queue_ts after redelivery")
	}

	// :arrows_counterclockwise: should be on the old message.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasRedelivered := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionRedelivered {
			hasRedelivered = true
		}
	}
	if !hasRedelivered {
		t.Fatal("expected :arrows_counterclockwise: on old message")
	}

	// A new message should exist in the queue (the redelivery).
	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) < 2 {
		t.Fatalf("expected at least 2 messages (original + redelivery), got %d", len(msgs))
	}

	// EventRedelivered should be emitted.
	timeout := time.After(time.Second)
	select {
	case evt := <-events:
		if evt.Type != EventRedelivered {
			t.Fatalf("expected EventRedelivered, got %q", evt.Type)
		}
	case <-timeout:
		t.Fatal("timed out waiting for EventRedelivered")
	}
}

func TestRedelivery_ProcessingTimeout(t *testing.T) {
	// Set a very short processing timeout.
	redelivery, _, fake, store, _ := setupRedeliveryTest(t, time.Hour, 0, 3)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	queueTS := fake.UserPost("C_QUEUE", "UBOT", "locked payload")
	drainFakeEvents(fake, 1)

	claimedAt := time.Now().UTC().Add(-10 * time.Minute)
	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000002",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   1,
		Status:    "locked",
		ClaimedBy: "U_CONSUMER",
		ClaimedAt: &claimedAt,
		CreatedAt: time.Now().UTC().Add(-10 * time.Minute),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	err := redelivery.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// Delivery record is updated in-place with new queue_ts and attempt 2.
	delivery, err := store.GetDelivery(ctx, "1700000000.000002", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected redelivered record status 'delivered', got %q", delivery.Status)
	}
	if delivery.Attempt != 2 {
		t.Fatalf("expected attempt 2 after redelivery, got %d", delivery.Attempt)
	}
	if delivery.QueueTS == queueTS {
		t.Fatal("expected new queue_ts after redelivery")
	}
}

func TestRedelivery_MaxAttempts_DeadLetter(t *testing.T) {
	// Max attempts = 2, so attempt 2 should trigger dead letter.
	redelivery, bus, fake, store, _ := setupRedeliveryTest(t, 0, time.Hour, 2)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	queueTS := fake.UserPost("C_QUEUE", "UBOT", "max attempts payload")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000003",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   2, // Already at max.
		Status:    "delivered",
		CreatedAt: time.Now().UTC().Add(-5 * time.Minute),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	events := bus.Subscribe("test", 10)

	err := redelivery.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// Should have :skull: on the message (dead-lettered).
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasSkull := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDeadLettered {
			hasSkull = true
		}
	}
	if !hasSkull {
		t.Fatal("expected :skull: on max-attempt message")
	}

	// EventDeadLettered should be emitted (from deadletter.Route).
	timeout := time.After(time.Second)
	found := false
	for !found {
		select {
		case evt := <-events:
			if evt.Type == EventDeadLettered {
				found = true
			}
		case <-timeout:
			t.Fatal("timed out waiting for EventDeadLettered")
		}
	}
}

func TestRedelivery_NonExpired_NotTouched(t *testing.T) {
	// Large timeouts — nothing should be redelivered.
	redelivery, _, fake, store, _ := setupRedeliveryTest(t, time.Hour, time.Hour, 3)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	queueTS := fake.UserPost("C_QUEUE", "UBOT", "fresh payload")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000004",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(), // Just created — not expired.
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	err := redelivery.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	// Delivery should still be 'delivered' (untouched).
	delivery, err := store.GetDelivery(ctx, "1700000000.000004", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected status 'delivered' (not expired), got %q", delivery.Status)
	}

	// Only 1 message in the queue (no redelivery).
	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message (no redelivery), got %d", len(msgs))
	}
}
