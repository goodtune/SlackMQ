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

// setupTrackerTest creates a Tracker with a fake Slack server, in-memory store,
// and a pre-populated delivery record.
func setupTrackerTest(t *testing.T) (*Tracker, *EventBus, *fakeslack.FakeSlack, state.Store, string) {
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
	tracker := NewTracker(client, store, bus, dl, logger)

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

	// Create a message in the queue (via fake).
	queueTS := fake.UserPost("C_QUEUE", "UBOT", "test message")
	drainFakeEvents(fake, 1)

	// Record a delivery in the store.
	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000001",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	return tracker, bus, fake, store, queueTS
}

func TestTracker_EyesReaction_ClaimAndLock(t *testing.T) {
	tracker, bus, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	events := bus.Subscribe("test", 10)

	// Simulate :eyes: reaction.
	err := tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// Verify :lock: was added.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasLock := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionLocked {
			hasLock = true
		}
	}
	if !hasLock {
		t.Fatal("expected :lock: reaction after :eyes:")
	}

	// Verify delivery status is now 'locked'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "locked" {
		t.Fatalf("expected status 'locked', got %q", delivery.Status)
	}
	if delivery.ClaimedBy != "U_CONSUMER" {
		t.Fatalf("expected claimed_by 'U_CONSUMER', got %q", delivery.ClaimedBy)
	}

	// Verify EventClaimed and EventLocked emitted.
	var claimed, locked bool
	timeout := time.After(time.Second)
	for !(claimed && locked) {
		select {
		case evt := <-events:
			switch evt.Type {
			case EventClaimed:
				claimed = true
			case EventLocked:
				locked = true
			}
		case <-timeout:
			t.Fatalf("timed out (claimed=%v, locked=%v)", claimed, locked)
		}
	}
}

func TestTracker_ThumbsUp_Acked(t *testing.T) {
	tracker, bus, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	// First claim and lock the message.
	err := tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 5)

	events := bus.Subscribe("test", 10)

	// Simulate :thumbsup: reaction.
	err = tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionAcked, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	// Verify delivery status is now 'acked'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "acked" {
		t.Fatalf("expected status 'acked', got %q", delivery.Status)
	}

	// Verify EventAcked emitted.
	select {
	case evt := <-events:
		if evt.Type != EventAcked {
			t.Fatalf("expected EventAcked, got %q", evt.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for EventAcked")
	}
}

func TestTracker_ThumbsDown_DeadLetter(t *testing.T) {
	tracker, bus, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	// First claim and lock.
	err := tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}
	drainFakeEvents(fake, 5)

	events := bus.Subscribe("test", 10)

	// Simulate :thumbsdown: reaction.
	err = tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionNacked, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// Verify delivery status is now 'deadlettered'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "deadlettered" {
		t.Fatalf("expected status 'deadlettered', got %q", delivery.Status)
	}

	// Verify :skull: reaction added.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasSkull := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDeadLettered {
			hasSkull = true
		}
	}
	if !hasSkull {
		t.Fatal("expected :skull: reaction after NACK")
	}

	// Verify EventNacked and EventDeadLettered emitted.
	var nacked, deadLettered bool
	timeout := time.After(time.Second)
	for !(nacked && deadLettered) {
		select {
		case evt := <-events:
			switch evt.Type {
			case EventNacked:
				nacked = true
			case EventDeadLettered:
				deadLettered = true
			}
		case <-timeout:
			t.Fatalf("timed out (nacked=%v, deadLettered=%v)", nacked, deadLettered)
		}
	}
}

func TestTracker_UnknownReaction_Ignored(t *testing.T) {
	tracker, _, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	// Unknown reaction should be ignored without error.
	err := tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, "tada", "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// Delivery status should still be 'delivered'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected status 'delivered' after unknown reaction, got %q", delivery.Status)
	}
}

func TestTracker_EyesRemoval_BeforeLock(t *testing.T) {
	tracker, _, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	// Manually set status to 'claimed' (simulating the window between :eyes: and :lock:).
	err := store.UpdateDeliveryStatus(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE", "claimed")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// Remove :eyes:.
	err = tracker.HandleReactionRemoved(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	// Status should revert to 'delivered'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected status 'delivered' after :eyes: removal, got %q", delivery.Status)
	}
}

func TestTracker_EyesRemoval_AfterLock_Ignored(t *testing.T) {
	tracker, _, fake, store, queueTS := setupTrackerTest(t)
	ctx := context.Background()

	// First claim and lock the message.
	err := tracker.HandleReactionAdded(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 5)

	// Remove :eyes: after :lock: has been added.
	err = tracker.HandleReactionRemoved(ctx, "C_QUEUE", queueTS, protocol.ReactionClaimed, "U_CONSUMER")
	if err != nil {
		t.Fatal(err)
	}

	// Status should still be 'locked'.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "locked" {
		t.Fatalf("expected status 'locked' after :eyes: removal (post-lock), got %q", delivery.Status)
	}
}
