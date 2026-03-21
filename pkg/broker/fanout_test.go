package broker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// setupFanOutTest creates a FanOut with a fake Slack server and in-memory store.
func setupFanOutTest(t *testing.T) (*FanOut, *EventBus, *fakeslack.FakeSlack, state.Store, *slack.Client) {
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
	fo := NewFanOut(client, store, bus, logger)

	return fo, bus, fake, store, client
}

func TestFanOut_SingleSubscriber(t *testing.T) {
	fo, bus, fake, store, _ := setupFanOutTest(t)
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

	// Subscribe to events.
	events := bus.Subscribe("test", 10)

	// Fan out a message.
	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000001", "Order ORD-1234", nil)
	if err != nil {
		t.Fatal(err)
	}

	// Drain fake events.
	drainFakeEvents(fake, 5)

	// Verify message was posted to queue.
	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message in queue, got %d", len(msgs))
	}
	if msgs[0].Text != "Order ORD-1234" {
		t.Fatalf("expected message text 'Order ORD-1234', got %q", msgs[0].Text)
	}

	// Verify :package: reaction was added.
	reactions := fake.GetReactions("C_QUEUE", msgs[0].TS)
	found := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDelivered {
			found = true
		}
	}
	if !found {
		t.Fatal("expected :package: reaction on queue message")
	}

	// Verify thread reply with metadata.
	replies := fake.GetThreadReplies("C_QUEUE", msgs[0].TS)
	if len(replies) != 1 {
		t.Fatalf("expected 1 thread reply, got %d", len(replies))
	}
	meta, err := protocol.ParseBrokerMetadata(replies[0].Text)
	if err != nil {
		t.Fatalf("failed to parse metadata: %v", err)
	}
	if meta.SourceChannel != "C_TOPIC" {
		t.Fatalf("expected source channel C_TOPIC, got %q", meta.SourceChannel)
	}
	if meta.SourceTS != "1700000000.000001" {
		t.Fatalf("expected source ts, got %q", meta.SourceTS)
	}
	if meta.Attempt != 1 {
		t.Fatalf("expected attempt 1, got %d", meta.Attempt)
	}

	// Verify delivery record in store.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery == nil {
		t.Fatal("expected delivery record in store")
	}
	if delivery.Status != "delivered" {
		t.Fatalf("expected status 'delivered', got %q", delivery.Status)
	}

	// Verify events emitted: EventDelivered then EventPublished.
	var delivered, published bool
	timeout := time.After(time.Second)
	for !(delivered && published) {
		select {
		case evt := <-events:
			switch evt.Type {
			case EventDelivered:
				delivered = true
				if evt.QueueChannel != "C_QUEUE" {
					t.Fatalf("expected queue channel C_QUEUE, got %q", evt.QueueChannel)
				}
			case EventPublished:
				published = true
				if evt.TopicChannel != "C_TOPIC" {
					t.Fatalf("expected topic channel C_TOPIC, got %q", evt.TopicChannel)
				}
			}
		case <-timeout:
			t.Fatalf("timed out waiting for events (delivered=%v, published=%v)", delivered, published)
		}
	}
}

func TestFanOut_MultipleSubscribers(t *testing.T) {
	fo, _, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_Q1", "billing")
	fake.CreateChannel("C_Q2", "analytics")
	fake.CreateChannel("C_Q3", "audit")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct{ id, name string }{
		{"C_Q1", "billing"}, {"C_Q2", "analytics"}, {"C_Q3", "audit"},
	} {
		if err := store.AddSubscription(ctx, "C_TOPIC", q.id, q.name, "U_ADMIN"); err != nil {
			t.Fatal(err)
		}
	}

	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000010", "multi-sub test", nil)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// Each queue should have exactly 1 message.
	for _, q := range []string{"C_Q1", "C_Q2", "C_Q3"} {
		msgs := fake.GetMessages(q)
		if len(msgs) != 1 {
			t.Fatalf("queue %s: expected 1 message, got %d", q, len(msgs))
		}
		if msgs[0].Text != "multi-sub test" {
			t.Fatalf("queue %s: expected text 'multi-sub test', got %q", q, msgs[0].Text)
		}
	}
}

func TestFanOut_PausedSubscription(t *testing.T) {
	fo, _, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_Q1", "billing")
	fake.CreateChannel("C_Q2", "paused-queue")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_Q1", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_Q2", "paused-queue", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Pause the second subscription.
	if err := store.SetPaused(ctx, "C_TOPIC", "C_Q2", true); err != nil {
		t.Fatal(err)
	}

	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000020", "pause test", nil)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	// Q1 should have the message.
	if msgs := fake.GetMessages("C_Q1"); len(msgs) != 1 {
		t.Fatalf("expected 1 message in Q1, got %d", len(msgs))
	}

	// Q2 (paused) should have no messages.
	if msgs := fake.GetMessages("C_Q2"); len(msgs) != 0 {
		t.Fatalf("expected 0 messages in paused Q2, got %d", len(msgs))
	}
}

func TestFanOut_Deduplication(t *testing.T) {
	fo, _, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Fan out the same message twice.
	for i := 0; i < 2; i++ {
		err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000030", "dedup test", nil)
		if err != nil {
			t.Fatal(err)
		}
	}

	drainFakeEvents(fake, 10)

	// Should only have 1 message (deduplicated).
	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message (deduplicated), got %d", len(msgs))
	}
}

func TestFanOut_MetadataThreadReply(t *testing.T) {
	fo, _, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000040", "meta test", nil)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}

	replies := fake.GetThreadReplies("C_QUEUE", msgs[0].TS)
	if len(replies) != 1 {
		t.Fatalf("expected 1 thread reply, got %d", len(replies))
	}

	// Verify the thread reply is valid JSON metadata.
	var raw map[string]any
	if err := json.Unmarshal([]byte(replies[0].Text), &raw); err != nil {
		t.Fatalf("metadata reply is not valid JSON: %v", err)
	}
	if raw["smq_meta"] != true {
		t.Fatal("expected smq_meta: true in metadata reply")
	}
}

func TestFanOut_PackageReactionAdded(t *testing.T) {
	fo, _, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000050", "reaction test", nil)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	msgs := fake.GetMessages("C_QUEUE")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}

	reactions := fake.GetReactions("C_QUEUE", msgs[0].TS)
	hasPackage := false
	for _, r := range reactions {
		if r.Name == "package" {
			hasPackage = true
		}
	}
	if !hasPackage {
		t.Fatal("expected :package: reaction on queue message")
	}
}

func TestFanOut_EventsEmitted(t *testing.T) {
	fo, bus, fake, store, _ := setupFanOutTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	events := bus.Subscribe("test", 10)

	err := fo.HandleMessage(ctx, "C_TOPIC", "1700000000.000060", "events test", nil)
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	// Collect events.
	var eventTypes []EventType
	timeout := time.After(time.Second)
	for len(eventTypes) < 2 {
		select {
		case evt := <-events:
			eventTypes = append(eventTypes, evt.Type)
		case <-timeout:
			t.Fatalf("timed out waiting for events, got %v", eventTypes)
		}
	}

	// Should have EventDelivered and EventPublished.
	hasDelivered := false
	hasPublished := false
	for _, et := range eventTypes {
		if et == EventDelivered {
			hasDelivered = true
		}
		if et == EventPublished {
			hasPublished = true
		}
	}
	if !hasDelivered {
		t.Fatal("expected EventDelivered event")
	}
	if !hasPublished {
		t.Fatal("expected EventPublished event")
	}
}

// drainFakeEvents reads and discards events from the fake Slack server.
func drainFakeEvents(fake *fakeslack.FakeSlack, n int) {
	for i := 0; i < n; i++ {
		select {
		case <-fake.Events():
		default:
			return
		}
	}
}
