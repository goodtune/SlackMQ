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

func setupDeadLetterTest(t *testing.T) (*DeadLetter, *EventBus, *fakeslack.FakeSlack, state.Store) {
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

	return dl, bus, fake, store
}

func TestDeadLetter_WithDLQ(t *testing.T) {
	dl, bus, fake, store := setupDeadLetterTest(t)
	ctx := context.Background()

	// Set up topology with DLQ.
	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")
	fake.CreateChannel("C_DLQ", "billing-dlq")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDLQ(ctx, "C_QUEUE", "C_DLQ", "billing-dlq"); err != nil {
		t.Fatal(err)
	}

	// Create a message in the queue.
	queueTS := fake.UserPost("C_QUEUE", "UBOT", "failed payload")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000001",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   2,
		Status:    "locked",
		CreatedAt: time.Now().UTC(),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	events := bus.Subscribe("test", 10)

	// Route to dead letter.
	err := dl.Route(ctx, record, "nacked by consumer")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	// Verify :skull: was added to the original message.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasSkull := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDeadLettered {
			hasSkull = true
		}
	}
	if !hasSkull {
		t.Fatal("expected :skull: on original queue message")
	}

	// Verify the message was copied to DLQ.
	dlqMsgs := fake.GetMessages("C_DLQ")
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 message in DLQ, got %d", len(dlqMsgs))
	}
	if dlqMsgs[0].Text != "failed payload" {
		t.Fatalf("expected DLQ message text 'failed payload', got %q", dlqMsgs[0].Text)
	}

	// Verify :package: on DLQ message.
	dlqReactions := fake.GetReactions("C_DLQ", dlqMsgs[0].TS)
	hasPackage := false
	for _, r := range dlqReactions {
		if r.Name == protocol.ReactionDelivered {
			hasPackage = true
		}
	}
	if !hasPackage {
		t.Fatal("expected :package: on DLQ message")
	}

	// Verify metadata thread reply in DLQ.
	dlqReplies := fake.GetThreadReplies("C_DLQ", dlqMsgs[0].TS)
	if len(dlqReplies) != 1 {
		t.Fatalf("expected 1 thread reply in DLQ, got %d", len(dlqReplies))
	}
	meta, err := protocol.ParseBrokerMetadata(dlqReplies[0].Text)
	if err != nil {
		t.Fatalf("failed to parse DLQ metadata: %v", err)
	}
	if !meta.DeadLettered {
		t.Fatal("expected dead_lettered: true in DLQ metadata")
	}
	if meta.Reason != "nacked by consumer" {
		t.Fatalf("expected reason 'nacked by consumer', got %q", meta.Reason)
	}
	if meta.Attempt != 2 {
		t.Fatalf("expected attempt 2, got %d", meta.Attempt)
	}

	// Verify delivery status updated.
	delivery, err := store.GetDelivery(ctx, "1700000000.000001", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "deadlettered" {
		t.Fatalf("expected status 'deadlettered', got %q", delivery.Status)
	}

	// Verify EventDeadLettered emitted.
	timeout := time.After(time.Second)
	select {
	case evt := <-events:
		if evt.Type != EventDeadLettered {
			t.Fatalf("expected EventDeadLettered, got %q", evt.Type)
		}
		if evt.Detail["reason"] != "nacked by consumer" {
			t.Fatalf("expected reason 'nacked by consumer', got %v", evt.Detail["reason"])
		}
	case <-timeout:
		t.Fatal("timed out waiting for EventDeadLettered")
	}
}

func TestDeadLetter_WithoutDLQ(t *testing.T) {
	dl, bus, fake, store := setupDeadLetterTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	// No DLQ configured.

	queueTS := fake.UserPost("C_QUEUE", "UBOT", "no-dlq payload")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000010",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   1,
		Status:    "locked",
		CreatedAt: time.Now().UTC(),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	events := bus.Subscribe("test", 10)

	err := dl.Route(ctx, record, "no DLQ test")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 10)

	// :skull: should be on the message.
	reactions := fake.GetReactions("C_QUEUE", queueTS)
	hasSkull := false
	for _, r := range reactions {
		if r.Name == protocol.ReactionDeadLettered {
			hasSkull = true
		}
	}
	if !hasSkull {
		t.Fatal("expected :skull: even without DLQ")
	}

	// Delivery should be deadlettered.
	delivery, err := store.GetDelivery(ctx, "1700000000.000010", "C_TOPIC", "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if delivery.Status != "deadlettered" {
		t.Fatalf("expected status 'deadlettered', got %q", delivery.Status)
	}

	// EventDeadLettered emitted.
	timeout := time.After(time.Second)
	select {
	case evt := <-events:
		if evt.Type != EventDeadLettered {
			t.Fatalf("expected EventDeadLettered, got %q", evt.Type)
		}
	case <-timeout:
		t.Fatal("timed out waiting for EventDeadLettered")
	}
}

func TestDeadLetter_MetadataIncludesDeadLetterInfo(t *testing.T) {
	dl, _, fake, store := setupDeadLetterTest(t)
	ctx := context.Background()

	fake.CreateChannel("C_TOPIC", "orders")
	fake.CreateChannel("C_QUEUE", "billing")
	fake.CreateChannel("C_DLQ", "billing-dlq")

	if err := store.AddTopic(ctx, "C_TOPIC", "orders", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDLQ(ctx, "C_QUEUE", "C_DLQ", "billing-dlq"); err != nil {
		t.Fatal(err)
	}

	queueTS := fake.UserPost("C_QUEUE", "UBOT", "metadata test")
	drainFakeEvents(fake, 1)

	record := &state.DeliveryRecord{
		SourceTS:  "1700000000.000020",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   queueTS,
		Attempt:   3,
		Status:    "locked",
		CreatedAt: time.Now().UTC(),
	}
	if err := store.RecordDelivery(ctx, record); err != nil {
		t.Fatal(err)
	}

	err := dl.Route(ctx, record, "max retries exceeded")
	if err != nil {
		t.Fatal(err)
	}

	drainFakeEvents(fake, 20)

	dlqMsgs := fake.GetMessages("C_DLQ")
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}

	replies := fake.GetThreadReplies("C_DLQ", dlqMsgs[0].TS)
	if len(replies) != 1 {
		t.Fatalf("expected 1 thread reply, got %d", len(replies))
	}

	meta, err := protocol.ParseBrokerMetadata(replies[0].Text)
	if err != nil {
		t.Fatalf("failed to parse metadata: %v", err)
	}

	if !meta.DeadLettered {
		t.Fatal("expected dead_lettered: true")
	}
	if meta.Reason != "max retries exceeded" {
		t.Fatalf("expected reason 'max retries exceeded', got %q", meta.Reason)
	}
	if meta.SourceChannel != "C_TOPIC" {
		t.Fatalf("expected source_channel 'C_TOPIC', got %q", meta.SourceChannel)
	}
	if meta.SourceTS != "1700000000.000020" {
		t.Fatalf("expected source_ts '1700000000.000020', got %q", meta.SourceTS)
	}
	if meta.Attempt != 3 {
		t.Fatalf("expected attempt 3, got %d", meta.Attempt)
	}
}
