package broker

import (
	"testing"
	"time"
)

func TestEventBus_SubscribePublish(t *testing.T) {
	bus := NewEventBus()
	defer bus.Close()

	ch := bus.Subscribe("test", 10)

	evt := Event{
		Type:      EventPublished,
		MessageTS: "1700000000.000001",
	}
	bus.Publish(evt)

	select {
	case received := <-ch:
		if received.Type != EventPublished {
			t.Fatalf("expected event type %q, got %q", EventPublished, received.Type)
		}
		if received.MessageTS != "1700000000.000001" {
			t.Fatalf("expected message ts %q, got %q", "1700000000.000001", received.MessageTS)
		}
		if received.Timestamp.IsZero() {
			t.Fatal("expected non-zero timestamp")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}
}

func TestEventBus_MultipleSubscribers(t *testing.T) {
	bus := NewEventBus()
	defer bus.Close()

	ch1 := bus.Subscribe("sub1", 10)
	ch2 := bus.Subscribe("sub2", 10)
	ch3 := bus.Subscribe("sub3", 10)

	evt := Event{Type: EventDelivered, MessageTS: "1700000000.000002"}
	bus.Publish(evt)

	for _, tc := range []struct {
		name string
		ch   <-chan Event
	}{
		{"sub1", ch1},
		{"sub2", ch2},
		{"sub3", ch3},
	} {
		select {
		case received := <-tc.ch:
			if received.Type != EventDelivered {
				t.Fatalf("%s: expected event type %q, got %q", tc.name, EventDelivered, received.Type)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s: timed out waiting for event", tc.name)
		}
	}
}

func TestEventBus_PublishNonBlocking(t *testing.T) {
	bus := NewEventBus()
	defer bus.Close()

	// Create subscriber with buffer size 1.
	ch := bus.Subscribe("slow", 1)

	// Publish two events. The first should be buffered; the second should be dropped.
	bus.Publish(Event{Type: EventPublished, MessageTS: "first"})
	bus.Publish(Event{Type: EventDelivered, MessageTS: "second"})

	// Should only receive the first event.
	select {
	case received := <-ch:
		if received.MessageTS != "first" {
			t.Fatalf("expected first event, got %q", received.MessageTS)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}

	// Channel should be empty (second event was dropped).
	select {
	case evt := <-ch:
		t.Fatalf("expected no more events, got %+v", evt)
	default:
		// OK -- channel is empty as expected.
	}
}

func TestEventBus_Unsubscribe(t *testing.T) {
	bus := NewEventBus()
	defer bus.Close()

	ch := bus.Subscribe("test", 10)
	bus.Unsubscribe("test")

	// Channel should be closed.
	_, ok := <-ch
	if ok {
		t.Fatal("expected channel to be closed after unsubscribe")
	}

	// Publishing after unsubscribe should not panic.
	bus.Publish(Event{Type: EventAcked})
}

func TestEventBus_Close(t *testing.T) {
	bus := NewEventBus()

	ch1 := bus.Subscribe("sub1", 10)
	ch2 := bus.Subscribe("sub2", 10)

	bus.Close()

	// Both channels should be closed.
	for _, tc := range []struct {
		name string
		ch   <-chan Event
	}{
		{"sub1", ch1},
		{"sub2", ch2},
	} {
		_, ok := <-tc.ch
		if ok {
			t.Fatalf("%s: expected channel to be closed", tc.name)
		}
	}

	// Publishing after close should not panic.
	bus.Publish(Event{Type: EventAcked})

	// Double close should not panic.
	bus.Close()
}

func TestEventBus_TimestampAutoFilled(t *testing.T) {
	bus := NewEventBus()
	defer bus.Close()

	ch := bus.Subscribe("test", 10)

	before := time.Now().UTC()
	bus.Publish(Event{Type: EventPublished})
	after := time.Now().UTC()

	select {
	case received := <-ch:
		if received.Timestamp.Before(before) || received.Timestamp.After(after) {
			t.Fatalf("timestamp %v not between %v and %v", received.Timestamp, before, after)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}
}
