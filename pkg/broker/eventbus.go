package broker

import (
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// EventType identifies the kind of broker lifecycle event.
type EventType string

const (
	EventPublished       EventType = "published"
	EventDelivered       EventType = "delivered"
	EventClaimed         EventType = "claimed"
	EventLocked          EventType = "locked"
	EventAcked           EventType = "acked"
	EventNacked          EventType = "nacked"
	EventRedelivered     EventType = "redelivered"
	EventDeadLettered    EventType = "dead_lettered"
	EventTopologyChanged EventType = "topology_changed"
)

// Event represents a broker lifecycle event published on the event bus.
type Event struct {
	Type         EventType      `json:"type"`
	Timestamp    time.Time      `json:"timestamp"`
	TopicChannel string         `json:"topic_channel,omitempty"`
	QueueChannel string         `json:"queue_channel,omitempty"`
	MessageTS    string         `json:"message_ts,omitempty"`
	MessageText  string         `json:"message_text,omitempty"`
	Detail       map[string]any `json:"detail,omitempty"`
}

// EventBus is an in-memory typed pub/sub within the broker process.
// Subscribers receive events on buffered channels. Publishing is non-blocking;
// if a subscriber's buffer is full the event is dropped for that subscriber.
type EventBus struct {
	mu          sync.RWMutex
	subscribers map[string]chan Event
	closed      bool
}

// NewEventBus creates a new EventBus.
func NewEventBus() *EventBus {
	return &EventBus{
		subscribers: make(map[string]chan Event),
	}
}

// Publish fans out the event to all subscribers. If a subscriber's buffer is
// full, the event is dropped for that subscriber and a warning is logged.
func (b *EventBus) Publish(event Event) {
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return
	}

	for name, ch := range b.subscribers {
		select {
		case ch <- event:
		default:
			log.Warn().
				Str("subscriber", name).
				Str("event_type", string(event.Type)).
				Msg("event bus: subscriber buffer full, dropping event")
		}
	}
}

// Subscribe registers a named subscriber and returns a read-only channel for
// receiving events. bufSize controls the channel buffer capacity.
func (b *EventBus) Subscribe(name string, bufSize int) <-chan Event {
	if bufSize < 1 {
		bufSize = 1
	}

	ch := make(chan Event, bufSize)

	b.mu.Lock()
	defer b.mu.Unlock()

	// If there is already a subscriber with this name, close the old channel.
	if old, ok := b.subscribers[name]; ok {
		close(old)
	}
	b.subscribers[name] = ch
	return ch
}

// Unsubscribe removes a named subscriber and closes its channel.
func (b *EventBus) Unsubscribe(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if ch, ok := b.subscribers[name]; ok {
		close(ch)
		delete(b.subscribers, name)
	}
}

// Close closes all subscriber channels and marks the bus as closed.
func (b *EventBus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}
	b.closed = true

	for name, ch := range b.subscribers {
		close(ch)
		delete(b.subscribers, name)
	}
}
