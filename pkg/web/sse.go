package web

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"github.com/garysassano/slackmq/pkg/broker"
)

// SSEClient represents a connected SSE client.
type SSEClient struct {
	ch   chan broker.Event
	done chan struct{}
}

// SSEBroadcaster manages SSE client connections and broadcasts events.
type SSEBroadcaster struct {
	mu      sync.RWMutex
	clients map[*SSEClient]bool
}

// NewSSEBroadcaster creates a new SSEBroadcaster.
func NewSSEBroadcaster() *SSEBroadcaster {
	return &SSEBroadcaster{
		clients: make(map[*SSEClient]bool),
	}
}

// Subscribe creates a new SSE client.
func (b *SSEBroadcaster) Subscribe() *SSEClient {
	client := &SSEClient{
		ch:   make(chan broker.Event, 64),
		done: make(chan struct{}),
	}
	b.mu.Lock()
	b.clients[client] = true
	b.mu.Unlock()
	return client
}

// Unsubscribe removes an SSE client and closes both its channels.
func (b *SSEBroadcaster) Unsubscribe(client *SSEClient) {
	b.mu.Lock()
	if _, ok := b.clients[client]; ok {
		delete(b.clients, client)
		close(client.done)
		close(client.ch)
	}
	b.mu.Unlock()
}

// Broadcast sends an event to all connected clients. Non-blocking: if a
// client's buffer is full the event is dropped for that client.
func (b *SSEBroadcaster) Broadcast(event broker.Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for client := range b.clients {
		select {
		case client.ch <- event:
		default:
			// Drop event for slow clients.
		}
	}
}

// Run starts consuming from the event bus and broadcasting to SSE clients.
// Blocks until ctx is cancelled.
func (b *SSEBroadcaster) Run(ctx context.Context, bus *broker.EventBus) {
	ch := bus.Subscribe("sse-broadcaster", 256)
	defer bus.Unsubscribe("sse-broadcaster")

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-ch:
			if !ok {
				return
			}
			b.Broadcast(event)
		}
	}
}

// ServeHTTP handles SSE connections.
func (b *SSEBroadcaster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	client := b.Subscribe()
	defer b.Unsubscribe(client)

	// Flush headers immediately so the client sees the connection is open.
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-client.done:
			return
		case event, ok := <-client.ch:
			if !ok {
				return
			}
			data, err := json.Marshal(event)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.Type, data)
			flusher.Flush()
		}
	}
}
