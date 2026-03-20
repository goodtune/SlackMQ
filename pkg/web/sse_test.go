package web

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/garysassano/slackmq/pkg/broker"
)

func TestSSEClientReceivesEvents(t *testing.T) {
	b := NewSSEBroadcaster()

	// Start a test HTTP server.
	ts := httptest.NewServer(b)
	defer ts.Close()

	// Connect an SSE client.
	resp, err := http.Get(ts.URL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %s", ct)
	}

	// Broadcast an event.
	event := broker.Event{
		Type:         broker.EventDelivered,
		Timestamp:    time.Now().UTC(),
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
		MessageTS:    "1700000000.000001",
		MessageText:  "hello",
	}

	// Give the SSE handler time to register the client.
	time.Sleep(50 * time.Millisecond)
	b.Broadcast(event)

	// Read the SSE event from the response body.
	scanner := bufio.NewScanner(resp.Body)
	var eventLine, dataLine string
	deadline := time.After(2 * time.Second)

	for {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for SSE event")
		default:
		}

		if !scanner.Scan() {
			t.Fatal("unexpected end of SSE stream")
		}
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			eventLine = line
		}
		if strings.HasPrefix(line, "data: ") {
			dataLine = line
			break
		}
	}

	if eventLine != "event: delivered" {
		t.Fatalf("expected 'event: delivered', got %q", eventLine)
	}

	// Parse the data JSON.
	jsonData := strings.TrimPrefix(dataLine, "data: ")
	var parsed broker.Event
	if err := json.Unmarshal([]byte(jsonData), &parsed); err != nil {
		t.Fatalf("parse data JSON: %v", err)
	}
	if parsed.TopicChannel != "C_TOPIC" {
		t.Fatalf("expected topic_channel=C_TOPIC, got %s", parsed.TopicChannel)
	}
	if parsed.QueueChannel != "C_QUEUE" {
		t.Fatalf("expected queue_channel=C_QUEUE, got %s", parsed.QueueChannel)
	}
}

func TestSSEMultipleClientsReceiveSameEvents(t *testing.T) {
	b := NewSSEBroadcaster()
	ts := httptest.NewServer(b)
	defer ts.Close()

	// Connect two clients.
	resp1, err := http.Get(ts.URL)
	if err != nil {
		t.Fatalf("connect client 1: %v", err)
	}
	defer resp1.Body.Close()

	resp2, err := http.Get(ts.URL)
	if err != nil {
		t.Fatalf("connect client 2: %v", err)
	}
	defer resp2.Body.Close()

	// Wait for both to register.
	time.Sleep(50 * time.Millisecond)

	// Broadcast an event.
	event := broker.Event{
		Type:         broker.EventAcked,
		Timestamp:    time.Now().UTC(),
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	}
	b.Broadcast(event)

	// Both should receive the event.
	var wg sync.WaitGroup
	wg.Add(2)

	readEvent := func(resp *http.Response, name string) {
		defer wg.Done()
		scanner := bufio.NewScanner(resp.Body)
		deadline := time.After(2 * time.Second)

		for {
			select {
			case <-deadline:
				t.Errorf("%s: timed out waiting for event", name)
				return
			default:
			}

			if !scanner.Scan() {
				t.Errorf("%s: unexpected end of stream", name)
				return
			}
			line := scanner.Text()
			if strings.HasPrefix(line, "event: acked") {
				return
			}
		}
	}

	go readEvent(resp1, "client1")
	go readEvent(resp2, "client2")
	wg.Wait()
}

func TestSSEClientDisconnectCleanup(t *testing.T) {
	b := NewSSEBroadcaster()

	// Manually subscribe and unsubscribe.
	client := b.Subscribe()

	b.mu.RLock()
	count := len(b.clients)
	b.mu.RUnlock()
	if count != 1 {
		t.Fatalf("expected 1 client, got %d", count)
	}

	b.Unsubscribe(client)

	b.mu.RLock()
	count = len(b.clients)
	b.mu.RUnlock()
	if count != 0 {
		t.Fatalf("expected 0 clients after unsubscribe, got %d", count)
	}
}

func TestSSERunConsumesFromEventBus(t *testing.T) {
	bus := broker.NewEventBus()
	defer bus.Close()

	b := NewSSEBroadcaster()
	client := b.Subscribe()
	defer b.Unsubscribe(client)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go b.Run(ctx, bus)

	// Allow the Run goroutine to subscribe.
	time.Sleep(50 * time.Millisecond)

	bus.Publish(broker.Event{
		Type:         broker.EventPublished,
		TopicChannel: "C_TEST",
	})

	select {
	case evt := <-client.ch:
		if evt.Type != broker.EventPublished {
			t.Fatalf("expected EventPublished, got %s", evt.Type)
		}
		if evt.TopicChannel != "C_TEST" {
			t.Fatalf("expected topic C_TEST, got %s", evt.TopicChannel)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event from Run loop")
	}

	cancel()
}

func TestSSEEventFormat(t *testing.T) {
	b := NewSSEBroadcaster()
	ts := httptest.NewServer(b)
	defer ts.Close()

	resp, err := http.Get(ts.URL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer resp.Body.Close()

	time.Sleep(50 * time.Millisecond)

	b.Broadcast(broker.Event{
		Type:         broker.EventNacked,
		Timestamp:    time.Date(2026, 3, 21, 10, 0, 0, 0, time.UTC),
		TopicChannel: "C_T",
		QueueChannel: "C_Q",
		MessageTS:    "123.456",
	})

	scanner := bufio.NewScanner(resp.Body)
	var lines []string
	deadline := time.After(2 * time.Second)

	for {
		select {
		case <-deadline:
			t.Fatal("timed out reading SSE event")
		default:
		}

		if !scanner.Scan() {
			break
		}
		line := scanner.Text()
		lines = append(lines, line)
		// An empty line marks the end of an SSE event.
		if line == "" && len(lines) > 1 {
			break
		}
	}

	// Verify format: "event: <type>\ndata: <json>\n\n"
	if len(lines) < 2 {
		t.Fatalf("expected at least 2 lines, got %d: %v", len(lines), lines)
	}
	if !strings.HasPrefix(lines[0], "event: nacked") {
		t.Fatalf("expected event line, got %q", lines[0])
	}
	if !strings.HasPrefix(lines[1], "data: ") {
		t.Fatalf("expected data line, got %q", lines[1])
	}

	// Verify JSON in data line.
	jsonStr := strings.TrimPrefix(lines[1], "data: ")
	var parsed map[string]any
	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		t.Fatalf("invalid JSON in data line: %v", err)
	}
	if parsed["type"] != "nacked" {
		t.Fatalf("expected type=nacked, got %v", parsed["type"])
	}
	if parsed["topic_channel"] != "C_T" {
		t.Fatalf("expected topic_channel=C_T, got %v", parsed["topic_channel"])
	}
}
