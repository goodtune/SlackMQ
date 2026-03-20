package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/garysassano/slackmq/config"
	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// setupTestServer creates a test web server backed by a real store and broker.
func setupTestServer(t *testing.T) (*Server, state.Store, *broker.Broker) {
	t.Helper()

	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	client := slack.New("xoxb-test", slack.OptionAPIURL(fake.URL()))
	store, err := state.NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("create store: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	cfg := config.Default()
	cfg.Broker.ClaimTimeout = time.Hour
	cfg.Broker.ProcessingTimeout = time.Hour
	cfg.Broker.PollInterval = time.Hour
	logger := zerolog.Nop()

	b := broker.New(cfg, client, store, logger)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("start broker: %v", err)
	}
	t.Cleanup(func() { b.Shutdown(context.Background()) })

	bus := b.EventBus()
	s := newServerForTest(b, store, bus)

	return s, store, b
}

func TestGetDashboard(t *testing.T) {
	s, _, _ := setupTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	body := rr.Body.String()
	if !strings.Contains(body, "SlackMQ Dashboard") {
		t.Fatal("expected dashboard HTML to contain 'SlackMQ Dashboard'")
	}
	if !strings.Contains(body, "<html") {
		t.Fatal("expected response to be HTML")
	}
}

func TestGetTopology(t *testing.T) {
	s, store, _ := setupTestServer(t)
	ctx := context.Background()

	// Seed data.
	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDLQ(ctx, "C_QUEUE", "C_DLQ", "billing-failures"); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/topology", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json, got %s", ct)
	}

	var resp TopologyResponse
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if len(resp.Topics) != 1 {
		t.Fatalf("expected 1 topic, got %d", len(resp.Topics))
	}
	topic := resp.Topics[0]
	if topic.ChannelID != "C_TOPIC" {
		t.Fatalf("expected channel_id C_TOPIC, got %s", topic.ChannelID)
	}
	if topic.ChannelName != "order-events" {
		t.Fatalf("expected channel_name order-events, got %s", topic.ChannelName)
	}
	if len(topic.Subscribers) != 1 {
		t.Fatalf("expected 1 subscriber, got %d", len(topic.Subscribers))
	}

	sub := topic.Subscribers[0]
	if sub.QueueID != "C_QUEUE" {
		t.Fatalf("expected queue_id C_QUEUE, got %s", sub.QueueID)
	}
	if sub.Paused {
		t.Fatal("expected queue to not be paused")
	}
	if sub.DLQ == nil {
		t.Fatal("expected DLQ to be set")
	}
	if sub.DLQ.ChannelID != "C_DLQ" {
		t.Fatalf("expected DLQ channel_id C_DLQ, got %s", sub.DLQ.ChannelID)
	}
	if sub.DLQ.ChannelName != "billing-failures" {
		t.Fatalf("expected DLQ channel_name billing-failures, got %s", sub.DLQ.ChannelName)
	}
}

func TestGetStats(t *testing.T) {
	s, store, _ := setupTestServer(t)
	ctx := context.Background()

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	// Record a delivery so stats are non-zero.
	if err := store.RecordDelivery(ctx, &state.DeliveryRecord{
		SourceTS:  "1700000000.000001",
		TopicID:   "C_TOPIC",
		QueueID:   "C_QUEUE",
		QueueTS:   "1700000000.000010",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var resp StatsResponse
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if len(resp.Queues) != 1 {
		t.Fatalf("expected 1 queue, got %d", len(resp.Queues))
	}
	q := resp.Queues[0]
	if q.QueueID != "C_QUEUE" {
		t.Fatalf("expected queue_id C_QUEUE, got %s", q.QueueID)
	}
	if q.Delivered != 1 {
		t.Fatalf("expected delivered=1, got %d", q.Delivered)
	}
	if resp.Broker.Version != "0.1.0" {
		t.Fatalf("expected version 0.1.0, got %s", resp.Broker.Version)
	}
	if resp.Broker.UptimeSeconds <= 0 {
		t.Fatalf("expected positive uptime, got %f", resp.Broker.UptimeSeconds)
	}
}

func TestPauseQueue(t *testing.T) {
	s, store, _ := setupTestServer(t)
	ctx := context.Background()

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/queues/C_QUEUE/pause", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	// Verify the store was updated.
	sub, err := store.GetSubscriptionByQueue(ctx, "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if !sub.Paused {
		t.Fatal("expected queue to be paused")
	}
}

func TestResumeQueue(t *testing.T) {
	s, store, _ := setupTestServer(t)
	ctx := context.Background()

	if err := store.AddTopic(ctx, "C_TOPIC", "order-events", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddSubscription(ctx, "C_TOPIC", "C_QUEUE", "billing", "U_ADMIN"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPaused(ctx, "C_TOPIC", "C_QUEUE", true); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/queues/C_QUEUE/resume", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	sub, err := store.GetSubscriptionByQueue(ctx, "C_QUEUE")
	if err != nil {
		t.Fatal(err)
	}
	if sub.Paused {
		t.Fatal("expected queue to not be paused")
	}
}

func TestPauseQueueNotFound(t *testing.T) {
	s, _, _ := setupTestServer(t)

	req := httptest.NewRequest(http.MethodPost, "/api/queues/NONEXISTENT/pause", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestGetMetrics(t *testing.T) {
	s, _, _ := setupTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	body := rr.Body.String()
	// Prometheus metrics endpoint should return text with at least go_ metrics.
	if !strings.Contains(body, "go_") {
		t.Fatal("expected Prometheus metrics output to contain go_ metrics")
	}
}
