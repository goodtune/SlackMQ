package control_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

func TestBuildDigest_Empty(t *testing.T) {
	env := newTestEnv(t)

	blocks, err := env.handler.BuildDigest(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks even for empty digest")
	}

	// Should contain a header
	hasHeader := false
	for _, b := range blocks {
		if _, ok := b.(*slack.HeaderBlock); ok {
			hasHeader = true
			break
		}
	}
	if !hasHeader {
		t.Fatal("expected header block in digest")
	}

	// Should mention "no message activity"
	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "No message activity") {
				return
			}
		}
	}
	t.Fatal("expected 'no message activity' text in empty digest")
}

func TestBuildDigest_WithStats(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	// Set up topology
	env.store.AddTopic(ctx, "C001", "order-events", "U001")
	env.store.AddSubscription(ctx, "C001", "C002", "billing", "U001")

	// Record some deliveries
	now := time.Now().UTC()
	env.store.RecordDelivery(ctx, &state.DeliveryRecord{
		SourceTS:  "1234.001",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "5678.001",
		Attempt:   1,
		Status:    "acked",
		CreatedAt: now,
	})
	env.store.RecordDelivery(ctx, &state.DeliveryRecord{
		SourceTS:  "1234.002",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "5678.002",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: now,
	})

	blocks, err := env.handler.BuildDigest(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	// The digest should have a header with today's date
	today := time.Now().Format("2006-01-02")
	hasDateHeader := false
	for _, b := range blocks {
		if hb, ok := b.(*slack.HeaderBlock); ok {
			if hb.Text != nil && strings.Contains(hb.Text.Text, today) {
				hasDateHeader = true
				break
			}
		}
	}
	if !hasDateHeader {
		t.Fatal("expected header with today's date in digest")
	}
}

func TestBuildDigest_WithMultipleTopics(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	env.store.AddTopic(ctx, "C001", "order-events", "U001")
	env.store.AddTopic(ctx, "C010", "user-events", "U001")
	env.store.AddSubscription(ctx, "C001", "C002", "billing", "U001")
	env.store.AddSubscription(ctx, "C010", "C011", "analytics", "U001")

	now := time.Now().UTC()
	env.store.RecordDelivery(ctx, &state.DeliveryRecord{
		SourceTS: "1234.001", TopicID: "C001", QueueID: "C002",
		QueueTS: "5678.001", Attempt: 1, Status: "acked", CreatedAt: now,
	})
	env.store.RecordDelivery(ctx, &state.DeliveryRecord{
		SourceTS: "1234.002", TopicID: "C010", QueueID: "C011",
		QueueTS: "5678.002", Attempt: 1, Status: "delivered", CreatedAt: now,
	})

	blocks, err := env.handler.BuildDigest(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should have content blocks for both topics
	if len(blocks) < 5 {
		t.Fatalf("expected at least 5 blocks for multi-topic digest, got %d", len(blocks))
	}
}
