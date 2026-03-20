package control_test

import (
	"context"
	"testing"

	"github.com/slack-go/slack"
)

func TestBuildDashboardBlocks_Empty(t *testing.T) {
	env := newTestEnv(t)

	blocks, err := env.handler.BuildDashboardBlocks(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	// Should have header, divider, summary, divider, no-topics message, divider, action buttons
	hasHeader := false
	hasActions := false
	for _, b := range blocks {
		if _, ok := b.(*slack.HeaderBlock); ok {
			hasHeader = true
		}
		if _, ok := b.(*slack.ActionBlock); ok {
			hasActions = true
		}
	}
	if !hasHeader {
		t.Fatal("expected header block")
	}
	if !hasActions {
		t.Fatal("expected action buttons block")
	}
}

func TestBuildDashboardBlocks_WithTopology(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	// Set up a topology
	env.store.AddTopic(ctx, "C001", "order-events", "U001")
	env.store.AddTopic(ctx, "C002", "user-events", "U001")
	env.store.AddSubscription(ctx, "C001", "C003", "billing", "U001")
	env.store.AddSubscription(ctx, "C001", "C004", "analytics", "U001")

	blocks, err := env.handler.BuildDashboardBlocks(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	// Count section blocks - should have summary + 2 topic sections
	sectionCount := 0
	for _, b := range blocks {
		if _, ok := b.(*slack.SectionBlock); ok {
			sectionCount++
		}
	}
	// At least: summary + order-events + user-events
	if sectionCount < 3 {
		t.Fatalf("expected at least 3 section blocks, got %d", sectionCount)
	}
}

func TestBuildDashboardBlocks_WithPausedQueues(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	env.store.AddTopic(ctx, "C001", "events", "U001")
	env.store.AddSubscription(ctx, "C001", "C002", "billing", "U001")
	env.store.SetPaused(ctx, "C001", "C002", true)

	blocks, err := env.handler.BuildDashboardBlocks(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	// Summary should show Paused: 1
	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && sb.Text.Text != "" {
				if contains(sb.Text.Text, "Paused:") && contains(sb.Text.Text, "1") {
					return // found it
				}
			}
		}
	}
	t.Fatal("expected dashboard to show paused queue count")
}

func TestPostDashboard(t *testing.T) {
	env := newTestEnv(t)

	ts, err := env.handler.PostDashboard(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ts == "" {
		t.Fatal("expected non-empty timestamp")
	}

	// Verify message posted to control channel
	msgs := env.fake.GetMessages("CCTRL")
	if len(msgs) == 0 {
		t.Fatal("expected dashboard message in control channel")
	}
}

func TestUpdateDashboard(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	// Post initial dashboard
	ts, err := env.handler.PostDashboard(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Add some topology
	env.store.AddTopic(ctx, "C001", "events", "U001")

	// Update the dashboard
	err = env.handler.UpdateDashboard(ctx, ts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// contains checks if s contains substr (simple helper to avoid importing strings).
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsSubstr(s, substr))
}

func containsSubstr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
