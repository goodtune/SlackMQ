package control_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/control"
	"github.com/slack-go/slack"
)

func TestNotifier_TopologyChanged(t *testing.T) {
	env := newTestEnv(t)

	notifier := control.NewNotifier(env.client, env.bus, "CCTRL")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notifier.Start(ctx)

	// Emit a topology changed event
	env.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		TopicChannel: "C001",
		QueueChannel: "C002",
		Detail:       map[string]any{"action": "subscribe", "by": "U001"},
	})

	// Give the notifier time to process
	time.Sleep(100 * time.Millisecond)
	notifier.Stop()

	// Check that a notification was posted to the control channel
	msgs := env.fake.GetMessages("CCTRL")
	found := false
	for _, m := range msgs {
		if strings.Contains(m.Text, "topology_changed") || hasBlocksWithText(m.Blocks, "Topology") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected topology changed notification in control channel")
	}
}

func TestNotifier_DeadLettered(t *testing.T) {
	env := newTestEnv(t)

	notifier := control.NewNotifier(env.client, env.bus, "CCTRL")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notifier.Start(ctx)

	// Emit a dead letter event
	env.bus.Publish(broker.Event{
		Type:         broker.EventDeadLettered,
		Timestamp:    time.Now().UTC(),
		QueueChannel: "C002",
		MessageTS:    "1234567890.000001",
		MessageText:  "Some failed message",
		Detail:       map[string]any{"attempts": 3},
	})

	time.Sleep(100 * time.Millisecond)
	notifier.Stop()

	msgs := env.fake.GetMessages("CCTRL")
	found := false
	for _, m := range msgs {
		if strings.Contains(m.Text, "dead_lettered") || hasBlocksWithText(m.Blocks, "Dead Letter") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected dead letter notification in control channel")
	}
}

func TestBuildConsumerStallNotification(t *testing.T) {
	blocks := control.BuildConsumerStallNotification("C002", "1234.5678", 240*time.Second, 300*time.Second)

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	// Should have a section and actions block
	hasSectionWithWarning := false
	hasActions := false
	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "Consumer Stall") {
				hasSectionWithWarning = true
			}
		}
		if _, ok := b.(*slack.ActionBlock); ok {
			hasActions = true
		}
	}
	if !hasSectionWithWarning {
		t.Fatal("expected section block with consumer stall warning")
	}
	if !hasActions {
		t.Fatal("expected action buttons (extend, force redeliver)")
	}
}

func TestBuildBrokerStartedNotification(t *testing.T) {
	blocks := control.BuildBrokerStartedNotification("v0.1.0", 3, 5, 2)

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "Broker Started") {
				if !strings.Contains(sb.Text.Text, "v0.1.0") {
					t.Fatal("expected version in notification")
				}
				if !strings.Contains(sb.Text.Text, "Recovered deliveries: 2") {
					t.Fatal("expected recovered count in notification")
				}
				return
			}
		}
	}
	t.Fatal("expected broker started notification block")
}

func TestBuildBrokerStartedNotification_NoRecoveries(t *testing.T) {
	blocks := control.BuildBrokerStartedNotification("v0.1.0", 3, 5, 0)

	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "Recovered") {
				t.Fatal("should not mention recovered deliveries when count is 0")
			}
		}
	}
}

func TestBuildBrokerShutdownNotification(t *testing.T) {
	blocks := control.BuildBrokerShutdownNotification(5)

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "Shutting Down") {
				if !strings.Contains(sb.Text.Text, "5") {
					t.Fatal("expected inflight count in notification")
				}
				return
			}
		}
	}
	t.Fatal("expected broker shutdown notification block")
}

func TestBuildSubscriptionCreatedNotification(t *testing.T) {
	blocks := control.BuildSubscriptionCreatedNotification("C001", "events", "C002", "billing", "U001")

	if len(blocks) == 0 {
		t.Fatal("expected non-empty blocks")
	}

	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok {
			if sb.Text != nil && strings.Contains(sb.Text.Text, "Subscription Created") {
				if !strings.Contains(sb.Text.Text, "events") {
					t.Fatal("expected topic name")
				}
				if !strings.Contains(sb.Text.Text, "billing") {
					t.Fatal("expected queue name")
				}
				return
			}
		}
	}
	t.Fatal("expected subscription created notification block")
}

func TestNotifier_PostNotificationBlocks(t *testing.T) {
	env := newTestEnv(t)

	notifier := control.NewNotifier(env.client, env.bus, "CCTRL")
	blocks := control.BuildBrokerStartedNotification("v0.1.0", 1, 2, 0)
	err := notifier.PostNotificationBlocks(blocks, "Broker started")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msgs := env.fake.GetMessages("CCTRL")
	if len(msgs) == 0 {
		t.Fatal("expected notification message in control channel")
	}
}

// hasBlocksWithText checks if any block in the blocks array contains the given text.
func hasBlocksWithText(blocks []map[string]any, text string) bool {
	for _, b := range blocks {
		for _, v := range b {
			switch val := v.(type) {
			case string:
				if strings.Contains(val, text) {
					return true
				}
			case map[string]any:
				if t, ok := val["text"].(string); ok && strings.Contains(t, text) {
					return true
				}
			}
		}
	}
	return false
}
