package control

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// recentEventBuffer maintains a ring buffer of recent broker events.
type recentEventBuffer struct {
	mu     sync.RWMutex
	events []broker.Event
	maxLen int
}

func newRecentEventBuffer(maxLen int) *recentEventBuffer {
	return &recentEventBuffer{maxLen: maxLen}
}

func (b *recentEventBuffer) run(bus *broker.EventBus) {
	ch := bus.Subscribe("app_home_recent", 128)
	for event := range ch {
		b.mu.Lock()
		b.events = append(b.events, event)
		if len(b.events) > b.maxLen {
			b.events = b.events[len(b.events)-b.maxLen:]
		}
		b.mu.Unlock()
	}
}

func (b *recentEventBuffer) get(n int) []broker.Event {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if n > len(b.events) {
		n = len(b.events)
	}
	// Return most recent n events, newest first.
	result := make([]broker.Event, n)
	for i := 0; i < n; i++ {
		result[i] = b.events[len(b.events)-1-i]
	}
	return result
}

// HandleAppHomeOpened publishes the App Home tab for a user.
func (h *Handler) HandleAppHomeOpened(userID string) error {
	ctx := context.Background()
	blocks, err := h.buildAppHomeBlocks(ctx)
	if err != nil {
		return fmt.Errorf("build app home: %w", err)
	}

	view := slack.HomeTabViewRequest{
		Type: slack.VTHomeTab,
		Blocks: slack.Blocks{
			BlockSet: blocks,
		},
	}

	_, err = h.client.PublishView(userID, view, "")
	return err
}

// buildAppHomeBlocks creates the App Home view blocks.
func (h *Handler) buildAppHomeBlocks(ctx context.Context) ([]slack.Block, error) {
	topics, err := h.store.ListTopics(ctx)
	if err != nil {
		return nil, err
	}

	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return nil, err
	}

	inflight, err := h.store.GetInflightDeliveries(ctx)
	if err != nil {
		return nil, err
	}

	blocks := []slack.Block{
		// Header
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F4E8 SlackMQ", false, false),
		),

		// Status line
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, fmt.Sprintf(
				"*Status:* \U0001F7E2 Running | *Topics:* %d | *Queues:* %d | *In-flight:* %d",
				len(topics), len(subs), len(inflight),
			), false, false),
			nil, nil,
		),

		slack.NewDividerBlock(),

		// Subscriptions header
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "Subscriptions", false, false),
		),
	}

	if len(subs) == 0 {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType,
				"_No subscriptions configured. Use `/smq subscribe` to get started._", false, false),
			nil, nil,
		))
	} else {
		// Build subscription cards
		for _, s := range subs {
			blocks = append(blocks, h.buildSubscriptionCard(ctx, s)...)
		}
	}

	// Quick actions
	blocks = append(blocks,
		slack.NewDividerBlock(),
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "Quick Actions", false, false),
		),
		slack.NewActionBlock(
			"app_home_actions",
			slack.NewButtonBlockElement(ActionShowTopology, "show_topology",
				slack.NewTextBlockObject(slack.PlainTextType, "\U0001F5FA Topology", false, false),
			),
			slack.NewButtonBlockElement(ActionRefresh, "refresh",
				slack.NewTextBlockObject(slack.PlainTextType, "\U0001F504 Refresh", false, false),
			),
		),
		slack.NewDividerBlock(),
	)

	// Recent activity
	blocks = append(blocks,
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "Recent Activity", false, false),
		),
	)

	events := h.getRecentEvents(10)
	if len(events) == 0 {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, "_No recent activity._", false, false),
			nil, nil,
		))
	} else {
		var lines []string
		for _, e := range events {
			lines = append(lines, formatEvent(e))
		}
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, strings.Join(lines, "\n"), false, false),
			nil, nil,
		))
	}

	return blocks, nil
}

// buildSubscriptionCard builds Block Kit blocks for a single subscription.
func (h *Handler) buildSubscriptionCard(ctx context.Context, sub state.Subscription) []slack.Block {
	status := "\U0001F7E2 Active"
	if sub.Paused {
		status = "\U0001F7E1 Paused"
	}

	// Get stats
	var statsText string
	stats, err := h.store.GetDeliveryStats(ctx, sub.QueueID)
	if err == nil && stats != nil {
		statsText = fmt.Sprintf("Delivered: %d | Acked: %d | In-flight: %d | Dead: %d",
			stats.Delivered, stats.Acked, stats.InFlight, stats.DeadLettered)
	} else {
		statsText = "_No delivery data_"
	}

	cardText := fmt.Sprintf("*<#%s|%s>* \u2192 <#%s|%s>\n%s\n%s",
		sub.TopicID, sub.TopicID, sub.QueueID, sub.QueueName, status, statsText)

	if sub.DLQID != "" {
		cardText += fmt.Sprintf("\nDLQ: <#%s|%s>", sub.DLQID, sub.DLQName)
	}

	pauseLabel := "\u23F8 Pause"
	if sub.Paused {
		pauseLabel = "\u25B6 Resume"
	}

	section := slack.NewSectionBlock(
		slack.NewTextBlockObject(slack.MarkdownType, cardText, false, false),
		nil, nil,
	)

	actions := slack.NewActionBlock(
		fmt.Sprintf("sub_actions_%s_%s", sub.TopicID, sub.QueueID),
		slack.NewButtonBlockElement(ActionInspect, sub.QueueID,
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F50D Inspect", false, false),
		),
		slack.NewButtonBlockElement(ActionPause, sub.QueueID,
			slack.NewTextBlockObject(slack.PlainTextType, pauseLabel, false, false),
		),
		slack.NewButtonBlockElement(ActionReplay, sub.QueueID,
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F504 Replay", false, false),
		),
	)

	blocks := []slack.Block{section, actions}

	if sub.DLQID != "" {
		dlqBtn := slack.NewActionBlock(
			fmt.Sprintf("dlq_actions_%s", sub.QueueID),
			slack.NewButtonBlockElement(ActionViewDLQ, sub.DLQID,
				slack.NewTextBlockObject(slack.PlainTextType, "\U0001F480 View DLQ", false, false),
			),
		)
		blocks = append(blocks, dlqBtn)
	}

	return blocks
}

// getRecentEvents returns recent events from the ring buffer.
func (h *Handler) getRecentEvents(maxEvents int) []broker.Event {
	if h.recentEvents == nil {
		return nil
	}
	return h.recentEvents.get(maxEvents)
}

// formatEvent formats a broker event into a human-readable line.
func formatEvent(e broker.Event) string {
	switch e.Type {
	case broker.EventPublished:
		return fmt.Sprintf("\U0001F4E4 Published in <#%s> at %s", e.TopicChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventDelivered:
		return fmt.Sprintf("\U0001F4E6 Delivered to <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventClaimed:
		return fmt.Sprintf("\U0001F440 Claimed in <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventLocked:
		return fmt.Sprintf("\U0001F512 Locked in <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventAcked:
		return fmt.Sprintf("\U0001F44D Acked in <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventNacked:
		return fmt.Sprintf("\U0001F44E Nacked in <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventRedelivered:
		return fmt.Sprintf("\U0001F504 Redelivered to <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventDeadLettered:
		return fmt.Sprintf("\U0001F480 Dead-lettered from <#%s> at %s", e.QueueChannel, e.Timestamp.Format("15:04:05"))
	case broker.EventTopologyChanged:
		action := "changed"
		if e.Detail != nil {
			if a, ok := e.Detail["action"].(string); ok {
				action = a
			}
		}
		return fmt.Sprintf("\U0001F5FA Topology %s at %s", action, e.Timestamp.Format("15:04:05"))
	default:
		return fmt.Sprintf("\u2022 %s at %s", e.Type, e.Timestamp.Format("15:04:05"))
	}
}
