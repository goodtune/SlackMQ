package control

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/rs/zerolog/log"
	"github.com/slack-go/slack"
)

// Notifier subscribes to the broker's event bus and posts rich notifications
// to the control channel.
type Notifier struct {
	client    *slack.Client
	bus       *broker.EventBus
	controlCh string
	stopCh    chan struct{}
	stopOnce  sync.Once
}

// NewNotifier creates a new lifecycle event notifier.
func NewNotifier(client *slack.Client, bus *broker.EventBus, controlCh string) *Notifier {
	return &Notifier{
		client:    client,
		bus:       bus,
		controlCh: controlCh,
		stopCh:    make(chan struct{}),
	}
}

// Start begins listening for events and posting notifications.
func (n *Notifier) Start(ctx context.Context) {
	eventCh := n.bus.Subscribe("control_notifier", 64)

	go func() {
		for {
			select {
			case <-ctx.Done():
				n.bus.Unsubscribe("control_notifier")
				return
			case <-n.stopCh:
				n.bus.Unsubscribe("control_notifier")
				return
			case event, ok := <-eventCh:
				if !ok {
					return
				}
				n.handleEvent(event)
			}
		}
	}()
}

// Stop stops the notifier. Safe to call multiple times.
func (n *Notifier) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
	})
}

// handleEvent routes an event to the appropriate notification builder.
func (n *Notifier) handleEvent(event broker.Event) {
	var blocks []slack.Block

	switch event.Type {
	case broker.EventTopologyChanged:
		blocks = n.buildTopologyChangedNotification(event)
	case broker.EventDeadLettered:
		blocks = n.buildDeadLetterNotification(event)
	default:
		return // only notify for specific event types
	}

	if len(blocks) == 0 {
		return
	}

	_, _, err := n.client.PostMessage(n.controlCh,
		slack.MsgOptionBlocks(blocks...),
		slack.MsgOptionText(fmt.Sprintf("SlackMQ: %s", event.Type), false),
	)
	if err != nil {
		log.Error().Err(err).Str("event", string(event.Type)).Msg("failed to post notification")
	}
}

// buildTopologyChangedNotification builds a notification for topology changes.
func (n *Notifier) buildTopologyChangedNotification(event broker.Event) []slack.Block {
	action := "changed"
	by := ""
	if event.Detail != nil {
		if a, ok := event.Detail["action"].(string); ok {
			action = a
		}
		if b, ok := event.Detail["by"].(string); ok {
			by = b
		}
	}

	text := fmt.Sprintf("\U0001F5FA *Topology %s*", action)
	if event.TopicChannel != "" {
		text += fmt.Sprintf("\nTopic: <#%s>", event.TopicChannel)
	}
	if event.QueueChannel != "" {
		text += fmt.Sprintf("\nQueue: <#%s>", event.QueueChannel)
	}
	if by != "" {
		text += fmt.Sprintf("\nBy: <@%s>", by)
	}

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
	}
}

// buildDeadLetterNotification builds a notification for dead-lettered messages.
func (n *Notifier) buildDeadLetterNotification(event broker.Event) []slack.Block {
	text := fmt.Sprintf("\U0001F480 *Dead Letter Alert*\nQueue: <#%s>\nMessage: `%s`",
		event.QueueChannel, event.MessageTS)

	if event.MessageText != "" {
		preview := event.MessageText
		if len(preview) > 100 {
			preview = preview[:100] + "..."
		}
		text += fmt.Sprintf("\nPreview: _%s_", preview)
	}

	var attempts string
	if event.Detail != nil {
		if a, ok := event.Detail["attempts"].(int); ok {
			attempts = fmt.Sprintf("%d", a)
		}
	}
	if attempts != "" {
		text += fmt.Sprintf("\nAttempts: %s", attempts)
	}

	retryBtn := slack.NewButtonBlockElement(ActionRetryNow, event.MessageTS,
		slack.NewTextBlockObject(slack.PlainTextType, "\U0001F504 Retry Now", false, false),
	)

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
		slack.NewActionBlock("dlq_notification_actions", retryBtn),
	}
}

// BuildConsumerStallNotification builds a notification for consumer stall warnings.
func BuildConsumerStallNotification(queueChannel, messageTS string, claimedDuration, timeout time.Duration) []slack.Block {
	pct := 0
	if timeout > 0 {
		pct = int(claimedDuration.Seconds() / timeout.Seconds() * 100)
	}

	text := fmt.Sprintf(":warning: *Consumer Stall Warning*\nQueue: <#%s>\nMessage: `%s`\nClaimed for: %s (%d%% of timeout)",
		queueChannel, messageTS,
		claimedDuration.Truncate(time.Second).String(), pct)

	extendBtn := slack.NewButtonBlockElement(ActionExtendTimeout, messageTS,
		slack.NewTextBlockObject(slack.PlainTextType, "\u23F3 Extend Timeout", false, false),
	)
	forceBtn := slack.NewButtonBlockElement(ActionForceRedeliver, messageTS,
		slack.NewTextBlockObject(slack.PlainTextType, "\U0001F504 Force Redeliver", false, false),
	)

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
		slack.NewActionBlock("stall_notification_actions", extendBtn, forceBtn),
	}
}

// BuildBrokerStartedNotification builds a notification for broker startup.
func BuildBrokerStartedNotification(version string, topicCount, queueCount, recoveredCount int) []slack.Block {
	text := fmt.Sprintf("\U0001F7E2 *Broker Started*\nVersion: %s\nTopics: %d | Queues: %d",
		version, topicCount, queueCount)
	if recoveredCount > 0 {
		text += fmt.Sprintf("\nRecovered deliveries: %d", recoveredCount)
	}

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
	}
}

// BuildBrokerShutdownNotification builds a notification for broker shutdown.
func BuildBrokerShutdownNotification(inflightCount int) []slack.Block {
	text := fmt.Sprintf("\U0001F534 *Broker Shutting Down*\nIn-flight deliveries: %d", inflightCount)
	if inflightCount > 0 {
		text += "\n_These deliveries will be recovered on next startup._"
	}

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
	}
}

// BuildSubscriptionCreatedNotification builds a notification for subscription creation.
func BuildSubscriptionCreatedNotification(topicID, topicName, queueID, queueName, userID string) []slack.Block {
	text := fmt.Sprintf("\U0001F4E5 *Subscription Created*\n<#%s|%s> \u2192 <#%s|%s>\nBy: <@%s>",
		topicID, topicName, queueID, queueName, userID)

	return []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, text, false, false),
			nil, nil,
		),
	}
}

// PostNotificationBlocks posts notification blocks to the control channel.
func (n *Notifier) PostNotificationBlocks(blocks []slack.Block, fallbackText string) error {
	if n.controlCh == "" || len(blocks) == 0 {
		return nil
	}

	// Extract plain text lines for the fallback
	var textParts []string
	for _, b := range blocks {
		if sb, ok := b.(*slack.SectionBlock); ok && sb.Text != nil {
			textParts = append(textParts, sb.Text.Text)
		}
	}
	if fallbackText == "" && len(textParts) > 0 {
		fallbackText = strings.Join(textParts, "\n")
	}

	_, _, err := n.client.PostMessage(n.controlCh,
		slack.MsgOptionBlocks(blocks...),
		slack.MsgOptionText(fallbackText, false),
	)
	return err
}
