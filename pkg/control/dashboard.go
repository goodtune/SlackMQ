package control

import (
	"context"
	"fmt"
	"strings"

	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// BuildDashboardBlocks builds the Block Kit status dashboard.
func (h *Handler) BuildDashboardBlocks(ctx context.Context) ([]slack.Block, error) {
	topics, err := h.store.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return nil, fmt.Errorf("list subscriptions: %w", err)
	}

	inflight, err := h.store.GetInflightDeliveries(ctx)
	if err != nil {
		return nil, fmt.Errorf("get inflight: %w", err)
	}

	// Build subscription map
	topicSubs := make(map[string][]state.Subscription)
	for _, s := range subs {
		topicSubs[s.TopicID] = append(topicSubs[s.TopicID], s)
	}

	// Count DLQs
	dlqCount := 0
	pausedCount := 0
	for _, s := range subs {
		if s.DLQID != "" {
			dlqCount++
		}
		if s.Paused {
			pausedCount++
		}
	}

	blocks := []slack.Block{
		// Header
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F4CA SlackMQ Status Dashboard", false, false),
		),
		slack.NewDividerBlock(),

		// Summary stats
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, fmt.Sprintf(
				"*Topics:* %d | *Queues:* %d | *DLQs:* %d | *In-flight:* %d | *Paused:* %d",
				len(topics), len(subs), dlqCount, len(inflight), pausedCount,
			), false, false),
			nil, nil,
		),
		slack.NewDividerBlock(),
	}

	// Topics section
	if len(topics) == 0 {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, "_No topics registered._", false, false),
			nil, nil,
		))
	} else {
		for _, t := range topics {
			subList := topicSubs[t.ChannelID]
			subscriberCount := len(subList)

			var subLines []string
			for _, s := range subList {
				status := "\u25B6\uFE0F"
				if s.Paused {
					status = "\u23F8\uFE0F"
				}
				line := fmt.Sprintf("  %s <#%s|%s>", status, s.QueueID, s.QueueName)
				subLines = append(subLines, line)
			}

			topicText := fmt.Sprintf("\U0001F4E1 *<#%s|%s>* \u2014 %d subscriber(s)", t.ChannelID, t.ChannelName, subscriberCount)
			if len(subLines) > 0 {
				topicText += "\n" + strings.Join(subLines, "\n")
			}

			blocks = append(blocks, slack.NewSectionBlock(
				slack.NewTextBlockObject(slack.MarkdownType, topicText, false, false),
				nil, nil,
			))
		}
	}

	blocks = append(blocks, slack.NewDividerBlock())

	// Action buttons
	buttons := slack.NewActionBlock(
		"dashboard_actions",
		slack.NewButtonBlockElement(ActionViewQueues, "view_queues",
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F4E5 View Queues", false, false),
		),
		slack.NewButtonBlockElement(ActionViewDLQs, "view_dlqs",
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F480 View DLQs", false, false),
		),
		slack.NewButtonBlockElement(ActionRefresh, "refresh",
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F504 Refresh", false, false),
		),
		slack.NewButtonBlockElement(ActionShowTopology, "show_topology",
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F5FA Topology", false, false),
		),
	)
	blocks = append(blocks, buttons)

	return blocks, nil
}

// PostDashboard posts the status dashboard to the control channel and pins it.
func (h *Handler) PostDashboard(ctx context.Context) (string, error) {
	blocks, err := h.BuildDashboardBlocks(ctx)
	if err != nil {
		return "", err
	}

	_, ts, err := h.client.PostMessage(h.controlCh,
		slack.MsgOptionBlocks(blocks...),
		slack.MsgOptionText("SlackMQ Status Dashboard", false),
	)
	if err != nil {
		return "", fmt.Errorf("post dashboard: %w", err)
	}

	// Pin the message
	err = h.client.AddPin(h.controlCh, slack.NewRefToMessage(h.controlCh, ts))
	if err != nil {
		// Non-fatal: pinning may fail if already pinned
		_ = err
	}

	return ts, nil
}

// UpdateDashboard updates an existing pinned dashboard message.
func (h *Handler) UpdateDashboard(ctx context.Context, ts string) error {
	blocks, err := h.BuildDashboardBlocks(ctx)
	if err != nil {
		return err
	}

	_, _, _, err = h.client.UpdateMessage(h.controlCh, ts,
		slack.MsgOptionBlocks(blocks...),
		slack.MsgOptionText("SlackMQ Status Dashboard", false),
	)
	return err
}
