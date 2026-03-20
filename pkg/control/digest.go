package control

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/garysassano/slackmq/config"
	"github.com/slack-go/slack"
)

// ScheduleDigest sets up a daily digest to be posted at the configured time.
// It returns immediately; the digest runs in a goroutine until ctx is cancelled.
func (h *Handler) ScheduleDigest(ctx context.Context, cfg config.DigestConfig) error {
	if !cfg.Enabled {
		return nil
	}

	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return fmt.Errorf("invalid timezone %q: %w", cfg.Timezone, err)
	}

	parts := strings.SplitN(cfg.Time, ":", 2)
	if len(parts) != 2 {
		return fmt.Errorf("invalid time format %q, expected HH:MM", cfg.Time)
	}

	var hour, minute int
	if _, err := fmt.Sscanf(cfg.Time, "%d:%d", &hour, &minute); err != nil {
		return fmt.Errorf("invalid time %q: %w", cfg.Time, err)
	}

	go func() {
		for {
			now := time.Now().In(loc)
			next := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, loc)
			if next.Before(now) {
				next = next.Add(24 * time.Hour)
			}

			timer := time.NewTimer(time.Until(next))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				blocks, err := h.BuildDigest(ctx)
				if err == nil && len(blocks) > 0 {
					h.client.PostMessage(h.controlCh,
						slack.MsgOptionBlocks(blocks...),
						slack.MsgOptionText("SlackMQ Daily Digest", false),
					)
				}
			}
		}
	}()

	return nil
}

// BuildDigest builds the daily digest Block Kit message.
func (h *Handler) BuildDigest(ctx context.Context) ([]slack.Block, error) {
	since := time.Now().Add(-24 * time.Hour)
	topicStats, err := h.store.GetDailyStats(ctx, since)
	if err != nil {
		return nil, fmt.Errorf("get daily stats: %w", err)
	}

	topics, err := h.store.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return nil, fmt.Errorf("list subscriptions: %w", err)
	}

	today := time.Now().Format("2006-01-02")

	blocks := []slack.Block{
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType,
				fmt.Sprintf("\U0001F4CA SlackMQ Daily Digest \u2014 %s", today), false, false),
		),
		slack.NewDividerBlock(),

		// Overview
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType,
				fmt.Sprintf("*Topics:* %d | *Subscriptions:* %d", len(topics), len(subs)),
				false, false),
			nil, nil,
		),
	}

	if len(topicStats) == 0 {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType,
				"_No message activity in the last 24 hours._", false, false),
			nil, nil,
		))
	} else {
		// Per-topic stats
		var totalPublished, totalDelivered, totalAcked, totalNacked, totalDead int64
		for _, ts := range topicStats {
			totalPublished += ts.Published
			totalDelivered += ts.Delivered
			totalAcked += ts.Acked
			totalNacked += ts.Nacked
			totalDead += ts.DeadLettered
		}

		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, fmt.Sprintf(
				"*24h Summary:*\n"+
					"\U0001F4E4 Published: %d\n"+
					"\U0001F4E6 Delivered: %d\n"+
					"\U0001F44D Acked: %d\n"+
					"\U0001F44E Nacked: %d\n"+
					"\U0001F480 Dead-lettered: %d",
				totalPublished, totalDelivered, totalAcked, totalNacked, totalDead,
			), false, false),
			nil, nil,
		))

		blocks = append(blocks, slack.NewDividerBlock())

		for _, ts := range topicStats {
			var queueLines []string
			for _, qs := range ts.Queues {
				queueLines = append(queueLines, fmt.Sprintf(
					"  <#%s>: %d delivered, %d acked, %d dead",
					qs.QueueID, qs.Delivered, qs.Acked, qs.DeadLettered,
				))
			}

			topicText := fmt.Sprintf("*%s* \u2014 %d published\n%s",
				ts.TopicName, ts.Published, strings.Join(queueLines, "\n"))

			blocks = append(blocks, slack.NewSectionBlock(
				slack.NewTextBlockObject(slack.MarkdownType, topicText, false, false),
				nil, nil,
			))
		}
	}

	return blocks, nil
}
