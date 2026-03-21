package broker

import (
	"context"
	"fmt"

	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// DeadLetter handles routing failed messages to dead letter queues.
type DeadLetter struct {
	client *slack.Client
	store  state.Store
	bus    *EventBus
	logger zerolog.Logger
}

// NewDeadLetter creates a new DeadLetter router.
func NewDeadLetter(client *slack.Client, store state.Store, bus *EventBus, logger zerolog.Logger) *DeadLetter {
	return &DeadLetter{
		client: client,
		store:  store,
		bus:    bus,
		logger: logger.With().Str("component", "deadletter").Logger(),
	}
}

// Route handles a failed message. It adds :skull: to the queue message,
// updates the delivery status, and if a DLQ is configured, copies the
// message there.
func (dl *DeadLetter) Route(ctx context.Context, delivery *state.DeliveryRecord, reason string) error {
	// Add :skull: to the queue message.
	err := dl.client.AddReactionContext(ctx, protocol.ReactionDeadLettered,
		slack.NewRefToMessage(delivery.QueueID, delivery.QueueTS))
	if err != nil {
		dl.logger.Error().Err(err).
			Str("queue", delivery.QueueID).
			Str("queue_ts", delivery.QueueTS).
			Msg("failed to add :skull: reaction")
	}

	// Update delivery status to deadlettered.
	if err := dl.store.UpdateDeliveryStatus(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, "deadlettered"); err != nil {
		dl.logger.Error().Err(err).Msg("failed to update delivery status to deadlettered")
		return err
	}

	// Look up the subscription to check for a DLQ.
	sub, err := dl.store.GetSubscriptionByQueue(ctx, delivery.QueueID)
	if err != nil {
		dl.logger.Error().Err(err).Msg("failed to get subscription for DLQ lookup")
		return err
	}

	if sub != nil && sub.DLQID != "" {
		// Fetch the original queue message text.
		msgText, err := dl.fetchMessageText(ctx, delivery.QueueID, delivery.QueueTS)
		if err != nil {
			dl.logger.Error().Err(err).
				Str("queue", delivery.QueueID).
				Str("queue_ts", delivery.QueueTS).
				Msg("failed to fetch original message for DLQ")
			// Continue without DLQ copy — the :skull: is already added.
		} else {
			// Post to DLQ channel.
			_, dlqTS, err := dl.client.PostMessageContext(ctx, sub.DLQID,
				slack.MsgOptionText(msgText, false),
			)
			if err != nil {
				dl.logger.Error().Err(err).
					Str("dlq", sub.DLQID).
					Msg("failed to post message to DLQ")
			} else {
				// Post metadata thread reply with dead_lettered info.
				meta := protocol.BrokerMetadata{
					SMQMeta:       true,
					SourceChannel: delivery.TopicID,
					SourceTS:      delivery.SourceTS,
					Attempt:       delivery.Attempt,
					DeadLettered:  true,
					Reason:        reason,
				}
				_, _, err = dl.client.PostMessageContext(ctx, sub.DLQID,
					slack.MsgOptionText(meta.String(), false),
					slack.MsgOptionTS(dlqTS),
				)
				if err != nil {
					dl.logger.Error().Err(err).
						Str("dlq", sub.DLQID).
						Msg("failed to post DLQ metadata thread reply")
				}

				// Add :package: to the DLQ message.
				err = dl.client.AddReactionContext(ctx, protocol.ReactionDelivered,
					slack.NewRefToMessage(sub.DLQID, dlqTS))
				if err != nil {
					dl.logger.Error().Err(err).
						Str("dlq", sub.DLQID).
						Str("dlq_ts", dlqTS).
						Msg("failed to add :package: to DLQ message")
				}

				dl.logger.Info().
					Str("queue", delivery.QueueID).
					Str("dlq", sub.DLQID).
					Str("reason", reason).
					Msg("message copied to DLQ")
			}
		}
	}

	// Emit EventDeadLettered.
	dl.bus.Publish(Event{
		Type:         EventDeadLettered,
		TopicChannel: delivery.TopicID,
		QueueChannel: delivery.QueueID,
		MessageTS:    delivery.QueueTS,
		Detail: map[string]any{
			"reason":    reason,
			"source_ts": delivery.SourceTS,
			"attempt":   delivery.Attempt,
		},
	})

	return nil
}

// fetchMessageText retrieves the text of a message from Slack.
func (dl *DeadLetter) fetchMessageText(ctx context.Context, channelID, ts string) (string, error) {
	msgs, _, _, err := dl.client.GetConversationRepliesContext(ctx,
		&slack.GetConversationRepliesParameters{
			ChannelID: channelID,
			Timestamp: ts,
		},
	)
	if err != nil {
		return "", err
	}
	for _, m := range msgs {
		if m.Timestamp == ts {
			return m.Text, nil
		}
	}
	return "", fmt.Errorf("message not found: channel=%s ts=%s", channelID, ts)
}
