package broker

import (
	"context"
	"time"

	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// FanOut handles copying messages from topic channels to subscriber queue channels.
type FanOut struct {
	client *slack.Client
	store  state.Store
	bus    *EventBus
	logger zerolog.Logger
}

// NewFanOut creates a new FanOut engine.
func NewFanOut(client *slack.Client, store state.Store, bus *EventBus, logger zerolog.Logger) *FanOut {
	return &FanOut{
		client: client,
		store:  store,
		bus:    bus,
		logger: logger.With().Str("component", "fanout").Logger(),
	}
}

// HandleMessage processes a new message in a topic channel.
// It fans out the message to all subscribed queues.
func (f *FanOut) HandleMessage(ctx context.Context, topicID, messageTS, text string, blocks []slack.Block) error {
	subs, err := f.store.GetSubscriptionsForTopic(ctx, topicID)
	if err != nil {
		return err
	}

	for _, sub := range subs {
		if sub.Paused {
			f.logger.Debug().
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Msg("skipping paused subscription")
			continue
		}

		// Deduplication check: look for an existing delivery with this source_ts + topic + queue.
		existing, err := f.store.GetDelivery(ctx, messageTS, topicID, sub.QueueID)
		if err != nil {
			f.logger.Error().Err(err).
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Str("source_ts", messageTS).
				Msg("deduplication lookup failed")
			continue
		}
		if existing != nil {
			f.logger.Debug().
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Str("source_ts", messageTS).
				Msg("skipping duplicate delivery")
			continue
		}

		// Post message to queue channel, including blocks if present.
		msgOpts := []slack.MsgOption{slack.MsgOptionText(text, false)}
		if len(blocks) > 0 {
			msgOpts = append(msgOpts, slack.MsgOptionBlocks(blocks...))
		}
		_, queueTS, err := f.client.PostMessageContext(ctx, sub.QueueID,
			msgOpts...,
		)
		if err != nil {
			f.logger.Error().Err(err).
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Msg("failed to post message to queue")
			continue
		}

		// Post broker metadata as thread reply.
		meta := protocol.BrokerMetadata{
			SMQMeta:       true,
			SourceChannel: topicID,
			SourceTS:      messageTS,
			Attempt:       1,
		}
		_, _, err = f.client.PostMessageContext(ctx, sub.QueueID,
			slack.MsgOptionText(meta.String(), false),
			slack.MsgOptionTS(queueTS),
		)
		if err != nil {
			f.logger.Error().Err(err).
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Msg("failed to post metadata thread reply")
		}

		// Add :package: reaction to the queue message.
		err = f.client.AddReactionContext(ctx, protocol.ReactionDelivered,
			slack.NewRefToMessage(sub.QueueID, queueTS))
		if err != nil {
			f.logger.Error().Err(err).
				Str("queue", sub.QueueID).
				Str("queue_ts", queueTS).
				Msg("failed to add :package: reaction")
		}

		// Record delivery in state store.
		record := &state.DeliveryRecord{
			SourceTS:  messageTS,
			TopicID:   topicID,
			QueueID:   sub.QueueID,
			QueueTS:   queueTS,
			Attempt:   1,
			Status:    "delivered",
			CreatedAt: time.Now().UTC(),
		}
		if err := f.store.RecordDelivery(ctx, record); err != nil {
			f.logger.Error().Err(err).
				Str("topic", topicID).
				Str("queue", sub.QueueID).
				Msg("failed to record delivery")
		}

		// Emit EventDelivered.
		f.bus.Publish(Event{
			Type:         EventDelivered,
			TopicChannel: topicID,
			QueueChannel: sub.QueueID,
			MessageTS:    queueTS,
			MessageText:  text,
			Detail: map[string]any{
				"source_ts": messageTS,
				"attempt":   1,
			},
		})

		f.logger.Info().
			Str("topic", topicID).
			Str("queue", sub.QueueID).
			Str("source_ts", messageTS).
			Str("queue_ts", queueTS).
			Msg("message delivered to queue")
	}

	// Emit EventPublished once for the topic message.
	f.bus.Publish(Event{
		Type:         EventPublished,
		TopicChannel: topicID,
		MessageTS:    messageTS,
		MessageText:  text,
		Detail: map[string]any{
			"subscriber_count": len(subs),
		},
	})

	return nil
}

// Redeliver posts a new copy of a message to a queue channel with an incremented
// attempt number. It is used by the redelivery engine.
func (f *FanOut) Redeliver(ctx context.Context, topicID, queueID, sourceTS, text string, attempt int) (*state.DeliveryRecord, error) {
	// Post message to queue channel.
	_, queueTS, err := f.client.PostMessageContext(ctx, queueID,
		slack.MsgOptionText(text, false),
	)
	if err != nil {
		return nil, err
	}

	// Post broker metadata as thread reply.
	meta := protocol.BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: topicID,
		SourceTS:      sourceTS,
		Attempt:       attempt,
	}
	_, _, err = f.client.PostMessageContext(ctx, queueID,
		slack.MsgOptionText(meta.String(), false),
		slack.MsgOptionTS(queueTS),
	)
	if err != nil {
		f.logger.Error().Err(err).
			Str("queue", queueID).
			Str("queue_ts", queueTS).
			Msg("failed to post metadata thread reply for redelivery")
	}

	// Add :package: reaction.
	err = f.client.AddReactionContext(ctx, protocol.ReactionDelivered,
		slack.NewRefToMessage(queueID, queueTS))
	if err != nil {
		f.logger.Error().Err(err).
			Str("queue", queueID).
			Str("queue_ts", queueTS).
			Msg("failed to add :package: reaction for redelivery")
	}

	// Record new delivery.
	record := &state.DeliveryRecord{
		SourceTS:  sourceTS,
		TopicID:   topicID,
		QueueID:   queueID,
		QueueTS:   queueTS,
		Attempt:   attempt,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}

	return record, nil
}
