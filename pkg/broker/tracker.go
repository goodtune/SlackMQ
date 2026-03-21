package broker

import (
	"context"

	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// Tracker watches for emoji reactions on queue messages and updates delivery state.
type Tracker struct {
	client     *slack.Client
	store      state.Store
	bus        *EventBus
	deadletter *DeadLetter
	logger     zerolog.Logger
}

// NewTracker creates a new delivery state Tracker.
func NewTracker(client *slack.Client, store state.Store, bus *EventBus, deadletter *DeadLetter, logger zerolog.Logger) *Tracker {
	return &Tracker{
		client:     client,
		store:      store,
		bus:        bus,
		deadletter: deadletter,
		logger:     logger.With().Str("component", "tracker").Logger(),
	}
}

// HandleReactionAdded processes a reaction_added event on a queue message.
func (t *Tracker) HandleReactionAdded(ctx context.Context, channelID, messageTS, reaction, userID string) error {
	switch reaction {
	case protocol.ReactionClaimed:
		return t.handleClaim(ctx, channelID, messageTS, userID)
	case protocol.ReactionAcked:
		return t.handleAck(ctx, channelID, messageTS)
	case protocol.ReactionNacked:
		return t.handleNack(ctx, channelID, messageTS)
	default:
		// Ignore other reactions.
		return nil
	}
}

// HandleReactionRemoved processes a reaction_removed event.
func (t *Tracker) HandleReactionRemoved(ctx context.Context, channelID, messageTS, reaction, userID string) error {
	if reaction != protocol.ReactionClaimed {
		return nil
	}

	// :eyes: was removed. If we haven't yet added :lock:, revert to delivered.
	delivery, err := t.store.GetDeliveryByQueueTS(ctx, channelID, messageTS)
	if err != nil {
		return err
	}
	if delivery == nil {
		t.logger.Debug().
			Str("channel", channelID).
			Str("ts", messageTS).
			Msg("no delivery found for reaction removal")
		return nil
	}

	if delivery.Status == "claimed" {
		// Revert to delivered.
		if err := t.store.UpdateDeliveryStatus(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, "delivered"); err != nil {
			return err
		}
		t.logger.Info().
			Str("queue", channelID).
			Str("queue_ts", messageTS).
			Msg("claim reverted — :eyes: removed before :lock:")
	}
	// If already locked or beyond, ignore the removal.
	return nil
}

// handleClaim processes a :eyes: reaction (consumer claiming a message).
func (t *Tracker) handleClaim(ctx context.Context, channelID, messageTS, userID string) error {
	delivery, err := t.store.GetDeliveryByQueueTS(ctx, channelID, messageTS)
	if err != nil {
		return err
	}
	if delivery == nil {
		t.logger.Debug().
			Str("channel", channelID).
			Str("ts", messageTS).
			Msg("no delivery found for :eyes: reaction")
		return nil
	}

	if delivery.Status != "delivered" {
		t.logger.Debug().
			Str("channel", channelID).
			Str("ts", messageTS).
			Str("status", delivery.Status).
			Msg("ignoring :eyes: — delivery not in 'delivered' state")
		return nil
	}

	// Transition to claimed.
	if err := t.store.UpdateDeliveryStatus(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, "claimed"); err != nil {
		return err
	}

	t.bus.Publish(Event{
		Type:         EventClaimed,
		TopicChannel: delivery.TopicID,
		QueueChannel: channelID,
		MessageTS:    messageTS,
		Detail: map[string]any{
			"claimed_by": userID,
		},
	})

	// Add :lock: reaction to confirm the claim.
	err = t.client.AddReactionContext(ctx, protocol.ReactionLocked,
		slack.NewRefToMessage(channelID, messageTS))
	if err != nil {
		t.logger.Error().Err(err).
			Str("channel", channelID).
			Str("ts", messageTS).
			Msg("failed to add :lock: reaction, rolling back to delivered")
		// Rollback status so the message becomes eligible again.
		_ = t.store.UpdateDeliveryStatus(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, "delivered")
		return err
	}

	// Transition to locked and set claimed_by.
	if err := t.store.SetClaimed(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, userID); err != nil {
		return err
	}

	t.bus.Publish(Event{
		Type:         EventLocked,
		TopicChannel: delivery.TopicID,
		QueueChannel: channelID,
		MessageTS:    messageTS,
		Detail: map[string]any{
			"claimed_by": userID,
		},
	})

	t.logger.Info().
		Str("queue", channelID).
		Str("queue_ts", messageTS).
		Str("user", userID).
		Msg("message claimed and locked")

	return nil
}

// handleAck processes a :thumbsup: reaction (consumer ACK).
func (t *Tracker) handleAck(ctx context.Context, channelID, messageTS string) error {
	delivery, err := t.store.GetDeliveryByQueueTS(ctx, channelID, messageTS)
	if err != nil {
		return err
	}
	if delivery == nil {
		t.logger.Debug().
			Str("channel", channelID).
			Str("ts", messageTS).
			Msg("no delivery found for :thumbsup: reaction")
		return nil
	}

	if err := t.store.UpdateDeliveryStatus(ctx, delivery.SourceTS, delivery.TopicID, delivery.QueueID, "acked"); err != nil {
		return err
	}

	t.bus.Publish(Event{
		Type:         EventAcked,
		TopicChannel: delivery.TopicID,
		QueueChannel: channelID,
		MessageTS:    messageTS,
	})

	t.logger.Info().
		Str("queue", channelID).
		Str("queue_ts", messageTS).
		Msg("message acked")

	return nil
}

// handleNack processes a :thumbsdown: reaction (consumer NACK). Routes to dead letter.
func (t *Tracker) handleNack(ctx context.Context, channelID, messageTS string) error {
	delivery, err := t.store.GetDeliveryByQueueTS(ctx, channelID, messageTS)
	if err != nil {
		return err
	}
	if delivery == nil {
		t.logger.Debug().
			Str("channel", channelID).
			Str("ts", messageTS).
			Msg("no delivery found for :thumbsdown: reaction")
		return nil
	}

	t.bus.Publish(Event{
		Type:         EventNacked,
		TopicChannel: delivery.TopicID,
		QueueChannel: channelID,
		MessageTS:    messageTS,
	})

	// Route to dead letter.
	if err := t.deadletter.Route(ctx, delivery, "nacked by consumer"); err != nil {
		return err
	}

	t.logger.Info().
		Str("queue", channelID).
		Str("queue_ts", messageTS).
		Msg("message nacked — routed to dead letter")

	return nil
}
