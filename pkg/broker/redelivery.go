package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// Redelivery monitors in-flight deliveries for timeouts and redelivers messages.
type Redelivery struct {
	client            *slack.Client
	store             state.Store
	bus               *EventBus
	fanout            *FanOut
	deadletter        *DeadLetter
	logger            zerolog.Logger
	claimTimeout      time.Duration
	processingTimeout time.Duration
	maxAttempts       int
}

// NewRedelivery creates a new Redelivery engine.
func NewRedelivery(client *slack.Client, store state.Store, bus *EventBus, fanout *FanOut,
	deadletter *DeadLetter, logger zerolog.Logger,
	claimTimeout, processingTimeout time.Duration, maxAttempts int) *Redelivery {
	return &Redelivery{
		client:            client,
		store:             store,
		bus:               bus,
		fanout:            fanout,
		deadletter:        deadletter,
		logger:            logger.With().Str("component", "redelivery").Logger(),
		claimTimeout:      claimTimeout,
		processingTimeout: processingTimeout,
		maxAttempts:       maxAttempts,
	}
}

// Run starts the redelivery sweep loop. Blocks until ctx is cancelled.
func (r *Redelivery) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.Sweep(ctx); err != nil {
				r.logger.Error().Err(err).Msg("redelivery sweep failed")
			}
		}
	}
}

// Sweep checks all in-flight deliveries for timeouts.
func (r *Redelivery) Sweep(ctx context.Context) error {
	deliveries, err := r.store.GetInflightDeliveries(ctx)
	if err != nil {
		return err
	}

	now := time.Now().UTC()

	for i := range deliveries {
		d := &deliveries[i]

		var shouldRedeliver bool

		switch d.Status {
		case "delivered":
			// Claim timeout: message was delivered but no consumer claimed it.
			if now.Sub(d.CreatedAt) > r.claimTimeout {
				shouldRedeliver = true
			}
		case "claimed":
			// Lock-acquire timeout: consumer added :eyes: but broker failed to add :lock:.
			// Use claim timeout since this is effectively an unclaimed message.
			if now.Sub(d.CreatedAt) > r.claimTimeout {
				shouldRedeliver = true
			}
		case "locked":
			// Processing timeout: consumer claimed but hasn't ACKed/NACKed.
			if d.ClaimedAt != nil && now.Sub(*d.ClaimedAt) > r.processingTimeout {
				shouldRedeliver = true
			}
		}

		if !shouldRedeliver {
			continue
		}

		if err := r.redeliver(ctx, d, now); err != nil {
			r.logger.Error().Err(err).
				Str("queue", d.QueueID).
				Str("queue_ts", d.QueueTS).
				Int("attempt", d.Attempt).
				Msg("redelivery failed")
		}
	}

	return nil
}

// redeliver handles redelivering a single timed-out delivery.
func (r *Redelivery) redeliver(ctx context.Context, d *state.DeliveryRecord, now time.Time) error {
	oldQueueTS := d.QueueTS

	// Add :arrows_counterclockwise: to old message.
	err := r.client.AddReactionContext(ctx, protocol.ReactionRedelivered,
		slack.NewRefToMessage(d.QueueID, oldQueueTS))
	if err != nil {
		r.logger.Error().Err(err).
			Str("queue", d.QueueID).
			Str("queue_ts", oldQueueTS).
			Msg("failed to add :arrows_counterclockwise: reaction")
	}

	nextAttempt := d.Attempt + 1

	if nextAttempt > r.maxAttempts {
		// Max attempts exceeded — dead-letter the message.
		// Mark the current delivery as redelivered first.
		if err := r.store.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "redelivered"); err != nil {
			return err
		}
		r.logger.Warn().
			Str("queue", d.QueueID).
			Str("source_ts", d.SourceTS).
			Int("attempt", d.Attempt).
			Msg("max attempts exceeded — dead-lettering")
		return r.deadletter.Route(ctx, d, "max attempts exceeded")
	}

	// Fetch the original message text for the new copy.
	msgText, err := r.fetchMessageText(ctx, d.QueueID, oldQueueTS)
	if err != nil {
		return err
	}

	// Post new copy to queue.
	newRecord, err := r.fanout.Redeliver(ctx, d.TopicID, d.QueueID, d.SourceTS, msgText, nextAttempt)
	if err != nil {
		return err
	}

	// The delivery_log PK is (source_ts, topic_id, queue_id), so we cannot
	// insert a second row for the same message. Instead, update the existing
	// row in place with the new queue_ts, attempt, status='delivered', and
	// reset claim fields.
	if err := r.store.UpdateDeliveryRedelivered(ctx, d.SourceTS, d.TopicID, d.QueueID, newRecord.QueueTS, nextAttempt); err != nil {
		return err
	}

	// Emit EventRedelivered.
	r.bus.Publish(Event{
		Type:         EventRedelivered,
		TopicChannel: d.TopicID,
		QueueChannel: d.QueueID,
		MessageTS:    newRecord.QueueTS,
		MessageText:  msgText,
		Detail: map[string]any{
			"old_queue_ts": oldQueueTS,
			"new_queue_ts": newRecord.QueueTS,
			"attempt":      nextAttempt,
			"source_ts":    d.SourceTS,
		},
	})

	r.logger.Info().
		Str("queue", d.QueueID).
		Str("old_ts", oldQueueTS).
		Str("new_ts", newRecord.QueueTS).
		Int("attempt", nextAttempt).
		Msg("message redelivered")

	return nil
}

// fetchMessageText retrieves the text of a message from Slack.
func (r *Redelivery) fetchMessageText(ctx context.Context, channelID, ts string) (string, error) {
	msgs, _, _, err := r.client.GetConversationRepliesContext(ctx,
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
