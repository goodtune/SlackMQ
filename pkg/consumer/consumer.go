package consumer

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/garysassano/slackmq/internal/slackutil"
	"github.com/garysassano/slackmq/pkg/protocol"
	"github.com/slack-go/slack"
)

// Delivery represents a message delivered to a consumer for processing.
type Delivery struct {
	Text         string
	Blocks       []slack.Block
	Files        []slack.File
	SlackTS      string // queue message ts
	TopicTS      string // original topic message ts (from broker metadata)
	Attempt      int
	TopicChannel string // source topic channel ID

	consumer *Consumer
}

// Ack acknowledges successful processing by adding :thumbsup: to the message.
func (d *Delivery) Ack(ctx context.Context) error {
	return d.consumer.addReaction(ctx, d.SlackTS, protocol.ReactionAcked)
}

// Nack indicates processing failure by adding :thumbsdown: to the message.
func (d *Delivery) Nack(ctx context.Context) error {
	return d.consumer.addReaction(ctx, d.SlackTS, protocol.ReactionNacked)
}

// ConsumerConfig holds configuration for the consumer.
type ConsumerConfig struct {
	PollInterval    time.Duration // default: 2s
	LockWaitTimeout time.Duration // default: 10s — how long to wait for :lock: after adding :eyes:
	LockPollInterval time.Duration // default: 500ms — how often to poll for :lock:
}

// defaultConfig returns the default consumer configuration.
func defaultConfig() ConsumerConfig {
	return ConsumerConfig{
		PollInterval:     2 * time.Second,
		LockWaitTimeout:  10 * time.Second,
		LockPollInterval: 500 * time.Millisecond,
	}
}

// ConsumerOption configures the consumer.
type ConsumerOption func(*ConsumerConfig)

// WithPollInterval sets the interval between polling for new messages.
func WithPollInterval(d time.Duration) ConsumerOption {
	return func(c *ConsumerConfig) {
		c.PollInterval = d
	}
}

// WithLockWaitTimeout sets how long to wait for the broker to add :lock:.
func WithLockWaitTimeout(d time.Duration) ConsumerOption {
	return func(c *ConsumerConfig) {
		c.LockWaitTimeout = d
	}
}

// WithLockPollInterval sets how often to poll for :lock: after adding :eyes:.
func WithLockPollInterval(d time.Duration) ConsumerOption {
	return func(c *ConsumerConfig) {
		c.LockPollInterval = d
	}
}

// Consumer polls a SlackMQ queue channel and processes delivered messages.
type Consumer struct {
	client  *slack.Client
	queueID string
	config  ConsumerConfig
}

// NewConsumer creates a consumer for the given queue channel.
// channel can be a Slack channel ID ("C0123ABCD") or a channel name ("my-queue").
func NewConsumer(client *slack.Client, channel string, opts ...ConsumerOption) (*Consumer, error) {
	channelID, err := slackutil.ResolveChannel(client, channel)
	if err != nil {
		return nil, fmt.Errorf("resolve channel: %w", err)
	}

	config := defaultConfig()
	for _, opt := range opts {
		opt(&config)
	}

	return &Consumer{
		client:  client,
		queueID: channelID,
		config:  config,
	}, nil
}

// QueueID returns the resolved channel ID.
func (c *Consumer) QueueID() string {
	return c.queueID
}

// Consume starts polling for messages and calls handler for each delivered message.
// The handler receives a Delivery and MUST call Ack() or Nack() before returning.
// Blocks until ctx is cancelled.
func (c *Consumer) Consume(ctx context.Context, handler func(ctx context.Context, d *Delivery) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		deliveries, err := c.ConsumeBatch(ctx, 10)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Log error and continue polling
			time.Sleep(c.config.PollInterval)
			continue
		}

		for _, d := range deliveries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			if err := handler(ctx, d); err != nil {
				// Handler error — continue to next message.
				// The handler should have called Nack() if appropriate.
				continue
			}
		}

		// Wait before next poll
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.config.PollInterval):
		}
	}
}

// ConsumeBatch reads up to batchSize unclaimed messages from the queue.
// For each eligible message, it attempts the claim protocol (add :eyes:, wait for :lock:).
// Returns successfully claimed deliveries.
func (c *Consumer) ConsumeBatch(ctx context.Context, batchSize int) ([]*Delivery, error) {
	// Fetch recent messages from the queue channel
	params := &slack.GetConversationHistoryParameters{
		ChannelID: c.queueID,
		Limit:     100, // fetch more than batchSize to account for ineligible messages
	}

	history, err := c.client.GetConversationHistoryContext(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("get conversation history: %w", err)
	}

	var deliveries []*Delivery

	for i := range history.Messages {
		if len(deliveries) >= batchSize {
			break
		}

		select {
		case <-ctx.Done():
			return deliveries, ctx.Err()
		default:
		}

		msg := &history.Messages[i]

		// Check eligibility from reactions already on the message
		if !c.isEligible(msg) {
			continue
		}

		// Attempt to claim: add :eyes:
		claimed, err := c.attemptClaim(ctx, msg.Timestamp)
		if err != nil || !claimed {
			continue
		}

		// Wait for broker to add :lock:
		locked := c.waitForLock(ctx, msg.Timestamp)
		if !locked {
			continue
		}

		// Parse broker metadata from thread replies
		meta := c.parseBrokerMetadata(ctx, msg.Timestamp)

		d := &Delivery{
			Text:     msg.Text,
			Blocks:   msg.Blocks.BlockSet,
			Files:    msg.Files,
			SlackTS:  msg.Timestamp,
			consumer: c,
		}

		if meta != nil {
			d.TopicTS = meta.SourceTS
			d.Attempt = meta.Attempt
			d.TopicChannel = meta.SourceChannel
		}

		deliveries = append(deliveries, d)
	}

	return deliveries, nil
}

// isEligible checks if a message is eligible for consumption.
// A message is eligible if it has :package: and none of the ineligible reactions.
func (c *Consumer) isEligible(msg *slack.Message) bool {
	var reactionNames []string
	for _, r := range msg.Reactions {
		reactionNames = append(reactionNames, r.Name)
	}
	return protocol.IsEligible(reactionNames)
}

// attemptClaim tries to add :eyes: to a message.
// Returns true if the claim was successful (reaction added).
// Returns false if another consumer already claimed it (already_reacted).
func (c *Consumer) attemptClaim(ctx context.Context, ts string) (bool, error) {
	ref := slack.ItemRef{
		Channel:   c.queueID,
		Timestamp: ts,
	}

	err := c.client.AddReactionContext(ctx, protocol.ReactionClaimed, ref)
	if err != nil {
		if isAlreadyReacted(err) {
			return false, nil
		}
		return false, fmt.Errorf("add eyes reaction: %w", err)
	}
	return true, nil
}

// waitForLock polls reactions on the message until :lock: appears or timeout.
func (c *Consumer) waitForLock(ctx context.Context, ts string) bool {
	deadline := time.After(c.config.LockWaitTimeout)

	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline:
			return false
		case <-time.After(c.config.LockPollInterval):
		}

		ref := slack.ItemRef{
			Channel:   c.queueID,
			Timestamp: ts,
		}

		reactedItem, err := c.client.GetReactionsContext(ctx, ref, slack.NewGetReactionsParameters())
		if err != nil {
			continue
		}

		for _, r := range reactedItem.Reactions {
			if r.Name == protocol.ReactionLocked {
				return true
			}
		}
	}
}

// parseBrokerMetadata reads thread replies to find the broker metadata message.
func (c *Consumer) parseBrokerMetadata(ctx context.Context, ts string) *protocol.BrokerMetadata {
	params := &slack.GetConversationRepliesParameters{
		ChannelID: c.queueID,
		Timestamp: ts,
	}

	msgs, _, _, err := c.client.GetConversationRepliesContext(ctx, params)
	if err != nil {
		return nil
	}

	for _, msg := range msgs {
		if msg.Timestamp == ts {
			continue // skip parent message
		}
		meta, err := protocol.ParseBrokerMetadata(msg.Text)
		if err == nil {
			return meta
		}
	}

	return nil
}

// addReaction adds a reaction to a queue message.
func (c *Consumer) addReaction(ctx context.Context, ts string, reaction string) error {
	ref := slack.ItemRef{
		Channel:   c.queueID,
		Timestamp: ts,
	}

	err := c.client.AddReactionContext(ctx, reaction, ref)
	if err != nil {
		return fmt.Errorf("add reaction %s: %w", reaction, err)
	}
	return nil
}

// isAlreadyReacted checks if a Slack API error is the "already_reacted" error.
func isAlreadyReacted(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "already_reacted")
}
