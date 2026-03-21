package broker

import (
	"context"
	"sync"
	"time"

	"github.com/garysassano/slackmq/config"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

// Broker is the main SlackMQ broker service.
type Broker struct {
	client     *slack.Client
	store      state.Store
	bus        *EventBus
	fanout     *FanOut
	tracker    *Tracker
	redelivery *Redelivery
	deadletter *DeadLetter
	logger     zerolog.Logger
	config     *config.Config
	startedAt  time.Time

	// topology caches (read-heavy, write-rare)
	mu       sync.RWMutex
	topics   map[string]*state.Topic        // channelID -> topic
	queues   map[string]*state.Subscription // queueID -> subscription

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a new Broker with all sub-components.
func New(cfg *config.Config, slackClient *slack.Client, store state.Store, logger zerolog.Logger) *Broker {
	bus := NewEventBus()
	dl := NewDeadLetter(slackClient, store, bus, logger)
	fo := NewFanOut(slackClient, store, bus, logger)
	tracker := NewTracker(slackClient, store, bus, dl, logger)
	redelivery := NewRedelivery(
		slackClient, store, bus, fo, dl, logger,
		cfg.Broker.ClaimTimeout,
		cfg.Broker.ProcessingTimeout,
		cfg.Broker.MaxAttempts,
	)

	return &Broker{
		client:     slackClient,
		store:      store,
		bus:        bus,
		fanout:     fo,
		tracker:    tracker,
		redelivery: redelivery,
		deadletter: dl,
		logger:     logger.With().Str("component", "broker").Logger(),
		config:     cfg,
		topics:     make(map[string]*state.Topic),
		queues:     make(map[string]*state.Subscription),
	}
}

// Start initializes the broker: loads topology, starts the redelivery sweep,
// and begins processing. This is NOT the Socket Mode event loop -- that is
// wired externally.
func (b *Broker) Start(ctx context.Context) error {
	b.startedAt = time.Now().UTC()

	// Load topology from the state store.
	if err := b.loadTopology(ctx); err != nil {
		return err
	}

	// Start the redelivery sweep loop in the background.
	sweepCtx, cancel := context.WithCancel(ctx)
	b.cancel = cancel
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		b.redelivery.Run(sweepCtx, b.config.Broker.PollInterval)
	}()

	b.logger.Info().
		Int("topics", len(b.topics)).
		Int("queues", len(b.queues)).
		Msg("broker started")

	return nil
}

// HandleMessage is called when a new message arrives in a watched topic channel.
func (b *Broker) HandleMessage(ctx context.Context, channelID, messageTS, text string) error {
	if !b.IsTopicChannel(channelID) {
		return nil
	}
	return b.fanout.HandleMessage(ctx, channelID, messageTS, text, nil)
}

// HandleReactionAdded is called when a reaction is added to a message.
func (b *Broker) HandleReactionAdded(ctx context.Context, channelID, messageTS, reaction, userID string) error {
	if !b.IsQueueChannel(channelID) {
		return nil
	}
	return b.tracker.HandleReactionAdded(ctx, channelID, messageTS, reaction, userID)
}

// HandleReactionRemoved is called when a reaction is removed from a message.
func (b *Broker) HandleReactionRemoved(ctx context.Context, channelID, messageTS, reaction, userID string) error {
	if !b.IsQueueChannel(channelID) {
		return nil
	}
	return b.tracker.HandleReactionRemoved(ctx, channelID, messageTS, reaction, userID)
}

// IsTopicChannel returns true if the channel is a registered topic.
func (b *Broker) IsTopicChannel(channelID string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.topics[channelID]
	return ok
}

// IsQueueChannel returns true if the channel is a registered queue.
func (b *Broker) IsQueueChannel(channelID string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.queues[channelID]
	return ok
}

// EventBus returns the broker's event bus for external subscribers.
func (b *Broker) EventBus() *EventBus {
	return b.bus
}

// Store returns the broker's state store.
func (b *Broker) Store() state.Store {
	return b.store
}

// Shutdown performs graceful shutdown.
func (b *Broker) Shutdown(ctx context.Context) error {
	b.logger.Info().Msg("broker shutting down")

	// Stop the redelivery sweep.
	if b.cancel != nil {
		b.cancel()
	}
	b.wg.Wait()

	// Close the event bus.
	b.bus.Close()

	b.logger.Info().Msg("broker shutdown complete")
	return nil
}

// Uptime returns the broker's uptime.
func (b *Broker) Uptime() time.Duration {
	return time.Since(b.startedAt)
}

// RefreshTopology reloads the topology cache from the state store.
func (b *Broker) RefreshTopology(ctx context.Context) error {
	return b.loadTopology(ctx)
}

// loadTopology reads all topics and subscriptions from the store and populates
// the in-memory topology maps.
func (b *Broker) loadTopology(ctx context.Context) error {
	topics, err := b.store.ListTopics(ctx)
	if err != nil {
		return err
	}

	subs, err := b.store.ListSubscriptions(ctx)
	if err != nil {
		return err
	}

	topicMap := make(map[string]*state.Topic, len(topics))
	for i := range topics {
		topicMap[topics[i].ChannelID] = &topics[i]
	}

	queueMap := make(map[string]*state.Subscription, len(subs))
	for i := range subs {
		queueMap[subs[i].QueueID] = &subs[i]
	}

	b.mu.Lock()
	b.topics = topicMap
	b.queues = queueMap
	b.mu.Unlock()

	b.logger.Debug().
		Int("topics", len(topicMap)).
		Int("queues", len(queueMap)).
		Msg("topology loaded")

	return nil
}
