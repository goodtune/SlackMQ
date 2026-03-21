package state

import (
	"context"
	"time"
)

// Topic represents a registered Slack channel used as a message topic.
type Topic struct {
	ChannelID   string
	ChannelName string
	CreatedAt   time.Time
	CreatedBy   string
}

// Subscription represents a fan-out binding from a topic channel to a queue channel.
type Subscription struct {
	ID        int64
	TopicID   string
	QueueID   string
	QueueName string
	DLQID     string // empty if no DLQ
	DLQName   string
	Paused    bool
	CreatedAt time.Time
	CreatedBy string
}

// DeliveryRecord tracks the lifecycle of a single message delivery to a queue.
type DeliveryRecord struct {
	SourceTS   string
	TopicID    string
	QueueID    string
	QueueTS    string
	Attempt    int
	Status     string // delivered, claimed, locked, acked, nacked, deadlettered, redelivered
	ClaimedBy  string
	ClaimedAt  *time.Time
	ResolvedAt *time.Time
	CreatedAt  time.Time
}

// QueueStats holds aggregate delivery counts for a single queue.
type QueueStats struct {
	QueueID      string
	Delivered    int64
	InFlight     int64
	Acked        int64
	Nacked       int64
	DeadLettered int64
	Redelivered  int64
}

// TopicStats holds aggregate delivery counts for a topic across all its queues.
type TopicStats struct {
	TopicID      string
	TopicName    string
	Published    int64
	Delivered    int64
	Acked        int64
	Nacked       int64
	DeadLettered int64
	Queues       []QueueStats
}

// Store defines the persistence interface for SlackMQ state.
type Store interface {
	// Topics
	AddTopic(ctx context.Context, channelID, channelName, createdBy string) error
	RemoveTopic(ctx context.Context, channelID string) error
	GetTopic(ctx context.Context, channelID string) (*Topic, error)
	ListTopics(ctx context.Context) ([]Topic, error)

	// Subscriptions
	AddSubscription(ctx context.Context, topicID, queueID, queueName, createdBy string) error
	RemoveSubscription(ctx context.Context, topicID, queueID string) error
	SetDLQ(ctx context.Context, queueID, dlqID, dlqName string) error
	SetPaused(ctx context.Context, topicID, queueID string, paused bool) error
	GetSubscriptionsForTopic(ctx context.Context, topicID string) ([]Subscription, error)
	GetSubscriptionByQueue(ctx context.Context, queueID string) (*Subscription, error)
	ListSubscriptions(ctx context.Context) ([]Subscription, error)

	// Delivery log
	RecordDelivery(ctx context.Context, d *DeliveryRecord) error
	UpdateDeliveryStatus(ctx context.Context, sourceTS, topicID, queueID, status string) error
	SetClaimed(ctx context.Context, sourceTS, topicID, queueID, claimedBy string) error
	GetDelivery(ctx context.Context, sourceTS, topicID, queueID string) (*DeliveryRecord, error)
	GetInflightDeliveries(ctx context.Context) ([]DeliveryRecord, error)
	GetDeliveryByQueueTS(ctx context.Context, queueID, queueTS string) (*DeliveryRecord, error)
	UpdateDeliveryRedelivered(ctx context.Context, sourceTS, topicID, queueID, newQueueTS string, newAttempt int) error
	GetDeliveryStats(ctx context.Context, queueID string) (*QueueStats, error)
	GetDailyStats(ctx context.Context, since time.Time) ([]TopicStats, error)

	// Lifecycle
	Close() error
}
