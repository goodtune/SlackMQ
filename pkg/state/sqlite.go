package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const timeLayout = time.RFC3339Nano

// SQLiteStore implements the Store interface using SQLite.
type SQLiteStore struct {
	db *sql.DB
}

// NewSQLiteStore opens a SQLite database at dbPath, runs migrations, and returns a Store.
// Use ":memory:" for an in-memory database (useful for tests).
func NewSQLiteStore(dbPath string) (Store, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	// Enable WAL mode for better concurrent read performance (no-op for :memory:).
	if _, err := db.Exec("PRAGMA journal_mode = WAL"); err != nil {
		db.Close()
		return nil, fmt.Errorf("set WAL mode: %w", err)
	}

	if err := RunMigrations(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	return &SQLiteStore{db: db}, nil
}

// ---------- Topics ----------

func (s *SQLiteStore) AddTopic(ctx context.Context, channelID, channelName, createdBy string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO topics (channel_id, channel_name, created_at, created_by) VALUES (?, ?, ?, ?)`,
		channelID, channelName, time.Now().UTC().Format(timeLayout), createdBy,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("topic %s already exists", channelID)
		}
		return fmt.Errorf("add topic: %w", err)
	}
	return nil
}

func (s *SQLiteStore) RemoveTopic(ctx context.Context, channelID string) error {
	// Check for existing subscriptions first.
	var count int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM subscriptions WHERE topic_id = ?`, channelID,
	).Scan(&count)
	if err != nil {
		return fmt.Errorf("check subscriptions: %w", err)
	}
	if count > 0 {
		return fmt.Errorf("cannot remove topic %s: %d subscription(s) still exist", channelID, count)
	}

	res, err := s.db.ExecContext(ctx, `DELETE FROM topics WHERE channel_id = ?`, channelID)
	if err != nil {
		return fmt.Errorf("remove topic: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("topic %s not found", channelID)
	}
	return nil
}

func (s *SQLiteStore) GetTopic(ctx context.Context, channelID string) (*Topic, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT channel_id, channel_name, created_at, created_by FROM topics WHERE channel_id = ?`,
		channelID,
	)
	return scanTopic(row)
}

func (s *SQLiteStore) ListTopics(ctx context.Context) ([]Topic, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT channel_id, channel_name, created_at, created_by FROM topics ORDER BY created_at`,
	)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	defer rows.Close()

	var topics []Topic
	for rows.Next() {
		var t Topic
		var createdAt string
		if err := rows.Scan(&t.ChannelID, &t.ChannelName, &createdAt, &t.CreatedBy); err != nil {
			return nil, fmt.Errorf("scan topic: %w", err)
		}
		t.CreatedAt, err = time.Parse(timeLayout, createdAt)
		if err != nil {
			return nil, fmt.Errorf("parse created_at: %w", err)
		}
		topics = append(topics, t)
	}
	return topics, rows.Err()
}

// ---------- Subscriptions ----------

func (s *SQLiteStore) AddSubscription(ctx context.Context, topicID, queueID, queueName, createdBy string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO subscriptions (topic_id, queue_id, queue_name, created_at, created_by) VALUES (?, ?, ?, ?, ?)`,
		topicID, queueID, queueName, time.Now().UTC().Format(timeLayout), createdBy,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("subscription for topic %s → queue %s already exists", topicID, queueID)
		}
		return fmt.Errorf("add subscription: %w", err)
	}
	return nil
}

func (s *SQLiteStore) RemoveSubscription(ctx context.Context, topicID, queueID string) error {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM subscriptions WHERE topic_id = ? AND queue_id = ?`,
		topicID, queueID,
	)
	if err != nil {
		return fmt.Errorf("remove subscription: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("subscription for topic %s → queue %s not found", topicID, queueID)
	}
	return nil
}

func (s *SQLiteStore) SetDLQ(ctx context.Context, queueID, dlqID, dlqName string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE subscriptions SET dlq_id = ?, dlq_name = ? WHERE queue_id = ?`,
		dlqID, dlqName, queueID,
	)
	if err != nil {
		return fmt.Errorf("set DLQ: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("no subscription found for queue %s", queueID)
	}
	return nil
}

func (s *SQLiteStore) SetPaused(ctx context.Context, topicID, queueID string, paused bool) error {
	pausedInt := 0
	if paused {
		pausedInt = 1
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE subscriptions SET paused = ? WHERE topic_id = ? AND queue_id = ?`,
		pausedInt, topicID, queueID,
	)
	if err != nil {
		return fmt.Errorf("set paused: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("subscription for topic %s → queue %s not found", topicID, queueID)
	}
	return nil
}

func (s *SQLiteStore) GetSubscriptionsForTopic(ctx context.Context, topicID string) ([]Subscription, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, topic_id, queue_id, queue_name, COALESCE(dlq_id,''), COALESCE(dlq_name,''), paused, created_at, created_by
		 FROM subscriptions WHERE topic_id = ? ORDER BY id`,
		topicID,
	)
	if err != nil {
		return nil, fmt.Errorf("get subscriptions for topic: %w", err)
	}
	defer rows.Close()
	return scanSubscriptions(rows)
}

func (s *SQLiteStore) GetSubscriptionByQueue(ctx context.Context, queueID string) (*Subscription, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT id, topic_id, queue_id, queue_name, COALESCE(dlq_id,''), COALESCE(dlq_name,''), paused, created_at, created_by
		 FROM subscriptions WHERE queue_id = ?`,
		queueID,
	)
	return scanSubscription(row)
}

func (s *SQLiteStore) ListSubscriptions(ctx context.Context) ([]Subscription, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, topic_id, queue_id, queue_name, COALESCE(dlq_id,''), COALESCE(dlq_name,''), paused, created_at, created_by
		 FROM subscriptions ORDER BY id`,
	)
	if err != nil {
		return nil, fmt.Errorf("list subscriptions: %w", err)
	}
	defer rows.Close()
	return scanSubscriptions(rows)
}

// ---------- Delivery Log ----------

func (s *SQLiteStore) RecordDelivery(ctx context.Context, d *DeliveryRecord) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO delivery_log (source_ts, topic_id, queue_id, queue_ts, attempt, status, claimed_by, claimed_at, resolved_at, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.SourceTS, d.TopicID, d.QueueID, d.QueueTS,
		d.Attempt, d.Status,
		nullString(d.ClaimedBy), nullTime(d.ClaimedAt), nullTime(d.ResolvedAt),
		d.CreatedAt.UTC().Format(timeLayout),
	)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("delivery record for source_ts=%s topic=%s queue=%s already exists", d.SourceTS, d.TopicID, d.QueueID)
		}
		return fmt.Errorf("record delivery: %w", err)
	}
	return nil
}

func (s *SQLiteStore) UpdateDeliveryStatus(ctx context.Context, sourceTS, topicID, queueID, status string) error {
	var resolvedAt *string
	if isTerminalStatus(status) {
		now := time.Now().UTC().Format(timeLayout)
		resolvedAt = &now
	}

	res, err := s.db.ExecContext(ctx,
		`UPDATE delivery_log SET status = ?, resolved_at = COALESCE(?, resolved_at) WHERE source_ts = ? AND topic_id = ? AND queue_id = ?`,
		status, resolvedAt, sourceTS, topicID, queueID,
	)
	if err != nil {
		return fmt.Errorf("update delivery status: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("delivery record for source_ts=%s topic=%s queue=%s not found", sourceTS, topicID, queueID)
	}
	return nil
}

func (s *SQLiteStore) SetClaimed(ctx context.Context, sourceTS, topicID, queueID, claimedBy string) error {
	now := time.Now().UTC().Format(timeLayout)
	res, err := s.db.ExecContext(ctx,
		`UPDATE delivery_log SET status = 'locked', claimed_by = ?, claimed_at = ? WHERE source_ts = ? AND topic_id = ? AND queue_id = ?`,
		claimedBy, now, sourceTS, topicID, queueID,
	)
	if err != nil {
		return fmt.Errorf("set claimed: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("delivery record for source_ts=%s topic=%s queue=%s not found", sourceTS, topicID, queueID)
	}
	return nil
}

func (s *SQLiteStore) GetDelivery(ctx context.Context, sourceTS, topicID, queueID string) (*DeliveryRecord, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT source_ts, topic_id, queue_id, queue_ts, attempt, status, claimed_by, claimed_at, resolved_at, created_at
		 FROM delivery_log WHERE source_ts = ? AND topic_id = ? AND queue_id = ?`,
		sourceTS, topicID, queueID,
	)
	return scanDelivery(row)
}

func (s *SQLiteStore) GetDeliveryByQueueTS(ctx context.Context, queueID, queueTS string) (*DeliveryRecord, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT source_ts, topic_id, queue_id, queue_ts, attempt, status, claimed_by, claimed_at, resolved_at, created_at
		 FROM delivery_log WHERE queue_id = ? AND queue_ts = ?`,
		queueID, queueTS,
	)
	return scanDelivery(row)
}

func (s *SQLiteStore) UpdateDeliveryRedelivered(ctx context.Context, sourceTS, topicID, queueID, newQueueTS string, newAttempt int) error {
	now := time.Now().UTC().Format(timeLayout)
	res, err := s.db.ExecContext(ctx,
		`UPDATE delivery_log SET queue_ts = ?, attempt = ?, status = 'delivered', claimed_by = NULL, claimed_at = NULL, resolved_at = NULL, created_at = ?
		 WHERE source_ts = ? AND topic_id = ? AND queue_id = ?`,
		newQueueTS, newAttempt, now, sourceTS, topicID, queueID,
	)
	if err != nil {
		return fmt.Errorf("update delivery for redelivery: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("delivery record for source_ts=%s topic=%s queue=%s not found", sourceTS, topicID, queueID)
	}
	return nil
}

func (s *SQLiteStore) GetInflightDeliveries(ctx context.Context) ([]DeliveryRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT source_ts, topic_id, queue_id, queue_ts, attempt, status, claimed_by, claimed_at, resolved_at, created_at
		 FROM delivery_log WHERE status IN ('delivered', 'claimed', 'locked') ORDER BY created_at`,
	)
	if err != nil {
		return nil, fmt.Errorf("get inflight deliveries: %w", err)
	}
	defer rows.Close()
	return scanDeliveries(rows)
}

func (s *SQLiteStore) GetDeliveryStats(ctx context.Context, queueID string) (*QueueStats, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT status, COUNT(*) FROM delivery_log WHERE queue_id = ? GROUP BY status`,
		queueID,
	)
	if err != nil {
		return nil, fmt.Errorf("get delivery stats: %w", err)
	}
	defer rows.Close()

	stats := &QueueStats{QueueID: queueID}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("scan stats: %w", err)
		}
		switch status {
		case "delivered":
			stats.Delivered += count
		case "claimed", "locked":
			stats.InFlight += count
		case "acked":
			stats.Acked += count
		case "nacked":
			stats.Nacked += count
		case "deadlettered":
			stats.DeadLettered += count
		case "redelivered":
			stats.Redelivered += count
		}
	}
	return stats, rows.Err()
}

func (s *SQLiteStore) GetDailyStats(ctx context.Context, since time.Time) ([]TopicStats, error) {
	sinceStr := since.UTC().Format(timeLayout)

	// Get per-queue stats grouped by topic.
	rows, err := s.db.QueryContext(ctx,
		`SELECT dl.topic_id, t.channel_name, dl.queue_id, dl.status, COUNT(*)
		 FROM delivery_log dl
		 JOIN topics t ON t.channel_id = dl.topic_id
		 WHERE dl.created_at >= ?
		 GROUP BY dl.topic_id, dl.queue_id, dl.status
		 ORDER BY dl.topic_id, dl.queue_id`,
		sinceStr,
	)
	if err != nil {
		return nil, fmt.Errorf("get daily stats: %w", err)
	}
	defer rows.Close()

	// Build topic stats map.
	type topicKey struct {
		id   string
		name string
	}
	topicOrder := []topicKey{}
	topicMap := map[string]*TopicStats{}
	queueMap := map[string]map[string]*QueueStats{} // topicID -> queueID -> stats

	for rows.Next() {
		var topicID, topicName, queueID, status string
		var count int64
		if err := rows.Scan(&topicID, &topicName, &queueID, &status, &count); err != nil {
			return nil, fmt.Errorf("scan daily stats: %w", err)
		}

		ts, ok := topicMap[topicID]
		if !ok {
			ts = &TopicStats{TopicID: topicID, TopicName: topicName}
			topicMap[topicID] = ts
			topicOrder = append(topicOrder, topicKey{id: topicID, name: topicName})
			queueMap[topicID] = map[string]*QueueStats{}
		}

		qs, ok := queueMap[topicID][queueID]
		if !ok {
			qs = &QueueStats{QueueID: queueID}
			queueMap[topicID][queueID] = qs
		}

		switch status {
		case "delivered":
			qs.Delivered += count
			ts.Delivered += count
		case "claimed", "locked":
			qs.InFlight += count
		case "acked":
			qs.Acked += count
			ts.Acked += count
		case "nacked":
			qs.Nacked += count
			ts.Nacked += count
		case "deadlettered":
			qs.DeadLettered += count
			ts.DeadLettered += count
		case "redelivered":
			qs.Redelivered += count
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Count unique source messages published per topic.
	pubRows, err := s.db.QueryContext(ctx,
		`SELECT topic_id, COUNT(DISTINCT source_ts) FROM delivery_log WHERE created_at >= ? GROUP BY topic_id`,
		sinceStr,
	)
	if err != nil {
		return nil, fmt.Errorf("get published counts: %w", err)
	}
	defer pubRows.Close()

	for pubRows.Next() {
		var topicID string
		var count int64
		if err := pubRows.Scan(&topicID, &count); err != nil {
			return nil, fmt.Errorf("scan published count: %w", err)
		}
		if ts, ok := topicMap[topicID]; ok {
			ts.Published = count
		}
	}
	if err := pubRows.Err(); err != nil {
		return nil, err
	}

	// Assemble result in stable order.
	result := make([]TopicStats, 0, len(topicOrder))
	for _, tk := range topicOrder {
		ts := topicMap[tk.id]
		for _, qs := range queueMap[tk.id] {
			ts.Queues = append(ts.Queues, *qs)
		}
		result = append(result, *ts)
	}

	return result, nil
}

// ---------- Lifecycle ----------

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

// ---------- Helpers ----------

func scanTopic(row *sql.Row) (*Topic, error) {
	var t Topic
	var createdAt string
	err := row.Scan(&t.ChannelID, &t.ChannelName, &createdAt, &t.CreatedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan topic: %w", err)
	}
	t.CreatedAt, err = time.Parse(timeLayout, createdAt)
	if err != nil {
		return nil, fmt.Errorf("parse created_at: %w", err)
	}
	return &t, nil
}

func scanSubscription(row *sql.Row) (*Subscription, error) {
	var sub Subscription
	var paused int
	var createdAt string
	err := row.Scan(&sub.ID, &sub.TopicID, &sub.QueueID, &sub.QueueName, &sub.DLQID, &sub.DLQName, &paused, &createdAt, &sub.CreatedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan subscription: %w", err)
	}
	sub.Paused = paused != 0
	sub.CreatedAt, err = time.Parse(timeLayout, createdAt)
	if err != nil {
		return nil, fmt.Errorf("parse created_at: %w", err)
	}
	return &sub, nil
}

func scanSubscriptions(rows *sql.Rows) ([]Subscription, error) {
	var subs []Subscription
	for rows.Next() {
		var sub Subscription
		var paused int
		var createdAt string
		if err := rows.Scan(&sub.ID, &sub.TopicID, &sub.QueueID, &sub.QueueName, &sub.DLQID, &sub.DLQName, &paused, &createdAt, &sub.CreatedBy); err != nil {
			return nil, fmt.Errorf("scan subscription: %w", err)
		}
		sub.Paused = paused != 0
		var err error
		sub.CreatedAt, err = time.Parse(timeLayout, createdAt)
		if err != nil {
			return nil, fmt.Errorf("parse created_at: %w", err)
		}
		subs = append(subs, sub)
	}
	return subs, rows.Err()
}

func scanDelivery(row *sql.Row) (*DeliveryRecord, error) {
	var d DeliveryRecord
	var claimedBy, claimedAt, resolvedAt, createdAt sql.NullString
	err := row.Scan(&d.SourceTS, &d.TopicID, &d.QueueID, &d.QueueTS, &d.Attempt, &d.Status, &claimedBy, &claimedAt, &resolvedAt, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan delivery: %w", err)
	}
	d.ClaimedBy = claimedBy.String
	if claimedAt.Valid {
		t, err := time.Parse(timeLayout, claimedAt.String)
		if err != nil {
			return nil, fmt.Errorf("parse claimed_at: %w", err)
		}
		d.ClaimedAt = &t
	}
	if resolvedAt.Valid {
		t, err := time.Parse(timeLayout, resolvedAt.String)
		if err != nil {
			return nil, fmt.Errorf("parse resolved_at: %w", err)
		}
		d.ResolvedAt = &t
	}
	if createdAt.Valid {
		d.CreatedAt, err = time.Parse(timeLayout, createdAt.String)
		if err != nil {
			return nil, fmt.Errorf("parse created_at: %w", err)
		}
	}
	return &d, nil
}

func scanDeliveries(rows *sql.Rows) ([]DeliveryRecord, error) {
	var deliveries []DeliveryRecord
	for rows.Next() {
		var d DeliveryRecord
		var claimedBy, claimedAt, resolvedAt, createdAt sql.NullString
		if err := rows.Scan(&d.SourceTS, &d.TopicID, &d.QueueID, &d.QueueTS, &d.Attempt, &d.Status, &claimedBy, &claimedAt, &resolvedAt, &createdAt); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		d.ClaimedBy = claimedBy.String
		if claimedAt.Valid {
			t, err := time.Parse(timeLayout, claimedAt.String)
			if err != nil {
				return nil, fmt.Errorf("parse claimed_at: %w", err)
			}
			d.ClaimedAt = &t
		}
		if resolvedAt.Valid {
			t, err := time.Parse(timeLayout, resolvedAt.String)
			if err != nil {
				return nil, fmt.Errorf("parse resolved_at: %w", err)
			}
			d.ResolvedAt = &t
		}
		if createdAt.Valid {
			var err error
			d.CreatedAt, err = time.Parse(timeLayout, createdAt.String)
			if err != nil {
				return nil, fmt.Errorf("parse created_at: %w", err)
			}
		}
		deliveries = append(deliveries, d)
	}
	return deliveries, rows.Err()
}

func isTerminalStatus(status string) bool {
	switch status {
	case "acked", "nacked", "deadlettered":
		return true
	}
	return false
}

func isUniqueViolation(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}

func nullString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func nullTime(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(timeLayout)
	return &s
}
