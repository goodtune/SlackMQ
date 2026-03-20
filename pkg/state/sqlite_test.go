package state

import (
	"context"
	"testing"
	"time"
)

func newTestStore(t *testing.T) Store {
	t.Helper()
	s, err := NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustAddTopic(t *testing.T, s Store, channelID, channelName, createdBy string) {
	t.Helper()
	if err := s.AddTopic(context.Background(), channelID, channelName, createdBy); err != nil {
		t.Fatalf("AddTopic(%s): %v", channelID, err)
	}
}

func mustAddSubscription(t *testing.T, s Store, topicID, queueID, queueName, createdBy string) {
	t.Helper()
	if err := s.AddSubscription(context.Background(), topicID, queueID, queueName, createdBy); err != nil {
		t.Fatalf("AddSubscription(%s→%s): %v", topicID, queueID, err)
	}
}

// ---------- Topic Tests ----------

func TestAddAndGetTopic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	topic, err := s.GetTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetTopic: %v", err)
	}
	if topic == nil {
		t.Fatal("GetTopic returned nil")
	}
	if topic.ChannelID != "C001" {
		t.Errorf("ChannelID = %q, want %q", topic.ChannelID, "C001")
	}
	if topic.ChannelName != "order-events" {
		t.Errorf("ChannelName = %q, want %q", topic.ChannelName, "order-events")
	}
	if topic.CreatedBy != "U_ADMIN" {
		t.Errorf("CreatedBy = %q, want %q", topic.CreatedBy, "U_ADMIN")
	}
	if topic.CreatedAt.IsZero() {
		t.Error("CreatedAt is zero")
	}
}

func TestGetTopicNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	topic, err := s.GetTopic(ctx, "CXXX")
	if err != nil {
		t.Fatalf("GetTopic: %v", err)
	}
	if topic != nil {
		t.Fatalf("expected nil, got %+v", topic)
	}
}

func TestListTopics(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddTopic(t, s, "C002", "payment-events", "U_ADMIN")

	topics, err := s.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(topics) != 2 {
		t.Fatalf("ListTopics returned %d topics, want 2", len(topics))
	}
}

func TestListTopicsEmpty(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	topics, err := s.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(topics) != 0 {
		t.Fatalf("ListTopics returned %d topics, want 0", len(topics))
	}
}

func TestDuplicateTopic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	err := s.AddTopic(ctx, "C001", "order-events", "U_ADMIN")
	if err == nil {
		t.Fatal("expected error on duplicate topic, got nil")
	}
	if got := err.Error(); got != "topic C001 already exists" {
		t.Errorf("error = %q, want 'topic C001 already exists'", got)
	}
}

func TestRemoveTopic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	if err := s.RemoveTopic(ctx, "C001"); err != nil {
		t.Fatalf("RemoveTopic: %v", err)
	}

	topic, err := s.GetTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetTopic after remove: %v", err)
	}
	if topic != nil {
		t.Fatal("topic still exists after remove")
	}
}

func TestRemoveTopicNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.RemoveTopic(ctx, "CXXX")
	if err == nil {
		t.Fatal("expected error on removing non-existent topic")
	}
}

func TestRemoveTopicWithSubscriptions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	err := s.RemoveTopic(ctx, "C001")
	if err == nil {
		t.Fatal("expected error when removing topic with subscriptions")
	}
	if got := err.Error(); got != "cannot remove topic C001: 1 subscription(s) still exist" {
		t.Errorf("error = %q, want 'cannot remove topic C001: 1 subscription(s) still exist'", got)
	}

	// Topic should still exist.
	topic, err := s.GetTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetTopic: %v", err)
	}
	if topic == nil {
		t.Fatal("topic was deleted despite error")
	}
}

// ---------- Subscription Tests ----------

func TestAddAndGetSubscription(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	sub, err := s.GetSubscriptionByQueue(ctx, "C002")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if sub == nil {
		t.Fatal("GetSubscriptionByQueue returned nil")
	}
	if sub.TopicID != "C001" {
		t.Errorf("TopicID = %q, want %q", sub.TopicID, "C001")
	}
	if sub.QueueID != "C002" {
		t.Errorf("QueueID = %q, want %q", sub.QueueID, "C002")
	}
	if sub.QueueName != "billing" {
		t.Errorf("QueueName = %q, want %q", sub.QueueName, "billing")
	}
	if sub.Paused {
		t.Error("Paused should be false by default")
	}
	if sub.DLQID != "" {
		t.Errorf("DLQID = %q, want empty", sub.DLQID)
	}
	if sub.ID == 0 {
		t.Error("ID should be auto-generated and non-zero")
	}
}

func TestGetSubscriptionByQueueNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	sub, err := s.GetSubscriptionByQueue(ctx, "CXXX")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if sub != nil {
		t.Fatalf("expected nil, got %+v", sub)
	}
}

func TestGetSubscriptionsForTopic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C003", "analytics", "U_ADMIN")

	subs, err := s.GetSubscriptionsForTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetSubscriptionsForTopic: %v", err)
	}
	if len(subs) != 2 {
		t.Fatalf("got %d subscriptions, want 2", len(subs))
	}
}

func TestGetSubscriptionsForTopicEmpty(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	subs, err := s.GetSubscriptionsForTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetSubscriptionsForTopic: %v", err)
	}
	if len(subs) != 0 {
		t.Fatalf("got %d subscriptions, want 0", len(subs))
	}
}

func TestListSubscriptions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddTopic(t, s, "C010", "payment-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")
	mustAddSubscription(t, s, "C010", "C011", "audit", "U_ADMIN")

	subs, err := s.ListSubscriptions(ctx)
	if err != nil {
		t.Fatalf("ListSubscriptions: %v", err)
	}
	if len(subs) != 2 {
		t.Fatalf("got %d subscriptions, want 2", len(subs))
	}
}

func TestDuplicateSubscription(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	err := s.AddSubscription(ctx, "C001", "C002", "billing", "U_ADMIN")
	if err == nil {
		t.Fatal("expected error on duplicate subscription, got nil")
	}
	if got := err.Error(); got != "subscription for topic C001 → queue C002 already exists" {
		t.Errorf("error = %q", got)
	}
}

func TestRemoveSubscription(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	if err := s.RemoveSubscription(ctx, "C001", "C002"); err != nil {
		t.Fatalf("RemoveSubscription: %v", err)
	}

	sub, err := s.GetSubscriptionByQueue(ctx, "C002")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if sub != nil {
		t.Fatal("subscription still exists after remove")
	}
}

func TestRemoveSubscriptionNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.RemoveSubscription(ctx, "C001", "CXXX")
	if err == nil {
		t.Fatal("expected error on removing non-existent subscription")
	}
}

func TestSetDLQ(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	if err := s.SetDLQ(ctx, "C002", "C099", "billing-dlq"); err != nil {
		t.Fatalf("SetDLQ: %v", err)
	}

	sub, err := s.GetSubscriptionByQueue(ctx, "C002")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if sub.DLQID != "C099" {
		t.Errorf("DLQID = %q, want %q", sub.DLQID, "C099")
	}
	if sub.DLQName != "billing-dlq" {
		t.Errorf("DLQName = %q, want %q", sub.DLQName, "billing-dlq")
	}
}

func TestSetDLQNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.SetDLQ(ctx, "CXXX", "C099", "dlq")
	if err == nil {
		t.Fatal("expected error on setting DLQ for non-existent queue")
	}
}

func TestSetPaused(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	// Pause
	if err := s.SetPaused(ctx, "C001", "C002", true); err != nil {
		t.Fatalf("SetPaused(true): %v", err)
	}
	sub, err := s.GetSubscriptionByQueue(ctx, "C002")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if !sub.Paused {
		t.Error("expected Paused=true after SetPaused(true)")
	}

	// Resume
	if err := s.SetPaused(ctx, "C001", "C002", false); err != nil {
		t.Fatalf("SetPaused(false): %v", err)
	}
	sub, err = s.GetSubscriptionByQueue(ctx, "C002")
	if err != nil {
		t.Fatalf("GetSubscriptionByQueue: %v", err)
	}
	if sub.Paused {
		t.Error("expected Paused=false after SetPaused(false)")
	}
}

func TestSetPausedNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.SetPaused(ctx, "C001", "CXXX", true)
	if err == nil {
		t.Fatal("expected error on pausing non-existent subscription")
	}
}

// ---------- Delivery Log Tests ----------

func TestRecordAndGetDelivery(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	now := time.Now().UTC()
	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: now,
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	got, err := s.GetDelivery(ctx, "1711000530.000100", "C001", "C002")
	if err != nil {
		t.Fatalf("GetDelivery: %v", err)
	}
	if got == nil {
		t.Fatal("GetDelivery returned nil")
	}
	if got.SourceTS != d.SourceTS {
		t.Errorf("SourceTS = %q, want %q", got.SourceTS, d.SourceTS)
	}
	if got.Status != "delivered" {
		t.Errorf("Status = %q, want %q", got.Status, "delivered")
	}
	if got.ClaimedBy != "" {
		t.Errorf("ClaimedBy = %q, want empty", got.ClaimedBy)
	}
	if got.ClaimedAt != nil {
		t.Error("ClaimedAt should be nil")
	}
	if got.ResolvedAt != nil {
		t.Error("ResolvedAt should be nil")
	}
}

func TestGetDeliveryNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	got, err := s.GetDelivery(ctx, "XXX", "C001", "C002")
	if err != nil {
		t.Fatalf("GetDelivery: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil, got %+v", got)
	}
}

func TestDuplicateDelivery(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	err := s.RecordDelivery(ctx, d)
	if err == nil {
		t.Fatal("expected error on duplicate delivery record")
	}
}

func TestUpdateDeliveryStatus(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	// Non-terminal status: no resolved_at
	if err := s.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "claimed"); err != nil {
		t.Fatalf("UpdateDeliveryStatus(claimed): %v", err)
	}
	got, _ := s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "claimed" {
		t.Errorf("Status = %q, want %q", got.Status, "claimed")
	}
	if got.ResolvedAt != nil {
		t.Error("ResolvedAt should be nil for non-terminal status")
	}
}

func TestUpdateDeliveryStatusNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.UpdateDeliveryStatus(ctx, "XXX", "C001", "C002", "acked")
	if err == nil {
		t.Fatal("expected error on updating non-existent delivery")
	}
}

func TestSetClaimed(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	if err := s.SetClaimed(ctx, d.SourceTS, d.TopicID, d.QueueID, "U_CONSUMER"); err != nil {
		t.Fatalf("SetClaimed: %v", err)
	}

	got, _ := s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "locked" {
		t.Errorf("Status = %q, want %q", got.Status, "locked")
	}
	if got.ClaimedBy != "U_CONSUMER" {
		t.Errorf("ClaimedBy = %q, want %q", got.ClaimedBy, "U_CONSUMER")
	}
	if got.ClaimedAt == nil {
		t.Fatal("ClaimedAt should be set")
	}
}

func TestSetClaimedNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	err := s.SetClaimed(ctx, "XXX", "C001", "C002", "U_CONSUMER")
	if err == nil {
		t.Fatal("expected error on claiming non-existent delivery")
	}
}

// ---------- Status Transition Tests ----------

func TestStatusTransitionDeliveredToLockedToAcked(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	// delivered → locked (via SetClaimed)
	if err := s.SetClaimed(ctx, d.SourceTS, d.TopicID, d.QueueID, "U_CONSUMER"); err != nil {
		t.Fatalf("SetClaimed: %v", err)
	}
	got, _ := s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "locked" {
		t.Errorf("after SetClaimed: Status = %q, want %q", got.Status, "locked")
	}
	if got.ResolvedAt != nil {
		t.Error("locked should not have resolved_at")
	}

	// locked → acked (terminal)
	if err := s.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "acked"); err != nil {
		t.Fatalf("UpdateDeliveryStatus(acked): %v", err)
	}
	got, _ = s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "acked" {
		t.Errorf("after ack: Status = %q, want %q", got.Status, "acked")
	}
	if got.ResolvedAt == nil {
		t.Error("acked should have resolved_at set")
	}
}

func TestStatusTransitionDeliveredToLockedToNackedToDeadlettered(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	// delivered → locked
	if err := s.SetClaimed(ctx, d.SourceTS, d.TopicID, d.QueueID, "U_CONSUMER"); err != nil {
		t.Fatalf("SetClaimed: %v", err)
	}

	// locked → nacked (terminal)
	if err := s.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "nacked"); err != nil {
		t.Fatalf("UpdateDeliveryStatus(nacked): %v", err)
	}
	got, _ := s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "nacked" {
		t.Errorf("Status = %q, want %q", got.Status, "nacked")
	}
	if got.ResolvedAt == nil {
		t.Error("nacked should have resolved_at set")
	}

	// nacked → deadlettered (terminal)
	if err := s.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "deadlettered"); err != nil {
		t.Fatalf("UpdateDeliveryStatus(deadlettered): %v", err)
	}
	got, _ = s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "deadlettered" {
		t.Errorf("Status = %q, want %q", got.Status, "deadlettered")
	}
	if got.ResolvedAt == nil {
		t.Error("deadlettered should have resolved_at set")
	}
}

func TestStatusTransitionRedelivered(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	d := &DeliveryRecord{
		SourceTS:  "1711000530.000100",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "1711000530.000200",
		Attempt:   1,
		Status:    "delivered",
		CreatedAt: time.Now().UTC(),
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	if err := s.UpdateDeliveryStatus(ctx, d.SourceTS, d.TopicID, d.QueueID, "redelivered"); err != nil {
		t.Fatalf("UpdateDeliveryStatus(redelivered): %v", err)
	}
	got, _ := s.GetDelivery(ctx, d.SourceTS, d.TopicID, d.QueueID)
	if got.Status != "redelivered" {
		t.Errorf("Status = %q, want %q", got.Status, "redelivered")
	}
	// redelivered is not terminal, so resolved_at should not be set.
	if got.ResolvedAt != nil {
		t.Error("redelivered should not have resolved_at set")
	}
}

// ---------- Inflight Deliveries ----------

func TestGetInflightDeliveries(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	now := time.Now().UTC()

	// Create deliveries in various statuses.
	records := []struct {
		sourceTS string
		queueID  string
		status   string
	}{
		{"ts1", "C002", "delivered"},
		{"ts2", "C002", "claimed"},
		{"ts3", "C002", "locked"},
		{"ts4", "C002", "acked"},
		{"ts5", "C002", "nacked"},
		{"ts6", "C002", "deadlettered"},
		{"ts7", "C002", "redelivered"},
	}

	for _, r := range records {
		d := &DeliveryRecord{
			SourceTS:  r.sourceTS,
			TopicID:   "C001",
			QueueID:   r.queueID,
			QueueTS:   "qts-" + r.sourceTS,
			Attempt:   1,
			Status:    r.status,
			CreatedAt: now,
		}
		if err := s.RecordDelivery(ctx, d); err != nil {
			t.Fatalf("RecordDelivery(%s): %v", r.sourceTS, err)
		}
	}

	inflight, err := s.GetInflightDeliveries(ctx)
	if err != nil {
		t.Fatalf("GetInflightDeliveries: %v", err)
	}
	if len(inflight) != 3 {
		t.Fatalf("got %d inflight deliveries, want 3", len(inflight))
	}

	// Verify they are the right ones.
	statuses := map[string]bool{}
	for _, d := range inflight {
		statuses[d.Status] = true
	}
	for _, expected := range []string{"delivered", "claimed", "locked"} {
		if !statuses[expected] {
			t.Errorf("missing inflight status %q", expected)
		}
	}
}

func TestGetInflightDeliveriesEmpty(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	inflight, err := s.GetInflightDeliveries(ctx)
	if err != nil {
		t.Fatalf("GetInflightDeliveries: %v", err)
	}
	if len(inflight) != 0 {
		t.Fatalf("got %d inflight deliveries, want 0", len(inflight))
	}
}

// ---------- Delivery Stats ----------

func TestGetDeliveryStats(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	now := time.Now().UTC()

	records := []struct {
		sourceTS string
		status   string
	}{
		{"ts1", "delivered"},
		{"ts2", "delivered"},
		{"ts3", "locked"},
		{"ts4", "acked"},
		{"ts5", "acked"},
		{"ts6", "acked"},
		{"ts7", "nacked"},
		{"ts8", "deadlettered"},
		{"ts9", "redelivered"},
	}

	for _, r := range records {
		d := &DeliveryRecord{
			SourceTS:  r.sourceTS,
			TopicID:   "C001",
			QueueID:   "C002",
			QueueTS:   "qts-" + r.sourceTS,
			Attempt:   1,
			Status:    r.status,
			CreatedAt: now,
		}
		if err := s.RecordDelivery(ctx, d); err != nil {
			t.Fatalf("RecordDelivery(%s): %v", r.sourceTS, err)
		}
	}

	stats, err := s.GetDeliveryStats(ctx, "C002")
	if err != nil {
		t.Fatalf("GetDeliveryStats: %v", err)
	}
	if stats.QueueID != "C002" {
		t.Errorf("QueueID = %q, want %q", stats.QueueID, "C002")
	}
	if stats.Delivered != 2 {
		t.Errorf("Delivered = %d, want 2", stats.Delivered)
	}
	if stats.InFlight != 1 { // locked
		t.Errorf("InFlight = %d, want 1", stats.InFlight)
	}
	if stats.Acked != 3 {
		t.Errorf("Acked = %d, want 3", stats.Acked)
	}
	if stats.Nacked != 1 {
		t.Errorf("Nacked = %d, want 1", stats.Nacked)
	}
	if stats.DeadLettered != 1 {
		t.Errorf("DeadLettered = %d, want 1", stats.DeadLettered)
	}
	if stats.Redelivered != 1 {
		t.Errorf("Redelivered = %d, want 1", stats.Redelivered)
	}
}

func TestGetDeliveryStatsEmpty(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	stats, err := s.GetDeliveryStats(ctx, "CXXX")
	if err != nil {
		t.Fatalf("GetDeliveryStats: %v", err)
	}
	if stats.QueueID != "CXXX" {
		t.Errorf("QueueID = %q, want %q", stats.QueueID, "CXXX")
	}
	if stats.Delivered != 0 || stats.InFlight != 0 || stats.Acked != 0 {
		t.Errorf("expected all zeros for empty queue")
	}
}

// ---------- Daily Stats ----------

func TestGetDailyStats(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddTopic(t, s, "C010", "payment-events", "U_ADMIN")

	now := time.Now().UTC()

	// Topic C001 → queue C002: 2 delivered, 1 acked
	for i, status := range []string{"delivered", "delivered", "acked"} {
		d := &DeliveryRecord{
			SourceTS:  "ts-c001-" + string(rune('a'+i)),
			TopicID:   "C001",
			QueueID:   "C002",
			QueueTS:   "qts-" + string(rune('a'+i)),
			Attempt:   1,
			Status:    status,
			CreatedAt: now,
		}
		if err := s.RecordDelivery(ctx, d); err != nil {
			t.Fatalf("RecordDelivery: %v", err)
		}
	}

	// Topic C010 → queue C011: 1 delivered, 1 nacked
	for i, status := range []string{"delivered", "nacked"} {
		d := &DeliveryRecord{
			SourceTS:  "ts-c010-" + string(rune('a'+i)),
			TopicID:   "C010",
			QueueID:   "C011",
			QueueTS:   "qts-c010-" + string(rune('a'+i)),
			Attempt:   1,
			Status:    status,
			CreatedAt: now,
		}
		if err := s.RecordDelivery(ctx, d); err != nil {
			t.Fatalf("RecordDelivery: %v", err)
		}
	}

	since := now.Add(-1 * time.Hour)
	stats, err := s.GetDailyStats(ctx, since)
	if err != nil {
		t.Fatalf("GetDailyStats: %v", err)
	}
	if len(stats) != 2 {
		t.Fatalf("got %d topic stats, want 2", len(stats))
	}

	// Find the stats for each topic.
	topicStatsMap := map[string]TopicStats{}
	for _, ts := range stats {
		topicStatsMap[ts.TopicID] = ts
	}

	ts1, ok := topicStatsMap["C001"]
	if !ok {
		t.Fatal("missing stats for topic C001")
	}
	if ts1.TopicName != "order-events" {
		t.Errorf("TopicName = %q, want %q", ts1.TopicName, "order-events")
	}
	// Published = unique source_ts values for the topic.
	if ts1.Published != 3 {
		t.Errorf("C001 Published = %d, want 3", ts1.Published)
	}
	if ts1.Delivered != 2 {
		t.Errorf("C001 Delivered = %d, want 2", ts1.Delivered)
	}
	if ts1.Acked != 1 {
		t.Errorf("C001 Acked = %d, want 1", ts1.Acked)
	}
	if len(ts1.Queues) != 1 {
		t.Fatalf("C001 has %d queues, want 1", len(ts1.Queues))
	}

	ts2, ok := topicStatsMap["C010"]
	if !ok {
		t.Fatal("missing stats for topic C010")
	}
	if ts2.Nacked != 1 {
		t.Errorf("C010 Nacked = %d, want 1", ts2.Nacked)
	}
}

func TestGetDailyStatsEmpty(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	stats, err := s.GetDailyStats(ctx, time.Now().Add(-1*time.Hour))
	if err != nil {
		t.Fatalf("GetDailyStats: %v", err)
	}
	if len(stats) != 0 {
		t.Fatalf("got %d topic stats, want 0", len(stats))
	}
}

func TestGetDailyStatsSinceFilter(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	// Record a delivery with a known created_at in the past.
	past := time.Now().UTC().Add(-2 * time.Hour)
	d := &DeliveryRecord{
		SourceTS:  "ts-old",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "qts-old",
		Attempt:   1,
		Status:    "acked",
		CreatedAt: past,
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	// Query since 1 hour ago — should NOT include the old delivery.
	since := time.Now().UTC().Add(-1 * time.Hour)
	stats, err := s.GetDailyStats(ctx, since)
	if err != nil {
		t.Fatalf("GetDailyStats: %v", err)
	}
	if len(stats) != 0 {
		t.Fatalf("got %d topic stats, want 0 (old record should be excluded)", len(stats))
	}

	// Query since 3 hours ago — should include it.
	since = time.Now().UTC().Add(-3 * time.Hour)
	stats, err = s.GetDailyStats(ctx, since)
	if err != nil {
		t.Fatalf("GetDailyStats: %v", err)
	}
	if len(stats) != 1 {
		t.Fatalf("got %d topic stats, want 1", len(stats))
	}
}

// ---------- Migration Idempotency ----------

func TestMigrationIdempotency(t *testing.T) {
	s, err := NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer s.Close()

	// Access the underlying DB to run migrations again.
	store := s.(*SQLiteStore)
	if err := RunMigrations(store.db); err != nil {
		t.Fatalf("RunMigrations (second run): %v", err)
	}

	// Verify the store still works after double migration.
	ctx := context.Background()
	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	topic, err := s.GetTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetTopic after double migration: %v", err)
	}
	if topic == nil {
		t.Fatal("topic is nil after double migration")
	}
}

// ---------- RemoveTopic after removing subscriptions ----------

func TestRemoveTopicAfterRemovingSubscriptions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")

	// First remove the subscription.
	if err := s.RemoveSubscription(ctx, "C001", "C002"); err != nil {
		t.Fatalf("RemoveSubscription: %v", err)
	}

	// Now removing the topic should succeed.
	if err := s.RemoveTopic(ctx, "C001"); err != nil {
		t.Fatalf("RemoveTopic after removing subscription: %v", err)
	}
}

// ---------- Multiple subscriptions to same topic ----------

func TestMultipleSubscriptionsToSameTopic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C003", "analytics", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C004", "warehouse", "U_ADMIN")

	subs, err := s.GetSubscriptionsForTopic(ctx, "C001")
	if err != nil {
		t.Fatalf("GetSubscriptionsForTopic: %v", err)
	}
	if len(subs) != 3 {
		t.Fatalf("got %d subscriptions, want 3", len(subs))
	}

	// Verify unique IDs.
	ids := map[int64]bool{}
	for _, sub := range subs {
		if ids[sub.ID] {
			t.Errorf("duplicate subscription ID: %d", sub.ID)
		}
		ids[sub.ID] = true
	}
}

// ---------- Delivery with pre-set claimed fields ----------

func TestRecordDeliveryWithClaimedFields(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")

	now := time.Now().UTC()
	d := &DeliveryRecord{
		SourceTS:  "ts1",
		TopicID:   "C001",
		QueueID:   "C002",
		QueueTS:   "qts1",
		Attempt:   2,
		Status:    "locked",
		ClaimedBy: "U_CONSUMER",
		ClaimedAt: &now,
		CreatedAt: now,
	}
	if err := s.RecordDelivery(ctx, d); err != nil {
		t.Fatalf("RecordDelivery: %v", err)
	}

	got, err := s.GetDelivery(ctx, "ts1", "C001", "C002")
	if err != nil {
		t.Fatalf("GetDelivery: %v", err)
	}
	if got.ClaimedBy != "U_CONSUMER" {
		t.Errorf("ClaimedBy = %q, want %q", got.ClaimedBy, "U_CONSUMER")
	}
	if got.ClaimedAt == nil {
		t.Fatal("ClaimedAt should be set")
	}
	if got.Attempt != 2 {
		t.Errorf("Attempt = %d, want 2", got.Attempt)
	}
}

// ---------- SetDLQ updates all subscriptions for a queue ----------

func TestSetDLQUpdatesAllMatchingSubscriptions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	mustAddTopic(t, s, "C001", "order-events", "U_ADMIN")
	mustAddTopic(t, s, "C010", "payment-events", "U_ADMIN")
	mustAddSubscription(t, s, "C001", "C002", "billing", "U_ADMIN")
	mustAddSubscription(t, s, "C010", "C002", "billing", "U_ADMIN")

	if err := s.SetDLQ(ctx, "C002", "C099", "billing-dlq"); err != nil {
		t.Fatalf("SetDLQ: %v", err)
	}

	// Both subscriptions for queue C002 should have DLQ set.
	subs, err := s.ListSubscriptions(ctx)
	if err != nil {
		t.Fatalf("ListSubscriptions: %v", err)
	}
	for _, sub := range subs {
		if sub.QueueID == "C002" {
			if sub.DLQID != "C099" {
				t.Errorf("subscription %d: DLQID = %q, want %q", sub.ID, sub.DLQID, "C099")
			}
			if sub.DLQName != "billing-dlq" {
				t.Errorf("subscription %d: DLQName = %q, want %q", sub.ID, sub.DLQName, "billing-dlq")
			}
		}
	}
}
