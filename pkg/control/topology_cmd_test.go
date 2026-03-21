package control_test

import (
	"context"
	"strings"
	"testing"

	"github.com/slack-go/slack"
)

func TestTopicRegistration(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topic <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Registered") {
		t.Fatalf("expected registration message, got %q", msg.Text)
	}

	// Verify topic stored
	topic, err := env.store.GetTopic(context.Background(), "C001")
	if err != nil {
		t.Fatalf("failed to get topic: %v", err)
	}
	if topic.CreatedBy != "U001" {
		t.Fatalf("expected created_by U001, got %q", topic.CreatedBy)
	}

	// Verify bot joined the channel
	if !env.fake.IsMember("C001", env.fake.BotUserID()) {
		t.Fatal("expected bot to be a member of the topic channel")
	}

	// Verify channel topic was set
	channelTopic := env.fake.GetChannelTopic("C001")
	if !strings.Contains(channelTopic, "SlackMQ Topic") {
		t.Fatalf("expected channel topic to contain 'SlackMQ Topic', got %q", channelTopic)
	}

	// Verify control channel message posted
	msgs := env.fake.GetMessages("CCTRL")
	found := false
	for _, m := range msgs {
		if strings.Contains(m.Text, "Topic registered") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected topic registration notification in control channel")
	}
}

func TestTopicRegistration_AlreadyExists(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")

	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topic <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "already registered") {
		t.Fatalf("expected already registered message, got %q", msg.Text)
	}
}

func TestSubscribeCreatesSubscription(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|billing> to <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Subscribed") {
		t.Fatalf("expected subscribe confirmation, got %q", msg.Text)
	}

	// Verify subscription
	subs, err := env.store.GetSubscriptionsForTopic(context.Background(), "C001")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected 1 subscription, got %d", len(subs))
	}
	if subs[0].QueueName != "billing" {
		t.Fatalf("expected queue name 'billing', got %q", subs[0].QueueName)
	}

	// Verify bot joined both channels
	if !env.fake.IsMember("C001", env.fake.BotUserID()) {
		t.Fatal("expected bot to be member of topic channel")
	}
	if !env.fake.IsMember("C002", env.fake.BotUserID()) {
		t.Fatal("expected bot to be member of queue channel")
	}

	// Verify channel topics updated
	topicDesc := env.fake.GetChannelTopic("C001")
	if !strings.Contains(topicDesc, "billing") {
		t.Fatalf("expected topic description to mention billing, got %q", topicDesc)
	}

	queueDesc := env.fake.GetChannelTopic("C002")
	if !strings.Contains(queueDesc, "SlackMQ Queue") {
		t.Fatalf("expected queue description to contain 'SlackMQ Queue', got %q", queueDesc)
	}
}

func TestSubscribeToNonExistentTopicFails(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|billing> to <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "not a registered topic") {
		t.Fatalf("expected error about non-existent topic, got %q", msg.Text)
	}

	// Verify no subscription was created
	subs, _ := env.store.ListSubscriptions(context.Background())
	if len(subs) != 0 {
		t.Fatalf("expected 0 subscriptions, got %d", len(subs))
	}
}

func TestUnsubscribe(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "unsubscribe <#C002|billing> from <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Unsubscribed") {
		t.Fatalf("expected unsubscribe confirmation, got %q", msg.Text)
	}

	subs, _ := env.store.GetSubscriptionsForTopic(context.Background(), "C001")
	if len(subs) != 0 {
		t.Fatalf("expected 0 subscriptions, got %d", len(subs))
	}

	// Verify topic description updated (no subscribers now)
	topicDesc := env.fake.GetChannelTopic("C001")
	if !strings.Contains(topicDesc, "no subscribers") {
		t.Fatalf("expected 'no subscribers' in topic desc, got %q", topicDesc)
	}
}

func TestDLQAssignment(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")
	env.fake.CreateChannel("C003", "billing-dlq")

	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "dlq <#C003|billing-dlq> for <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "DLQ") {
		t.Fatalf("expected DLQ confirmation, got %q", msg.Text)
	}

	sub, _ := env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if sub.DLQID != "C003" {
		t.Fatalf("expected DLQ C003, got %q", sub.DLQID)
	}
	if sub.DLQName != "billing-dlq" {
		t.Fatalf("expected DLQ name 'billing-dlq', got %q", sub.DLQName)
	}

	// Verify DLQ channel topic
	dlqDesc := env.fake.GetChannelTopic("C003")
	if !strings.Contains(dlqDesc, "SlackMQ DLQ") {
		t.Fatalf("expected DLQ channel description, got %q", dlqDesc)
	}

	// Verify bot joined DLQ channel
	if !env.fake.IsMember("C003", env.fake.BotUserID()) {
		t.Fatal("expected bot to be member of DLQ channel")
	}
}

func TestDLQAssignment_QueueNotFound(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C002", "billing")
	env.fake.CreateChannel("C003", "billing-dlq")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "dlq <#C003|billing-dlq> for <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "not a registered queue") {
		t.Fatalf("expected not-found error, got %q", msg.Text)
	}
}

func TestPauseResume(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	// Pause
	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "pause <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Paused") {
		t.Fatalf("expected pause confirmation, got %q", msg.Text)
	}

	sub, _ := env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if !sub.Paused {
		t.Fatal("expected paused=true")
	}

	// Pause again (already paused)
	msg, err = env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "pause <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "already paused") {
		t.Fatalf("expected already paused message, got %q", msg.Text)
	}

	// Resume
	msg, err = env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "resume <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Resumed") {
		t.Fatalf("expected resume confirmation, got %q", msg.Text)
	}

	sub, _ = env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if sub.Paused {
		t.Fatal("expected paused=false")
	}

	// Resume again (already running)
	msg, err = env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "resume <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "not paused") {
		t.Fatalf("expected not-paused message, got %q", msg.Text)
	}
}

func TestCircularSubscriptionDetection(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "topic-a")
	env.fake.CreateChannel("C002", "topic-b")

	// Register both as topics
	env.store.AddTopic(context.Background(), "C001", "topic-a", "U001")
	env.store.AddTopic(context.Background(), "C002", "topic-b", "U001")

	// C002 subscribes to C001: C001 -> C002
	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|topic-b> to <#C001|topic-a>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Subscribed") {
		t.Fatalf("first subscribe should succeed, got %q", msg.Text)
	}

	// Now try to subscribe C001 to C002: C002 -> C001 (would create cycle)
	msg, err = env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C001|topic-a> to <#C002|topic-b>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Circular") {
		t.Fatalf("expected circular subscription error, got %q", msg.Text)
	}

	// Verify only one subscription exists
	subs, _ := env.store.ListSubscriptions(context.Background())
	if len(subs) != 1 {
		t.Fatalf("expected 1 subscription, got %d", len(subs))
	}
}

func TestSubscribe_DuplicateFails(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "events")
	env.fake.CreateChannel("C002", "billing")

	env.store.AddTopic(context.Background(), "C001", "events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|billing> to <#C001|events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "already") {
		t.Fatalf("expected duplicate subscription error, got %q", msg.Text)
	}
}
