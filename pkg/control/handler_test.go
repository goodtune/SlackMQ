package control_test

import (
	"context"
	"strings"
	"testing"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/control"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// testEnv sets up a fake Slack server, in-memory store, event bus, and Handler.
type testEnv struct {
	fake    *fakeslack.FakeSlack
	client  *slack.Client
	store   state.Store
	bus     *broker.EventBus
	handler *control.Handler
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	fake := fakeslack.New()
	t.Cleanup(fake.Close)

	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))

	store, err := state.NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	t.Cleanup(func() { store.Close() })

	bus := broker.NewEventBus()
	t.Cleanup(bus.Close)

	// Create a control channel
	fake.CreateChannel("CCTRL", "smq-ctrl")

	handler := control.NewHandler(client, bus, store, "CCTRL")

	return &testEnv{
		fake:    fake,
		client:  client,
		store:   store,
		bus:     bus,
		handler: handler,
	}
}

func TestHandleSlashCommand_Help(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{Text: "help"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if !strings.Contains(msg.Text, "SlackMQ Commands") {
		t.Fatalf("expected help text, got %q", msg.Text)
	}
}

func TestHandleSlashCommand_EmptyReturnsHelp(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{Text: ""})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if !strings.Contains(msg.Text, "SlackMQ Commands") {
		t.Fatalf("expected help text, got %q", msg.Text)
	}
}

func TestHandleSlashCommand_UnknownReturnsHelp(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{Text: "foobar"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if !strings.Contains(msg.Text, "SlackMQ Commands") {
		t.Fatalf("expected help text for unknown command, got %q", msg.Text)
	}
}

func TestHandleSlashCommand_Topic(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "deployments")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topic <#C001|deployments>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if !strings.Contains(msg.Text, "Registered") {
		t.Fatalf("expected registration confirmation, got %q", msg.Text)
	}

	// Verify topic is in the store
	topic, err := env.store.GetTopic(context.Background(), "C001")
	if err != nil {
		t.Fatalf("failed to get topic: %v", err)
	}
	if topic == nil {
		t.Fatal("expected topic to exist in store")
	}
	if topic.ChannelName != "deployments" {
		t.Fatalf("expected channel name 'deployments', got %q", topic.ChannelName)
	}
}

func TestHandleSlashCommand_TopicMissingRef(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topic",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Usage") {
		t.Fatalf("expected usage message, got %q", msg.Text)
	}
}

func TestHandleSlashCommand_Subscribe(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	// Register topic first
	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|billing> to <#C001|order-events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if !strings.Contains(msg.Text, "Subscribed") {
		t.Fatalf("expected subscription confirmation, got %q", msg.Text)
	}

	// Verify subscription exists
	subs, err := env.store.GetSubscriptionsForTopic(context.Background(), "C001")
	if err != nil {
		t.Fatalf("failed to get subscriptions: %v", err)
	}
	if len(subs) != 1 {
		t.Fatalf("expected 1 subscription, got %d", len(subs))
	}
	if subs[0].QueueID != "C002" {
		t.Fatalf("expected queue C002, got %q", subs[0].QueueID)
	}
}

func TestHandleSlashCommand_SubscribeMissingRefs(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "subscribe <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Usage") {
		t.Fatalf("expected usage message, got %q", msg.Text)
	}
}

func TestHandleSlashCommand_Unsubscribe(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	// Set up topology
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

	// Verify subscription removed
	subs, err := env.store.GetSubscriptionsForTopic(context.Background(), "C001")
	if err != nil {
		t.Fatalf("failed to get subscriptions: %v", err)
	}
	if len(subs) != 0 {
		t.Fatalf("expected 0 subscriptions, got %d", len(subs))
	}
}

func TestHandleSlashCommand_DLQ(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")
	env.fake.CreateChannel("C003", "billing-dlq")

	// Set up topology
	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "dlq <#C003|billing-dlq> for <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Set") && !strings.Contains(msg.Text, "DLQ") {
		t.Fatalf("expected DLQ confirmation, got %q", msg.Text)
	}

	// Verify DLQ is set
	sub, err := env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if err != nil {
		t.Fatalf("failed to get subscription: %v", err)
	}
	if sub.DLQID != "C003" {
		t.Fatalf("expected DLQ ID C003, got %q", sub.DLQID)
	}
}

func TestHandleSlashCommand_Pause(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	// Set up topology
	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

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

	// Verify paused
	sub, err := env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if err != nil {
		t.Fatalf("failed to get subscription: %v", err)
	}
	if !sub.Paused {
		t.Fatal("expected subscription to be paused")
	}
}

func TestHandleSlashCommand_Resume(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "order-events")
	env.fake.CreateChannel("C002", "billing")

	// Set up topology
	env.store.AddTopic(context.Background(), "C001", "order-events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")
	env.store.SetPaused(context.Background(), "C001", "C002", true)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "resume <#C002|billing>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Resumed") {
		t.Fatalf("expected resume confirmation, got %q", msg.Text)
	}

	// Verify unpaused
	sub, err := env.store.GetSubscriptionByQueue(context.Background(), "C002")
	if err != nil {
		t.Fatalf("failed to get subscription: %v", err)
	}
	if sub.Paused {
		t.Fatal("expected subscription to be unpaused")
	}
}

func TestHandleSlashCommand_Topology(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topology",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if msg.ResponseType != "ephemeral" {
		t.Fatalf("expected ephemeral response, got %q", msg.ResponseType)
	}
}

func TestHandleSlashCommand_Status(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "status",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("expected non-nil message")
	}
	if msg.ResponseType != "ephemeral" {
		t.Fatalf("expected ephemeral response, got %q", msg.ResponseType)
	}
}

func TestHandleSlashCommand_ChannelRefParsing(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("CABC123", "my-topic")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "topic <#CABC123|my-topic>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "CABC123") {
		t.Fatalf("expected channel ID in response, got %q", msg.Text)
	}

	// Verify the correct channel was registered
	topic, _ := env.store.GetTopic(context.Background(), "CABC123")
	if topic == nil {
		t.Fatal("expected topic CABC123 to exist")
	}
}

func TestHandleSlashCommand_Untopic(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "events")

	env.store.AddTopic(context.Background(), "C001", "events", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "untopic <#C001|events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(msg.Text, "Unregistered") {
		t.Fatalf("expected unregistered confirmation, got %q", msg.Text)
	}

	topic, _ := env.store.GetTopic(context.Background(), "C001")
	if topic != nil {
		t.Fatal("expected topic to be removed from store")
	}
}

func TestHandleSlashCommand_UntopicWithOrphanedSubscriptions(t *testing.T) {
	env := newTestEnv(t)
	env.fake.CreateChannel("C001", "events")
	env.fake.CreateChannel("C002", "billing")

	env.store.AddTopic(context.Background(), "C001", "events", "U001")
	env.store.AddSubscription(context.Background(), "C001", "C002", "billing", "U001")

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:   "untopic <#C001|events>",
		UserID: "U001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The store prevents removing topics with active subscriptions,
	// so we expect an error about subscriptions still existing.
	if !strings.Contains(msg.Text, "subscription") && !strings.Contains(msg.Text, "Failed") {
		t.Fatalf("expected error about subscriptions, got %q", msg.Text)
	}
}
