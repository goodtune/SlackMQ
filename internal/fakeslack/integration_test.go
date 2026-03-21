package fakeslack_test

import (
	"testing"

	"github.com/garysassano/slackmq/internal/fakeslack"
	"github.com/slack-go/slack"
)

func TestSlackClientIntegration(t *testing.T) {
	fake := fakeslack.New()
	defer fake.Close()

	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))

	fake.CreateChannel("C001", "test-channel")
	fake.AddUser("U001", "alice")

	// Test chat.postMessage via real slack-go client
	_, ts, err := client.PostMessage("C001", slack.MsgOptionText("hello from slack-go", false))
	if err != nil {
		t.Fatalf("PostMessage failed: %v", err)
	}
	if ts == "" {
		t.Fatal("expected non-empty ts")
	}

	// Drain the message event
	select {
	case <-fake.Events():
	default:
	}

	// Test conversations.history via real slack-go client
	history, err := client.GetConversationHistory(&slack.GetConversationHistoryParameters{
		ChannelID: "C001",
	})
	if err != nil {
		t.Fatalf("GetConversationHistory failed: %v", err)
	}
	if len(history.Messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(history.Messages))
	}
	if history.Messages[0].Text != "hello from slack-go" {
		t.Fatalf("expected 'hello from slack-go', got %q", history.Messages[0].Text)
	}

	// Test chat.postMessage with thread
	_, replyTS, err := client.PostMessage("C001",
		slack.MsgOptionText("thread reply", false),
		slack.MsgOptionTS(ts),
	)
	if err != nil {
		t.Fatalf("PostMessage (thread) failed: %v", err)
	}
	if replyTS == "" {
		t.Fatal("expected non-empty reply ts")
	}

	// Drain the message event
	select {
	case <-fake.Events():
	default:
	}

	// Test conversations.replies via real slack-go client
	msgs, _, _, err := client.GetConversationReplies(&slack.GetConversationRepliesParameters{
		ChannelID: "C001",
		Timestamp: ts,
	})
	if err != nil {
		t.Fatalf("GetConversationReplies failed: %v", err)
	}
	// Should include parent + reply
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages (parent + reply), got %d", len(msgs))
	}

	// Test reactions.add via real slack-go client
	err = client.AddReaction("package", slack.NewRefToMessage("C001", ts))
	if err != nil {
		t.Fatalf("AddReaction failed: %v", err)
	}

	// Drain reaction event
	select {
	case <-fake.Events():
	default:
	}

	// Test duplicate reaction returns already_reacted error
	err = client.AddReaction("package", slack.NewRefToMessage("C001", ts))
	if err == nil {
		t.Fatal("expected error for duplicate reaction")
	}
	if err.Error() != "already_reacted" {
		t.Fatalf("expected 'already_reacted' error, got %q", err.Error())
	}

	// Test reactions.get via real slack-go client
	reactedItem, err := client.GetReactions(slack.NewRefToMessage("C001", ts), slack.GetReactionsParameters{})
	if err != nil {
		t.Fatalf("GetReactions failed: %v", err)
	}
	if len(reactedItem.Reactions) != 1 {
		t.Fatalf("expected 1 reaction group, got %d", len(reactedItem.Reactions))
	}
	if reactedItem.Reactions[0].Name != "package" {
		t.Fatalf("expected reaction 'package', got %q", reactedItem.Reactions[0].Name)
	}

	// Test conversations.join via real slack-go client
	ch, _, _, err := client.JoinConversation("C001")
	if err != nil {
		t.Fatalf("JoinConversation failed: %v", err)
	}
	if ch.ID != "C001" {
		t.Fatalf("expected channel ID C001, got %q", ch.ID)
	}

	// Test conversations.info via real slack-go client
	chInfo, err := client.GetConversationInfo(&slack.GetConversationInfoInput{
		ChannelID: "C001",
	})
	if err != nil {
		t.Fatalf("GetConversationInfo failed: %v", err)
	}
	if chInfo.ID != "C001" {
		t.Fatalf("expected channel ID C001, got %q", chInfo.ID)
	}
	if chInfo.Name != "test-channel" {
		t.Fatalf("expected name 'test-channel', got %q", chInfo.Name)
	}

	// Test conversations.list via real slack-go client
	channels, _, err := client.GetConversations(&slack.GetConversationsParameters{})
	if err != nil {
		t.Fatalf("GetConversations failed: %v", err)
	}
	if len(channels) != 1 {
		t.Fatalf("expected 1 channel, got %d", len(channels))
	}

	// Test users.info via real slack-go client
	user, err := client.GetUserInfo("U001")
	if err != nil {
		t.Fatalf("GetUserInfo failed: %v", err)
	}
	if user.ID != "U001" {
		t.Fatalf("expected user ID U001, got %q", user.ID)
	}
	if user.Name != "alice" {
		t.Fatalf("expected name 'alice', got %q", user.Name)
	}

	// Test chat.update via real slack-go client
	_, _, _, err = client.UpdateMessage("C001", ts, slack.MsgOptionText("updated text", false))
	if err != nil {
		t.Fatalf("UpdateMessage failed: %v", err)
	}

	// Verify update
	history, err = client.GetConversationHistory(&slack.GetConversationHistoryParameters{
		ChannelID: "C001",
	})
	if err != nil {
		t.Fatalf("GetConversationHistory after update failed: %v", err)
	}
	found := false
	for _, m := range history.Messages {
		if m.Timestamp == ts && m.Text == "updated text" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected to find updated message")
	}
}

// TestSlackClientFullSlackMQFlow simulates the complete SlackMQ delivery
// lifecycle using the real slack-go client.
func TestSlackClientFullSlackMQFlow(t *testing.T) {
	fake := fakeslack.New()
	defer fake.Close()

	client := slack.New("xoxb-fake-token", slack.OptionAPIURL(fake.URL()))

	// Setup
	fake.CreateChannel("C_TOPIC", "order-events")
	fake.CreateChannel("C_QUEUE", "billing")
	fake.AddUser("U_PUB", "publisher")
	fake.AddUser("U_CONSUMER", "consumer")

	// 1. Publisher posts to topic
	topicTS := fake.UserPost("C_TOPIC", "U_PUB", `{"order_id":"ORD-9042"}`)
	drainEvents(fake, 1)

	// 2. Broker copies to queue (fan-out)
	_, queueTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText(`{"order_id":"ORD-9042"}`, false),
	)
	if err != nil {
		t.Fatalf("PostMessage to queue failed: %v", err)
	}
	drainEvents(fake, 1)

	// 3. Broker posts metadata thread reply
	_, metaTS, err := client.PostMessage("C_QUEUE",
		slack.MsgOptionText(`{"smq_meta":true,"source_channel":"C_TOPIC","source_ts":"`+topicTS+`","attempt":1}`, false),
		slack.MsgOptionTS(queueTS),
	)
	if err != nil {
		t.Fatalf("PostMessage (meta thread) failed: %v", err)
	}
	if metaTS == "" {
		t.Fatal("expected non-empty meta ts")
	}
	drainEvents(fake, 1)

	// 4. Broker adds :package: reaction
	err = client.AddReaction("package", slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (package) failed: %v", err)
	}
	drainEvents(fake, 1)

	// 5. Consumer adds :eyes: (claim)
	fake.AddReaction("C_QUEUE", queueTS, "eyes", "U_CONSUMER")
	drainEvents(fake, 1)

	// 6. Broker adds :lock: (confirm claim)
	err = client.AddReaction("lock", slack.NewRefToMessage("C_QUEUE", queueTS))
	if err != nil {
		t.Fatalf("AddReaction (lock) failed: %v", err)
	}
	drainEvents(fake, 1)

	// 7. Consumer adds :thumbsup: (ACK)
	fake.AddReaction("C_QUEUE", queueTS, "+1", "U_CONSUMER")
	drainEvents(fake, 1)

	// Verify all reactions
	reactedItem, err := client.GetReactions(slack.NewRefToMessage("C_QUEUE", queueTS), slack.GetReactionsParameters{})
	if err != nil {
		t.Fatalf("GetReactions failed: %v", err)
	}

	reactionNames := make(map[string]bool)
	for _, r := range reactedItem.Reactions {
		reactionNames[r.Name] = true
	}

	for _, expected := range []string{"package", "eyes", "lock", "+1"} {
		if !reactionNames[expected] {
			t.Fatalf("expected reaction %q not found in %v", expected, reactionNames)
		}
	}

	// Verify thread replies
	msgs, _, _, err := client.GetConversationReplies(&slack.GetConversationRepliesParameters{
		ChannelID: "C_QUEUE",
		Timestamp: queueTS,
	})
	if err != nil {
		t.Fatalf("GetConversationReplies failed: %v", err)
	}
	// parent + meta reply = 2
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages in thread, got %d", len(msgs))
	}
}

// drainEvents reads and discards n events from the fake's event channel.
func drainEvents(f *fakeslack.FakeSlack, n int) {
	for i := 0; i < n; i++ {
		select {
		case <-f.Events():
		default:
		}
	}
}
