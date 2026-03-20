package fakeslack

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestCreateChannelAndGetMessages(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	msgs := f.GetMessages("C001")
	if len(msgs) != 0 {
		t.Fatalf("expected 0 messages, got %d", len(msgs))
	}

	// Non-existent channel returns nil
	msgs = f.GetMessages("C999")
	if msgs != nil {
		t.Fatalf("expected nil for non-existent channel, got %v", msgs)
	}
}

func TestUserPost(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	f.AddUser("U001", "alice")

	ts := f.UserPost("C001", "U001", "hello world")
	if ts == "" {
		t.Fatal("expected non-empty ts")
	}

	// Verify message stored
	msgs := f.GetMessages("C001")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "hello world" {
		t.Fatalf("expected 'hello world', got %q", msgs[0].Text)
	}
	if msgs[0].User != "U001" {
		t.Fatalf("expected user U001, got %q", msgs[0].User)
	}
	if msgs[0].TS != ts {
		t.Fatalf("expected ts %q, got %q", ts, msgs[0].TS)
	}

	// Verify event emitted
	select {
	case evt := <-f.Events():
		me, ok := evt.(MessageEvent)
		if !ok {
			t.Fatalf("expected MessageEvent, got %T", evt)
		}
		if me.Channel != "C001" {
			t.Fatalf("expected channel C001, got %q", me.Channel)
		}
		if me.Text != "hello world" {
			t.Fatalf("expected text 'hello world', got %q", me.Text)
		}
		if me.TS != ts {
			t.Fatalf("expected ts %q, got %q", ts, me.TS)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for event")
	}
}

func TestUserPostToNonExistentChannel(t *testing.T) {
	f := New()
	defer f.Close()

	ts := f.UserPost("C999", "U001", "orphan message")
	if ts != "" {
		t.Fatalf("expected empty ts for non-existent channel, got %q", ts)
	}
}

func TestAddReaction(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "react to me")
	drainEvent(t, f) // drain message event

	errStr := f.AddReaction("C001", ts, "eyes", "U002")
	if errStr != "" {
		t.Fatalf("expected no error, got %q", errStr)
	}

	// Verify reaction stored
	reactions := f.GetReactions("C001", ts)
	if len(reactions) != 1 {
		t.Fatalf("expected 1 reaction, got %d", len(reactions))
	}
	if reactions[0].Name != "eyes" {
		t.Fatalf("expected reaction 'eyes', got %q", reactions[0].Name)
	}
	if reactions[0].User != "U002" {
		t.Fatalf("expected user U002, got %q", reactions[0].User)
	}

	// Verify event emitted
	select {
	case evt := <-f.Events():
		re, ok := evt.(ReactionAddedEvent)
		if !ok {
			t.Fatalf("expected ReactionAddedEvent, got %T", evt)
		}
		if re.Reaction != "eyes" {
			t.Fatalf("expected reaction 'eyes', got %q", re.Reaction)
		}
		if re.User != "U002" {
			t.Fatalf("expected user U002, got %q", re.User)
		}
		if re.Item.Channel != "C001" {
			t.Fatalf("expected channel C001, got %q", re.Item.Channel)
		}
		if re.ItemUser != "U001" {
			t.Fatalf("expected item user U001, got %q", re.ItemUser)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for event")
	}
}

func TestAddReactionDuplicate(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "react to me")
	drainEvent(t, f) // drain message event

	errStr := f.AddReaction("C001", ts, "eyes", "U002")
	if errStr != "" {
		t.Fatalf("expected no error, got %q", errStr)
	}
	drainEvent(t, f) // drain reaction event

	// Duplicate
	errStr = f.AddReaction("C001", ts, "eyes", "U002")
	if errStr != "already_reacted" {
		t.Fatalf("expected 'already_reacted', got %q", errStr)
	}

	// Same emoji, different user should succeed
	errStr = f.AddReaction("C001", ts, "eyes", "U003")
	if errStr != "" {
		t.Fatalf("expected no error for different user, got %q", errStr)
	}
}

func TestRemoveReaction(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "react to me")
	drainEvent(t, f) // message event

	f.AddReaction("C001", ts, "eyes", "U002")
	drainEvent(t, f) // reaction event

	f.RemoveReaction("C001", ts, "eyes", "U002")

	// Verify reaction removed
	reactions := f.GetReactions("C001", ts)
	if len(reactions) != 0 {
		t.Fatalf("expected 0 reactions after removal, got %d", len(reactions))
	}

	// Verify event emitted
	select {
	case evt := <-f.Events():
		re, ok := evt.(ReactionRemovedEvent)
		if !ok {
			t.Fatalf("expected ReactionRemovedEvent, got %T", evt)
		}
		if re.Reaction != "eyes" {
			t.Fatalf("expected reaction 'eyes', got %q", re.Reaction)
		}
		if re.User != "U002" {
			t.Fatalf("expected user U002, got %q", re.User)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for event")
	}
}

func TestGetThreadReplies(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	// Post a parent message
	parentTS := f.UserPost("C001", "U001", "parent message")
	drainEvent(t, f)

	// Post thread replies by directly adding them to the channel
	f.mu.Lock()
	ch := f.channels["C001"]
	reply1 := &Message{
		TS:       f.nextTS(),
		Channel:  "C001",
		User:     "U002",
		Text:     "reply 1",
		ThreadTS: parentTS,
	}
	reply2 := &Message{
		TS:       f.nextTS(),
		Channel:  "C001",
		User:     "U003",
		Text:     "reply 2",
		ThreadTS: parentTS,
	}
	ch.Messages = append(ch.Messages, reply1, reply2)
	f.mu.Unlock()

	replies := f.GetThreadReplies("C001", parentTS)
	if len(replies) != 2 {
		t.Fatalf("expected 2 replies, got %d", len(replies))
	}
	if replies[0].Text != "reply 1" {
		t.Fatalf("expected 'reply 1', got %q", replies[0].Text)
	}
	if replies[1].Text != "reply 2" {
		t.Fatalf("expected 'reply 2', got %q", replies[1].Text)
	}

	// Top-level messages should not include thread replies
	topLevel := f.GetMessages("C001")
	if len(topLevel) != 1 {
		t.Fatalf("expected 1 top-level message, got %d", len(topLevel))
	}
}

// --- HTTP handler tests ---

func TestHTTPChatPostMessage(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	resp := postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel": {"C001"},
		"text":    {"hello from HTTP"},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}
	if resp["channel"] != "C001" {
		t.Fatalf("expected channel C001, got %v", resp["channel"])
	}
	ts, ok := resp["ts"].(string)
	if !ok || ts == "" {
		t.Fatal("expected non-empty ts")
	}

	// Verify message stored
	msgs := f.GetMessages("C001")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "hello from HTTP" {
		t.Fatalf("expected 'hello from HTTP', got %q", msgs[0].Text)
	}
}

func TestHTTPChatPostMessageThread(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	// Post parent
	resp := postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel": {"C001"},
		"text":    {"parent"},
	})
	parentTS := resp["ts"].(string)

	// Post reply
	resp = postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel":   {"C001"},
		"text":      {"reply"},
		"thread_ts": {parentTS},
	})
	replyTS := resp["ts"].(string)

	if parentTS == replyTS {
		t.Fatal("parent and reply should have different ts")
	}

	// Verify thread
	replies := f.GetThreadReplies("C001", parentTS)
	if len(replies) != 1 {
		t.Fatalf("expected 1 reply, got %d", len(replies))
	}
	if replies[0].Text != "reply" {
		t.Fatalf("expected 'reply', got %q", replies[0].Text)
	}
}

func TestHTTPConversationsHistory(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts1 := f.UserPost("C001", "U001", "msg1")
	ts2 := f.UserPost("C001", "U001", "msg2")
	ts3 := f.UserPost("C001", "U001", "msg3")
	drainAllEvents(t, f, 3)

	// Get all messages
	resp := postForm(t, f.server.URL+"/api/conversations.history", url.Values{
		"channel": {"C001"},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	msgs := resp["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(msgs))
	}

	// Test oldest filter
	resp = postForm(t, f.server.URL+"/api/conversations.history", url.Values{
		"channel": {"C001"},
		"oldest":  {ts1},
	})
	msgs = resp["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages after oldest filter, got %d", len(msgs))
	}

	// Test latest filter
	resp = postForm(t, f.server.URL+"/api/conversations.history", url.Values{
		"channel": {"C001"},
		"latest":  {ts2},
	})
	msgs = resp["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages with latest filter, got %d", len(msgs))
	}

	// Test limit
	resp = postForm(t, f.server.URL+"/api/conversations.history", url.Values{
		"channel": {"C001"},
		"limit":   {"1"},
	})
	msgs = resp["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message with limit, got %d", len(msgs))
	}

	_ = ts3 // used to generate messages
}

func TestHTTPConversationsReplies(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	// Post parent
	parentResp := postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel": {"C001"},
		"text":    {"parent"},
	})
	parentTS := parentResp["ts"].(string)

	// Post replies
	postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel":   {"C001"},
		"text":      {"reply1"},
		"thread_ts": {parentTS},
	})
	postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel":   {"C001"},
		"text":      {"reply2"},
		"thread_ts": {parentTS},
	})

	// Get replies
	resp := postForm(t, f.server.URL+"/api/conversations.replies", url.Values{
		"channel": {"C001"},
		"ts":      {parentTS},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	msgs := resp["messages"].([]any)
	// Should include parent + 2 replies = 3
	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages (parent + 2 replies), got %d", len(msgs))
	}
}

func TestHTTPReactionsAdd(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "react to me")
	drainEvent(t, f)

	// Happy path
	resp := postForm(t, f.server.URL+"/api/reactions.add", url.Values{
		"channel":   {"C001"},
		"name":      {"package"},
		"timestamp": {ts},
	})
	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}
	drainEvent(t, f) // reaction event

	// Verify reaction stored
	reactions := f.GetReactions("C001", ts)
	if len(reactions) != 1 {
		t.Fatalf("expected 1 reaction, got %d", len(reactions))
	}

	// Duplicate should fail
	resp = postForm(t, f.server.URL+"/api/reactions.add", url.Values{
		"channel":   {"C001"},
		"name":      {"package"},
		"timestamp": {ts},
	})
	if resp["ok"].(bool) {
		t.Fatal("expected ok=false for duplicate reaction")
	}
	if resp["error"] != "already_reacted" {
		t.Fatalf("expected 'already_reacted' error, got %v", resp["error"])
	}
}

func TestHTTPReactionsGet(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "react to me")
	drainEvent(t, f)

	f.AddReaction("C001", ts, "package", "UBOT")
	drainEvent(t, f)
	f.AddReaction("C001", ts, "eyes", "U002")
	drainEvent(t, f)

	resp := postForm(t, f.server.URL+"/api/reactions.get", url.Values{
		"channel":   {"C001"},
		"timestamp": {ts},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	msg := resp["message"].(map[string]any)
	reactions := msg["reactions"].([]any)
	if len(reactions) != 2 {
		t.Fatalf("expected 2 reaction groups, got %d", len(reactions))
	}
}

func TestHTTPConversationsJoin(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	if f.IsMember("C001", f.BotUserID()) {
		t.Fatal("bot should not be a member initially")
	}

	resp := postForm(t, f.server.URL+"/api/conversations.join", url.Values{
		"channel": {"C001"},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	if !f.IsMember("C001", f.BotUserID()) {
		t.Fatal("bot should be a member after join")
	}

	// Joining again should be idempotent
	resp = postForm(t, f.server.URL+"/api/conversations.join", url.Values{
		"channel": {"C001"},
	})
	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true for idempotent join")
	}
}

func TestHTTPViewsOpenAndUpdate(t *testing.T) {
	f := New()
	defer f.Close()

	viewJSON := `{"type":"modal","title":{"type":"plain_text","text":"Test Modal"},"blocks":[{"type":"section","text":{"type":"plain_text","text":"Hello"}}]}`

	resp := postForm(t, f.server.URL+"/api/views.open", url.Values{
		"trigger_id": {"T001"},
		"view":       {viewJSON},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	view := resp["view"].(map[string]any)
	viewID := view["id"].(string)
	if viewID == "" {
		t.Fatal("expected non-empty view ID")
	}

	// Verify stored
	stored := f.GetView(viewID)
	if stored == nil {
		t.Fatal("view not found in store")
	}
	if stored.Type != "modal" {
		t.Fatalf("expected type 'modal', got %q", stored.Type)
	}
	if stored.Title != "Test Modal" {
		t.Fatalf("expected title 'Test Modal', got %q", stored.Title)
	}

	// Update the view
	updatedViewJSON := `{"type":"modal","title":{"type":"plain_text","text":"Updated Modal"},"blocks":[{"type":"section","text":{"type":"plain_text","text":"Updated"}}]}`
	resp = postForm(t, f.server.URL+"/api/views.update", url.Values{
		"view_id": {viewID},
		"view":    {updatedViewJSON},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true for update, got %v", resp)
	}

	stored = f.GetView(viewID)
	if stored.Title != "Updated Modal" {
		t.Fatalf("expected title 'Updated Modal', got %q", stored.Title)
	}
}

func TestHTTPViewsPublish(t *testing.T) {
	f := New()
	defer f.Close()

	viewJSON := `{"type":"home","blocks":[{"type":"section","text":{"type":"plain_text","text":"Welcome"}}]}`

	resp := postForm(t, f.server.URL+"/api/views.publish", url.Values{
		"user_id": {"U001"},
		"view":    {viewJSON},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	view := resp["view"].(map[string]any)
	viewID := view["id"].(string)
	if viewID == "" {
		t.Fatal("expected non-empty view ID")
	}

	stored := f.GetView(viewID)
	if stored == nil {
		t.Fatal("view not found")
	}
	if stored.Type != "home" {
		t.Fatalf("expected type 'home', got %q", stored.Type)
	}
	if stored.UserID != "U001" {
		t.Fatalf("expected user_id 'U001', got %q", stored.UserID)
	}
}

func TestHTTPChatScheduleMessage(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	resp := postForm(t, f.server.URL+"/api/chat.scheduleMessage", url.Values{
		"channel": {"C001"},
		"text":    {"scheduled hello"},
		"post_at": {"1700000100"},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	scheduledID, ok := resp["scheduled_message_id"].(string)
	if !ok || scheduledID == "" {
		t.Fatal("expected non-empty scheduled_message_id")
	}

	scheduled := f.GetScheduledMessages()
	if len(scheduled) != 1 {
		t.Fatalf("expected 1 scheduled message, got %d", len(scheduled))
	}
	if scheduled[0].Text != "scheduled hello" {
		t.Fatalf("expected 'scheduled hello', got %q", scheduled[0].Text)
	}
}

func TestHTTPBookmarksAdd(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	resp := postForm(t, f.server.URL+"/api/bookmarks.add", url.Values{
		"channel_id": {"C001"},
		"title":      {"Docs"},
		"link":       {"https://example.com"},
		"type":       {"link"},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	bookmarks := f.GetBookmarks("C001")
	if len(bookmarks) != 1 {
		t.Fatalf("expected 1 bookmark, got %d", len(bookmarks))
	}
	if bookmarks[0]["title"] != "Docs" {
		t.Fatalf("expected title 'Docs', got %v", bookmarks[0]["title"])
	}
	if bookmarks[0]["link"] != "https://example.com" {
		t.Fatalf("expected link 'https://example.com', got %v", bookmarks[0]["link"])
	}
}

func TestHTTPPinsAdd(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "pin me")
	drainEvent(t, f)

	resp := postForm(t, f.server.URL+"/api/pins.add", url.Values{
		"channel":   {"C001"},
		"timestamp": {ts},
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	f.mu.RLock()
	ch := f.channels["C001"]
	if len(ch.Pins) != 1 || ch.Pins[0] != ts {
		t.Fatalf("expected pin at ts %q, got %v", ts, ch.Pins)
	}
	f.mu.RUnlock()
}

func TestHTTPUsersInfo(t *testing.T) {
	f := New()
	defer f.Close()

	f.AddUser("U001", "alice")

	resp := postForm(t, f.server.URL+"/api/users.info", url.Values{
		"user": {"U001"},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	user := resp["user"].(map[string]any)
	if user["id"] != "U001" {
		t.Fatalf("expected id U001, got %v", user["id"])
	}
	if user["name"] != "alice" {
		t.Fatalf("expected name 'alice', got %v", user["name"])
	}

	// Non-existent user
	resp = postForm(t, f.server.URL+"/api/users.info", url.Values{
		"user": {"U999"},
	})
	if resp["ok"].(bool) {
		t.Fatal("expected ok=false for non-existent user")
	}
}

func TestHTTPChatUpdate(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")
	ts := f.UserPost("C001", "U001", "original")
	drainEvent(t, f)

	resp := postForm(t, f.server.URL+"/api/chat.update", url.Values{
		"channel": {"C001"},
		"ts":      {ts},
		"text":    {"updated"},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	msgs := f.GetMessages("C001")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "updated" {
		t.Fatalf("expected 'updated', got %q", msgs[0].Text)
	}
}

func TestHTTPConversationsInfo(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	resp := postForm(t, f.server.URL+"/api/conversations.info", url.Values{
		"channel": {"C001"},
	})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	ch := resp["channel"].(map[string]any)
	if ch["id"] != "C001" {
		t.Fatalf("expected id C001, got %v", ch["id"])
	}
	if ch["name"] != "test-channel" {
		t.Fatalf("expected name 'test-channel', got %v", ch["name"])
	}

	// Non-existent
	resp = postForm(t, f.server.URL+"/api/conversations.info", url.Values{
		"channel": {"C999"},
	})
	if resp["ok"].(bool) {
		t.Fatal("expected ok=false for non-existent channel")
	}
}

func TestHTTPConversationsList(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "alpha")
	f.CreateChannel("C002", "beta")

	resp := postForm(t, f.server.URL+"/api/conversations.list", url.Values{})

	if !resp["ok"].(bool) {
		t.Fatal("expected ok=true")
	}

	channels := resp["channels"].([]any)
	if len(channels) != 2 {
		t.Fatalf("expected 2 channels, got %d", len(channels))
	}
}

func TestUniqueTimestamps(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test")

	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		ts := f.UserPost("C001", "U001", "msg")
		if seen[ts] {
			t.Fatalf("duplicate ts: %s", ts)
		}
		seen[ts] = true
	}
}

// Integration test: simulate full SlackMQ delivery flow
func TestSlackMQFlowSimulation(t *testing.T) {
	f := New()
	defer f.Close()

	// 1. Create topic + queue channels
	f.CreateChannel("C_TOPIC", "order-events")
	f.CreateChannel("C_QUEUE", "billing")
	f.AddUser("U_PUB", "publisher")
	f.AddUser("U_CONSUMER", "consumer")

	// 2. UserPost to topic (publisher publishes)
	topicTS := f.UserPost("C_TOPIC", "U_PUB", `{"order_id": "ORD-9042", "action": "confirmed"}`)
	drainEvent(t, f) // message event

	// 3. PostMessage as broker to queue (fan-out)
	queueResp := postForm(t, f.server.URL+"/api/chat.postMessage", url.Values{
		"channel": {"C_QUEUE"},
		"text":    {`{"order_id": "ORD-9042", "action": "confirmed"}`},
	})
	queueTS := queueResp["ts"].(string)
	drainEvent(t, f) // message event

	// 4. Add :package: reaction (broker marks as delivered)
	resp := postForm(t, f.server.URL+"/api/reactions.add", url.Values{
		"channel":   {"C_QUEUE"},
		"name":      {"package"},
		"timestamp": {queueTS},
	})
	if !resp["ok"].(bool) {
		t.Fatal("failed to add :package: reaction")
	}
	drainEvent(t, f)

	// 5. Add :eyes: reaction (consumer claims)
	errStr := f.AddReaction("C_QUEUE", queueTS, "eyes", "U_CONSUMER")
	if errStr != "" {
		t.Fatalf("failed to add :eyes: reaction: %s", errStr)
	}
	drainEvent(t, f)

	// 6. Add :lock: reaction (broker confirms claim)
	resp = postForm(t, f.server.URL+"/api/reactions.add", url.Values{
		"channel":   {"C_QUEUE"},
		"name":      {"lock"},
		"timestamp": {queueTS},
	})
	if !resp["ok"].(bool) {
		t.Fatal("failed to add :lock: reaction")
	}
	drainEvent(t, f)

	// 7. Add :thumbsup: (consumer ACKs)
	errStr = f.AddReaction("C_QUEUE", queueTS, "+1", "U_CONSUMER")
	if errStr != "" {
		t.Fatalf("failed to add :+1: reaction: %s", errStr)
	}
	drainEvent(t, f)

	// 8. Verify all messages and reactions
	topicMsgs := f.GetMessages("C_TOPIC")
	if len(topicMsgs) != 1 {
		t.Fatalf("expected 1 topic message, got %d", len(topicMsgs))
	}
	if topicMsgs[0].TS != topicTS {
		t.Fatalf("topic message ts mismatch")
	}

	queueMsgs := f.GetMessages("C_QUEUE")
	if len(queueMsgs) != 1 {
		t.Fatalf("expected 1 queue message, got %d", len(queueMsgs))
	}
	if queueMsgs[0].TS != queueTS {
		t.Fatalf("queue message ts mismatch")
	}

	reactions := f.GetReactions("C_QUEUE", queueTS)
	if len(reactions) != 4 {
		t.Fatalf("expected 4 reactions, got %d", len(reactions))
	}

	// Verify specific reactions exist
	reactionNames := make(map[string]bool)
	for _, r := range reactions {
		reactionNames[r.Name] = true
	}
	for _, expected := range []string{"package", "eyes", "lock", "+1"} {
		if !reactionNames[expected] {
			t.Fatalf("expected reaction %q not found", expected)
		}
	}
}

// --- helpers ---

// postForm sends a form-encoded POST request and returns the JSON response.
func postForm(t *testing.T, url string, values url.Values) map[string]any {
	t.Helper()
	resp, err := http.PostForm(url, values)
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	return result
}

// postJSON sends a JSON POST request and returns the JSON response.
func postJSON(t *testing.T, url string, body map[string]any) map[string]any {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", strings.NewReader(string(b)))
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	return result
}

// drainEvent reads and discards one event from the event channel.
func drainEvent(t *testing.T, f *FakeSlack) {
	t.Helper()
	select {
	case <-f.Events():
	case <-time.After(time.Second):
		t.Fatal("timeout waiting to drain event")
	}
}

// drainAllEvents reads and discards n events from the event channel.
func drainAllEvents(t *testing.T, f *FakeSlack, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		drainEvent(t, f)
	}
}

func TestHTTPJSONBody(t *testing.T) {
	f := New()
	defer f.Close()

	f.CreateChannel("C001", "test-channel")

	resp := postJSON(t, f.server.URL+"/api/chat.postMessage", map[string]any{
		"channel": "C001",
		"text":    "json body test",
	})

	if !resp["ok"].(bool) {
		t.Fatalf("expected ok=true, got %v", resp)
	}

	msgs := f.GetMessages("C001")
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].Text != "json body test" {
		t.Fatalf("expected 'json body test', got %q", msgs[0].Text)
	}
}
