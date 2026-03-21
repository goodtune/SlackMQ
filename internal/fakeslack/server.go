package fakeslack

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"time"
)

// FakeSlack is a lightweight in-memory fake Slack server for testing.
// It implements a subset of the Slack Web API and simulates Socket Mode events.
type FakeSlack struct {
	mu        sync.RWMutex
	channels  map[string]*Channel
	reactions map[string][]Reaction // key: "channelID:ts"
	views     map[string]*View
	users     map[string]string // userID -> display name
	scheduled []*Message
	eventCh   chan any   // Socket Mode events emitted here
	tsCtr     atomic.Int64 // monotonic counter for generating unique ts values
	server    *httptest.Server
	botUserID string // the "bot" user ID (default "UBOT")
	viewCtr   atomic.Int64 // monotonic counter for view IDs
}

// New creates a new FakeSlack server and starts the HTTP test server.
func New() *FakeSlack {
	f := &FakeSlack{
		channels:  make(map[string]*Channel),
		reactions: make(map[string][]Reaction),
		views:     make(map[string]*View),
		users:     make(map[string]string),
		eventCh:   make(chan any, 100),
		botUserID: "UBOT",
	}

	mux := http.NewServeMux()
	f.registerHandlers(mux)
	f.server = httptest.NewServer(mux)

	return f
}

// Close shuts down the fake server.
func (f *FakeSlack) Close() {
	f.server.Close()
}

// URL returns the base URL for the fake server, with trailing slash,
// suitable for use with slack.OptionAPIURL().
func (f *FakeSlack) URL() string {
	return f.server.URL + "/api/"
}

// Events returns a read-only channel of Socket Mode events.
func (f *FakeSlack) Events() <-chan any {
	return f.eventCh
}

// BotUserID returns the bot user ID used by the fake server.
func (f *FakeSlack) BotUserID() string {
	return f.botUserID
}

// nextTS generates a unique timestamp in Slack ts format.
func (f *FakeSlack) nextTS() string {
	n := f.tsCtr.Add(1)
	return fmt.Sprintf("1700000000.%06d", n)
}

// nextViewID generates a unique view ID.
func (f *FakeSlack) nextViewID() string {
	n := f.viewCtr.Add(1)
	return fmt.Sprintf("V%06d", n)
}

// reactionKey builds the map key for looking up reactions.
func reactionKey(channelID, ts string) string {
	return channelID + ":" + ts
}

// CreateChannel creates a channel in the fake server.
func (f *FakeSlack) CreateChannel(id, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.channels[id] = &Channel{
		ID:        id,
		Name:      name,
		Members:   []string{},
		Messages:  []*Message{},
		Pins:      []string{},
		Bookmarks: []map[string]any{},
		CreatedAt: time.Now(),
	}
}

// AddUser registers a user in the fake server.
func (f *FakeSlack) AddUser(id, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.users[id] = name
}

// UserPost simulates a user posting a message to a channel.
// It stores the message, emits a MessageEvent, and returns the timestamp.
func (f *FakeSlack) UserPost(channelID, userID, text string) string {
	ts := f.nextTS()

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		return ""
	}

	msg := &Message{
		TS:      ts,
		Channel: channelID,
		User:    userID,
		Text:    text,
	}
	ch.Messages = append(ch.Messages, msg)
	f.mu.Unlock()

	// Emit message event
	f.eventCh <- MessageEvent{
		Type:    "message",
		Channel: channelID,
		User:    userID,
		Text:    text,
		TS:      ts,
	}

	return ts
}

// AddReaction adds a reaction to a message and emits a ReactionAddedEvent.
// Returns an error string if the reaction already exists for that user+emoji.
func (f *FakeSlack) AddReaction(channelID, ts, emoji, userID string) string {
	key := reactionKey(channelID, ts)

	f.mu.Lock()
	// Check for duplicate
	for _, r := range f.reactions[key] {
		if r.Name == emoji && r.User == userID {
			f.mu.Unlock()
			return "already_reacted"
		}
	}

	// Find the message author for ItemUser
	var itemUser string
	if ch, ok := f.channels[channelID]; ok {
		for _, m := range ch.Messages {
			if m.TS == ts {
				itemUser = m.User
				break
			}
		}
	}

	f.reactions[key] = append(f.reactions[key], Reaction{
		Name: emoji,
		User: userID,
		TS:   ts,
	})
	f.mu.Unlock()

	// Emit reaction_added event
	f.eventCh <- ReactionAddedEvent{
		Type:     "reaction_added",
		User:     userID,
		Reaction: emoji,
		ItemUser: itemUser,
		Item: ReactionItem{
			Type:    "message",
			Channel: channelID,
			TS:      ts,
		},
	}

	return ""
}

// RemoveReaction removes a reaction from a message and emits a ReactionRemovedEvent.
func (f *FakeSlack) RemoveReaction(channelID, ts, emoji, userID string) {
	key := reactionKey(channelID, ts)

	f.mu.Lock()
	reactions := f.reactions[key]
	for i, r := range reactions {
		if r.Name == emoji && r.User == userID {
			f.reactions[key] = append(reactions[:i], reactions[i+1:]...)
			break
		}
	}
	f.mu.Unlock()

	// Emit reaction_removed event
	f.eventCh <- ReactionRemovedEvent{
		Type:     "reaction_removed",
		User:     userID,
		Reaction: emoji,
		Item: ReactionItem{
			Type:    "message",
			Channel: channelID,
			TS:      ts,
		},
	}
}

// GetMessages returns all top-level messages (non-thread replies) for a channel.
func (f *FakeSlack) GetMessages(channelID string) []*Message {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ch, ok := f.channels[channelID]
	if !ok {
		return nil
	}

	var msgs []*Message
	for _, m := range ch.Messages {
		if m.ThreadTS == "" || m.ThreadTS == m.TS {
			msgs = append(msgs, m)
		}
	}
	return msgs
}

// GetThreadReplies returns thread replies for a given thread parent ts.
func (f *FakeSlack) GetThreadReplies(channelID, threadTS string) []*Message {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ch, ok := f.channels[channelID]
	if !ok {
		return nil
	}

	var replies []*Message
	for _, m := range ch.Messages {
		if m.ThreadTS == threadTS && m.TS != threadTS {
			replies = append(replies, m)
		}
	}
	return replies
}

// GetReactions returns all reactions for a given message.
func (f *FakeSlack) GetReactions(channelID, ts string) []Reaction {
	f.mu.RLock()
	defer f.mu.RUnlock()

	key := reactionKey(channelID, ts)
	result := make([]Reaction, len(f.reactions[key]))
	copy(result, f.reactions[key])
	return result
}

// GetView returns a stored view by ID.
func (f *FakeSlack) GetView(viewID string) *View {
	f.mu.RLock()
	defer f.mu.RUnlock()

	v, ok := f.views[viewID]
	if !ok {
		return nil
	}
	return v
}

// GetScheduledMessages returns all scheduled messages.
func (f *FakeSlack) GetScheduledMessages() []*Message {
	f.mu.RLock()
	defer f.mu.RUnlock()

	result := make([]*Message, len(f.scheduled))
	copy(result, f.scheduled)
	return result
}

// GetBookmarks returns all bookmarks for a channel.
func (f *FakeSlack) GetBookmarks(channelID string) []map[string]any {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ch, ok := f.channels[channelID]
	if !ok {
		return nil
	}
	result := make([]map[string]any, len(ch.Bookmarks))
	copy(result, ch.Bookmarks)
	return result
}

// GetChannelTopic returns the topic string for a channel.
func (f *FakeSlack) GetChannelTopic(channelID string) string {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ch, ok := f.channels[channelID]
	if !ok {
		return ""
	}
	return ch.Topic
}

// IsMember checks if a user is a member of a channel.
func (f *FakeSlack) IsMember(channelID, userID string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ch, ok := f.channels[channelID]
	if !ok {
		return false
	}
	for _, m := range ch.Members {
		if m == userID {
			return true
		}
	}
	return false
}
