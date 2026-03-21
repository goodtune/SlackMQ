package fakeslack

import "time"

// Message represents a Slack message stored in the fake server.
type Message struct {
	TS       string
	Channel  string
	User     string
	Text     string
	Blocks   []map[string]any
	ThreadTS string // non-empty if this is a thread reply
	BotID    string
}

// Reaction represents an emoji reaction on a message.
type Reaction struct {
	Name string
	User string
	TS   string // message ts
}

// Channel represents a Slack channel in the fake server.
type Channel struct {
	ID        string
	Name      string
	Topic     string
	Purpose   string
	Members   []string
	Messages  []*Message
	Pins      []string // message timestamps
	Bookmarks []map[string]any
	CreatedAt time.Time
}

// View represents a Slack modal or App Home view.
type View struct {
	ID         string
	Type       string // "modal" or "home"
	TeamID     string
	UserID     string
	Blocks     []map[string]any
	Title      string
	ExternalID string
}
