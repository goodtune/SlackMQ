package fakeslack

// MessageEvent represents a new message in a channel.
type MessageEvent struct {
	Type     string // "message"
	Channel  string
	User     string
	Text     string
	TS       string
	ThreadTS string
}

// ReactionAddedEvent represents an emoji reaction being added.
type ReactionAddedEvent struct {
	Type     string // "reaction_added"
	User     string
	Reaction string
	ItemUser string
	Item     ReactionItem
}

// ReactionRemovedEvent represents an emoji reaction being removed.
type ReactionRemovedEvent struct {
	Type     string // "reaction_removed"
	User     string
	Reaction string
	Item     ReactionItem
}

// ReactionItem identifies the message a reaction was applied to.
type ReactionItem struct {
	Type    string // "message"
	Channel string
	TS      string
}
