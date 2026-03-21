package slackutil

import (
	"fmt"
	"strings"

	"github.com/slack-go/slack"
)

// ResolveChannel resolves a channel identifier (name or ID) to a channel ID.
// If the input starts with "C" or "G", it is treated as an ID and returned as-is.
// Otherwise, it searches conversations.list for a matching name.
func ResolveChannel(client *slack.Client, nameOrID string) (string, error) {
	if strings.HasPrefix(nameOrID, "C") || strings.HasPrefix(nameOrID, "G") {
		return nameOrID, nil
	}

	// Strip leading '#' if present.
	name := strings.TrimPrefix(nameOrID, "#")

	cursor := ""
	for {
		params := &slack.GetConversationsParameters{
			Cursor:          cursor,
			ExcludeArchived: true,
			Limit:           200,
			Types:           []string{"public_channel", "private_channel"},
		}
		channels, nextCursor, err := client.GetConversations(params)
		if err != nil {
			return "", fmt.Errorf("resolve channel %q: %w", nameOrID, err)
		}
		for _, ch := range channels {
			if ch.Name == name {
				return ch.ID, nil
			}
		}
		if nextCursor == "" {
			break
		}
		cursor = nextCursor
	}

	return "", fmt.Errorf("resolve channel %q: channel not found", nameOrID)
}
