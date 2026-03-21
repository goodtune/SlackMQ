package slackutil

import "regexp"

// channelRefPattern matches Slack channel references like "<#C0123ABCD|deployments>" or "<#G0123ABCD|private-group>".
var channelRefPattern = regexp.MustCompile(`<#([CG][A-Z0-9]+)\|([^>]+)>`)

// ChannelRef represents a parsed Slack channel reference.
type ChannelRef struct {
	ID   string // e.g., "C0123ABCD"
	Name string // e.g., "deployments"
}

// ParseChannelRef parses a Slack channel reference like "<#C0123ABCD|deployments>".
// Returns nil if the input doesn't match the expected format.
func ParseChannelRef(s string) *ChannelRef {
	matches := channelRefPattern.FindStringSubmatch(s)
	if matches == nil {
		return nil
	}
	return &ChannelRef{
		ID:   matches[1],
		Name: matches[2],
	}
}

// ParseAllChannelRefs extracts all channel references from a string.
func ParseAllChannelRefs(s string) []ChannelRef {
	allMatches := channelRefPattern.FindAllStringSubmatch(s, -1)
	if allMatches == nil {
		return nil
	}
	refs := make([]ChannelRef, 0, len(allMatches))
	for _, matches := range allMatches {
		refs = append(refs, ChannelRef{
			ID:   matches[1],
			Name: matches[2],
		})
	}
	return refs
}
