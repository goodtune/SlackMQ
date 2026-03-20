package protocol

// Emoji reaction constants used throughout the SlackMQ system.
// These map to Slack emoji short codes (without colons).
const (
	ReactionDelivered    = "package"
	ReactionClaimed      = "eyes"
	ReactionLocked       = "lock"
	ReactionAcked        = "+1"
	ReactionNacked       = "-1"
	ReactionRedelivered  = "arrows_counterclockwise"
	ReactionDeadLettered = "skull"
)

// TerminalReactions are reactions that indicate a message is no longer eligible for consumption.
var TerminalReactions = []string{ReactionAcked, ReactionNacked, ReactionDeadLettered, ReactionRedelivered}

// IneligibleReactions are all reactions that make a message ineligible for new consumer claims.
var IneligibleReactions = []string{ReactionClaimed, ReactionLocked, ReactionAcked, ReactionNacked, ReactionDeadLettered, ReactionRedelivered}

// IsTerminal returns true if the reaction indicates a terminal delivery state.
func IsTerminal(reaction string) bool {
	for _, r := range TerminalReactions {
		if r == reaction {
			return true
		}
	}
	return false
}

// IsEligible checks if a message with the given reactions is eligible for consumption.
// A message is eligible if it has ReactionDelivered and none of the IneligibleReactions.
func IsEligible(reactions []string) bool {
	hasDelivered := false
	for _, r := range reactions {
		if r == ReactionDelivered {
			hasDelivered = true
		}
		for _, ineligible := range IneligibleReactions {
			if r == ineligible {
				return false
			}
		}
	}
	return hasDelivered
}
