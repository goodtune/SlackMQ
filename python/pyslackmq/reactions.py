# Emoji reaction constants for the SlackMQ protocol.
#
# These mirror the broker's reaction definitions (design spec section 3.1).

REACTION_DELIVERED = "package"
REACTION_CLAIMED = "eyes"
REACTION_LOCKED = "lock"
REACTION_ACKED = "+1"
REACTION_NACKED = "-1"
REACTION_REDELIVERED = "arrows_counterclockwise"
REACTION_DEAD_LETTERED = "skull"

TERMINAL_REACTIONS = {
    REACTION_ACKED,
    REACTION_NACKED,
    REACTION_DEAD_LETTERED,
    REACTION_REDELIVERED,
}

INELIGIBLE_REACTIONS = {
    REACTION_CLAIMED,
    REACTION_LOCKED,
    REACTION_ACKED,
    REACTION_NACKED,
    REACTION_DEAD_LETTERED,
    REACTION_REDELIVERED,
}


def is_terminal(reaction: str) -> bool:
    """Return True if *reaction* represents a terminal state."""
    return reaction in TERMINAL_REACTIONS


def is_eligible(reactions: list[str]) -> bool:
    """Return True if a message bearing *reactions* is eligible for consumption.

    Eligible means:
    - :package: is present (broker delivered it), AND
    - none of the ineligible reactions are present.
    """
    if REACTION_DELIVERED not in reactions:
        return False
    return not any(r in INELIGIBLE_REACTIONS for r in reactions)
