"""Tests for pyslackmq.reactions."""

from pyslackmq.reactions import (
    INELIGIBLE_REACTIONS,
    REACTION_ACKED,
    REACTION_CLAIMED,
    REACTION_DEAD_LETTERED,
    REACTION_DELIVERED,
    REACTION_LOCKED,
    REACTION_NACKED,
    REACTION_REDELIVERED,
    TERMINAL_REACTIONS,
    is_eligible,
    is_terminal,
)


# ── is_terminal ──────────────────────────────────────────────────────


class TestIsTerminal:
    def test_acked_is_terminal(self):
        assert is_terminal(REACTION_ACKED) is True

    def test_nacked_is_terminal(self):
        assert is_terminal(REACTION_NACKED) is True

    def test_dead_lettered_is_terminal(self):
        assert is_terminal(REACTION_DEAD_LETTERED) is True

    def test_redelivered_is_terminal(self):
        assert is_terminal(REACTION_REDELIVERED) is True

    def test_delivered_is_not_terminal(self):
        assert is_terminal(REACTION_DELIVERED) is False

    def test_claimed_is_not_terminal(self):
        assert is_terminal(REACTION_CLAIMED) is False

    def test_locked_is_not_terminal(self):
        assert is_terminal(REACTION_LOCKED) is False

    def test_arbitrary_reaction_is_not_terminal(self):
        assert is_terminal("tada") is False


# ── is_eligible ──────────────────────────────────────────────────────


class TestIsEligible:
    def test_only_package_is_eligible(self):
        assert is_eligible([REACTION_DELIVERED]) is True

    def test_no_reactions_not_eligible(self):
        assert is_eligible([]) is False

    def test_missing_package_not_eligible(self):
        assert is_eligible(["tada", "rocket"]) is False

    def test_package_with_eyes_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_CLAIMED]) is False

    def test_package_with_lock_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_LOCKED]) is False

    def test_package_with_ack_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_ACKED]) is False

    def test_package_with_nack_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_NACKED]) is False

    def test_package_with_skull_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_DEAD_LETTERED]) is False

    def test_package_with_redelivered_not_eligible(self):
        assert is_eligible([REACTION_DELIVERED, REACTION_REDELIVERED]) is False

    def test_package_with_unrelated_reaction_eligible(self):
        assert is_eligible([REACTION_DELIVERED, "tada"]) is True

    def test_all_ineligible_reactions_covered(self):
        """Every ineligible reaction individually makes a message ineligible."""
        for reaction in INELIGIBLE_REACTIONS:
            assert is_eligible([REACTION_DELIVERED, reaction]) is False

    def test_all_terminal_reactions_are_ineligible(self):
        """Terminal reactions are a subset of ineligible reactions."""
        assert TERMINAL_REACTIONS <= INELIGIBLE_REACTIONS
