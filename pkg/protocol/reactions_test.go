package protocol

import "testing"

func TestConstants(t *testing.T) {
	// Verify the emoji codes match the spec.
	if ReactionDelivered != "package" {
		t.Errorf("ReactionDelivered = %q, want %q", ReactionDelivered, "package")
	}
	if ReactionClaimed != "eyes" {
		t.Errorf("ReactionClaimed = %q, want %q", ReactionClaimed, "eyes")
	}
	if ReactionLocked != "lock" {
		t.Errorf("ReactionLocked = %q, want %q", ReactionLocked, "lock")
	}
	if ReactionAcked != "+1" {
		t.Errorf("ReactionAcked = %q, want %q", ReactionAcked, "+1")
	}
	if ReactionNacked != "-1" {
		t.Errorf("ReactionNacked = %q, want %q", ReactionNacked, "-1")
	}
	if ReactionRedelivered != "arrows_counterclockwise" {
		t.Errorf("ReactionRedelivered = %q, want %q", ReactionRedelivered, "arrows_counterclockwise")
	}
	if ReactionDeadLettered != "skull" {
		t.Errorf("ReactionDeadLettered = %q, want %q", ReactionDeadLettered, "skull")
	}
}

func TestTerminalReactions(t *testing.T) {
	expected := map[string]bool{
		"+1":                       true,
		"-1":                       true,
		"skull":                    true,
		"arrows_counterclockwise":  true,
	}
	if len(TerminalReactions) != len(expected) {
		t.Fatalf("TerminalReactions has %d elements, want %d", len(TerminalReactions), len(expected))
	}
	for _, r := range TerminalReactions {
		if !expected[r] {
			t.Errorf("unexpected terminal reaction: %q", r)
		}
	}
}

func TestIneligibleReactions(t *testing.T) {
	expected := map[string]bool{
		"eyes":                     true,
		"lock":                     true,
		"+1":                       true,
		"-1":                       true,
		"skull":                    true,
		"arrows_counterclockwise":  true,
	}
	if len(IneligibleReactions) != len(expected) {
		t.Fatalf("IneligibleReactions has %d elements, want %d", len(IneligibleReactions), len(expected))
	}
	for _, r := range IneligibleReactions {
		if !expected[r] {
			t.Errorf("unexpected ineligible reaction: %q", r)
		}
	}
}

func TestIsTerminal(t *testing.T) {
	tests := []struct {
		reaction string
		want     bool
	}{
		{ReactionAcked, true},
		{ReactionNacked, true},
		{ReactionDeadLettered, true},
		{ReactionRedelivered, true},
		{ReactionDelivered, false},
		{ReactionClaimed, false},
		{ReactionLocked, false},
		{"random_emoji", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.reaction, func(t *testing.T) {
			got := IsTerminal(tt.reaction)
			if got != tt.want {
				t.Errorf("IsTerminal(%q) = %v, want %v", tt.reaction, got, tt.want)
			}
		})
	}
}

func TestIsEligible(t *testing.T) {
	tests := []struct {
		name      string
		reactions []string
		want      bool
	}{
		{
			name:      "delivered only - eligible",
			reactions: []string{"package"},
			want:      true,
		},
		{
			name:      "delivered with unrelated reactions - eligible",
			reactions: []string{"package", "heart", "tada"},
			want:      true,
		},
		{
			name:      "no reactions - not eligible",
			reactions: []string{},
			want:      false,
		},
		{
			name:      "nil reactions - not eligible",
			reactions: nil,
			want:      false,
		},
		{
			name:      "no delivered reaction - not eligible",
			reactions: []string{"heart", "thumbsup"},
			want:      false,
		},
		{
			name:      "delivered and claimed - not eligible",
			reactions: []string{"package", "eyes"},
			want:      false,
		},
		{
			name:      "delivered and locked - not eligible",
			reactions: []string{"package", "lock"},
			want:      false,
		},
		{
			name:      "delivered and acked - not eligible",
			reactions: []string{"package", "+1"},
			want:      false,
		},
		{
			name:      "delivered and nacked - not eligible",
			reactions: []string{"package", "-1"},
			want:      false,
		},
		{
			name:      "delivered and dead-lettered - not eligible",
			reactions: []string{"package", "skull"},
			want:      false,
		},
		{
			name:      "delivered and redelivered - not eligible",
			reactions: []string{"package", "arrows_counterclockwise"},
			want:      false,
		},
		{
			name:      "claimed without delivered - not eligible",
			reactions: []string{"eyes"},
			want:      false,
		},
		{
			name:      "ineligible before delivered in list",
			reactions: []string{"eyes", "package"},
			want:      false,
		},
		{
			name:      "multiple ineligible reactions",
			reactions: []string{"package", "eyes", "lock", "+1"},
			want:      false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsEligible(tt.reactions)
			if got != tt.want {
				t.Errorf("IsEligible(%v) = %v, want %v", tt.reactions, got, tt.want)
			}
		})
	}
}
