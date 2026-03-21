package slackutil

import "testing"

func TestParseChannelRef_Valid(t *testing.T) {
	ref := ParseChannelRef("<#C0123ABCD|deployments>")
	if ref == nil {
		t.Fatal("expected non-nil ChannelRef")
	}
	if ref.ID != "C0123ABCD" {
		t.Errorf("ID = %q, want %q", ref.ID, "C0123ABCD")
	}
	if ref.Name != "deployments" {
		t.Errorf("Name = %q, want %q", ref.Name, "deployments")
	}
}

func TestParseChannelRef_ValidWithHyphens(t *testing.T) {
	ref := ParseChannelRef("<#C99ZZAABB|order-events>")
	if ref == nil {
		t.Fatal("expected non-nil ChannelRef")
	}
	if ref.ID != "C99ZZAABB" {
		t.Errorf("ID = %q, want %q", ref.ID, "C99ZZAABB")
	}
	if ref.Name != "order-events" {
		t.Errorf("Name = %q, want %q", ref.Name, "order-events")
	}
}

func TestParseChannelRef_InvalidFormats(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty string", ""},
		{"plain text", "deployments"},
		{"missing angle brackets", "#C0123ABCD|deployments"},
		{"missing hash", "<C0123ABCD|deployments>"},
		{"missing pipe", "<#C0123ABCD>"},
		{"missing channel ID", "<#|deployments>"},
		{"lowercase channel ID", "<#c0123abcd|deployments>"},
		{"no C prefix on ID", "<#X0123ABCD|deployments>"},
		{"user mention", "<@U0123ABCD>"},
		{"URL", "<https://example.com>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ref := ParseChannelRef(tt.input)
			if ref != nil {
				t.Errorf("ParseChannelRef(%q) = %+v, want nil", tt.input, ref)
			}
		})
	}
}

func TestParseChannelRef_EmbeddedInText(t *testing.T) {
	// ParseChannelRef should find a channel ref embedded in surrounding text.
	ref := ParseChannelRef("subscribe <#C0123ABCD|deployments> to queue")
	if ref == nil {
		t.Fatal("expected non-nil ChannelRef")
	}
	if ref.ID != "C0123ABCD" {
		t.Errorf("ID = %q, want %q", ref.ID, "C0123ABCD")
	}
}

func TestParseAllChannelRefs_Multiple(t *testing.T) {
	input := "subscribe <#C001ABC|order-events> to <#C002DEF|billing>"
	refs := ParseAllChannelRefs(input)
	if len(refs) != 2 {
		t.Fatalf("got %d refs, want 2", len(refs))
	}
	if refs[0].ID != "C001ABC" {
		t.Errorf("refs[0].ID = %q, want %q", refs[0].ID, "C001ABC")
	}
	if refs[0].Name != "order-events" {
		t.Errorf("refs[0].Name = %q, want %q", refs[0].Name, "order-events")
	}
	if refs[1].ID != "C002DEF" {
		t.Errorf("refs[1].ID = %q, want %q", refs[1].ID, "C002DEF")
	}
	if refs[1].Name != "billing" {
		t.Errorf("refs[1].Name = %q, want %q", refs[1].Name, "billing")
	}
}

func TestParseAllChannelRefs_None(t *testing.T) {
	refs := ParseAllChannelRefs("no channel refs here")
	if refs != nil {
		t.Errorf("expected nil, got %+v", refs)
	}
}

func TestParseAllChannelRefs_Empty(t *testing.T) {
	refs := ParseAllChannelRefs("")
	if refs != nil {
		t.Errorf("expected nil, got %+v", refs)
	}
}

func TestParseAllChannelRefs_Single(t *testing.T) {
	refs := ParseAllChannelRefs("<#CABC123|general>")
	if len(refs) != 1 {
		t.Fatalf("got %d refs, want 1", len(refs))
	}
	if refs[0].ID != "CABC123" {
		t.Errorf("ID = %q, want %q", refs[0].ID, "CABC123")
	}
	if refs[0].Name != "general" {
		t.Errorf("Name = %q, want %q", refs[0].Name, "general")
	}
}

func TestParseAllChannelRefs_ThreeRefs(t *testing.T) {
	input := "<#C001|a> <#C002|b> <#C003|c>"
	refs := ParseAllChannelRefs(input)
	if len(refs) != 3 {
		t.Fatalf("got %d refs, want 3", len(refs))
	}
	for i, expected := range []struct{ id, name string }{
		{"C001", "a"},
		{"C002", "b"},
		{"C003", "c"},
	} {
		if refs[i].ID != expected.id {
			t.Errorf("refs[%d].ID = %q, want %q", i, refs[i].ID, expected.id)
		}
		if refs[i].Name != expected.name {
			t.Errorf("refs[%d].Name = %q, want %q", i, refs[i].Name, expected.name)
		}
	}
}

func TestParseChannelRef_NameWithSpecialChars(t *testing.T) {
	// Channel names can contain dots and underscores.
	ref := ParseChannelRef("<#C123ABC|dev.deploy_queue>")
	if ref == nil {
		t.Fatal("expected non-nil ChannelRef")
	}
	if ref.Name != "dev.deploy_queue" {
		t.Errorf("Name = %q, want %q", ref.Name, "dev.deploy_queue")
	}
}
