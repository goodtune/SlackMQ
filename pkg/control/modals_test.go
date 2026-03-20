package control_test

import (
	"testing"

	"github.com/garysassano/slackmq/pkg/control"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

func TestBuildSubscribeModal(t *testing.T) {
	modal := control.BuildSubscribeModal()

	if modal.Type != slack.VTModal {
		t.Fatalf("expected modal type, got %q", modal.Type)
	}
	if modal.Title == nil || modal.Title.Text != "Subscribe" {
		t.Fatalf("expected title 'Subscribe', got %v", modal.Title)
	}
	if modal.CallbackID != control.CallbackSubscribe {
		t.Fatalf("expected callback ID %q, got %q", control.CallbackSubscribe, modal.CallbackID)
	}
	if modal.Submit == nil || modal.Submit.Text != "Subscribe" {
		t.Fatalf("expected submit 'Subscribe', got %v", modal.Submit)
	}
	if modal.Close == nil || modal.Close.Text != "Cancel" {
		t.Fatalf("expected close 'Cancel', got %v", modal.Close)
	}

	// Should have blocks: section + topic picker + queue picker + dlq picker
	if len(modal.Blocks.BlockSet) < 4 {
		t.Fatalf("expected at least 4 blocks, got %d", len(modal.Blocks.BlockSet))
	}

	// Verify input blocks exist
	inputCount := 0
	for _, b := range modal.Blocks.BlockSet {
		if _, ok := b.(*slack.InputBlock); ok {
			inputCount++
		}
	}
	if inputCount != 3 {
		t.Fatalf("expected 3 input blocks, got %d", inputCount)
	}
}

func TestBuildUnsubscribeModal_WithSubscriptions(t *testing.T) {
	subs := []state.Subscription{
		{TopicID: "C001", QueueID: "C002", QueueName: "billing"},
		{TopicID: "C001", QueueID: "C003", QueueName: "analytics"},
	}

	modal := control.BuildUnsubscribeModal(subs)

	if modal.Type != slack.VTModal {
		t.Fatalf("expected modal type, got %q", modal.Type)
	}
	if modal.CallbackID != control.CallbackUnsubscribe {
		t.Fatalf("expected callback ID %q, got %q", control.CallbackUnsubscribe, modal.CallbackID)
	}

	// Should have: warning section + select input
	hasInput := false
	for _, b := range modal.Blocks.BlockSet {
		if _, ok := b.(*slack.InputBlock); ok {
			hasInput = true
		}
	}
	if !hasInput {
		t.Fatal("expected an input block for subscription selection")
	}
}

func TestBuildUnsubscribeModal_Empty(t *testing.T) {
	modal := control.BuildUnsubscribeModal(nil)

	if modal.Type != slack.VTModal {
		t.Fatalf("expected modal type, got %q", modal.Type)
	}

	// Should show "no active subscriptions" section instead of input
	hasInput := false
	for _, b := range modal.Blocks.BlockSet {
		if _, ok := b.(*slack.InputBlock); ok {
			hasInput = true
		}
	}
	if hasInput {
		t.Fatal("expected no input block when there are no subscriptions")
	}
}

func TestBuildInspectModal(t *testing.T) {
	modal := control.BuildInspectModal("")

	if modal.CallbackID != control.CallbackInspect {
		t.Fatalf("expected callback ID %q, got %q", control.CallbackInspect, modal.CallbackID)
	}
	if modal.Title.Text != "Inspect Channel" {
		t.Fatalf("expected title 'Inspect Channel', got %q", modal.Title.Text)
	}

	// Should have section + input
	if len(modal.Blocks.BlockSet) < 2 {
		t.Fatalf("expected at least 2 blocks, got %d", len(modal.Blocks.BlockSet))
	}
}

func TestBuildInspectModal_Preselected(t *testing.T) {
	modal := control.BuildInspectModal("C001")

	// Find the input block and check the element has preselected value
	for _, b := range modal.Blocks.BlockSet {
		if ib, ok := b.(*slack.InputBlock); ok {
			if sel, ok := ib.Element.(*slack.SelectBlockElement); ok {
				if sel.InitialConversation != "C001" {
					t.Fatalf("expected preselected channel C001, got %q", sel.InitialConversation)
				}
				return
			}
		}
	}
	t.Fatal("expected to find a SelectBlockElement with initial conversation")
}

func TestBuildReplayModal(t *testing.T) {
	modal := control.BuildReplayModal("", "")

	if modal.CallbackID != control.CallbackReplay {
		t.Fatalf("expected callback ID %q, got %q", control.CallbackReplay, modal.CallbackID)
	}
	if modal.Title.Text != "Replay Messages" {
		t.Fatalf("expected title 'Replay Messages', got %q", modal.Title.Text)
	}

	// Should have: section + topic + queue + from_date + from_time + to_date + to_time = 7 blocks
	inputCount := 0
	for _, b := range modal.Blocks.BlockSet {
		if _, ok := b.(*slack.InputBlock); ok {
			inputCount++
		}
	}
	if inputCount != 6 {
		t.Fatalf("expected 6 input blocks (topic, queue, from_date, from_time, to_date, to_time), got %d", inputCount)
	}
}

func TestBuildReplayModal_Preselected(t *testing.T) {
	modal := control.BuildReplayModal("CTOPIC", "CQUEUE")

	foundTopic := false
	foundQueue := false
	for _, b := range modal.Blocks.BlockSet {
		if ib, ok := b.(*slack.InputBlock); ok {
			if sel, ok := ib.Element.(*slack.SelectBlockElement); ok {
				if sel.InitialConversation == "CTOPIC" {
					foundTopic = true
				}
				if sel.InitialConversation == "CQUEUE" {
					foundQueue = true
				}
			}
		}
	}
	if !foundTopic {
		t.Fatal("expected topic preselected")
	}
	if !foundQueue {
		t.Fatal("expected queue preselected")
	}
}

func TestBuildPurgeDLQModal(t *testing.T) {
	modal := control.BuildPurgeDLQModal("billing-dlq")

	if modal.CallbackID != control.CallbackPurgeDLQ {
		t.Fatalf("expected callback ID %q, got %q", control.CallbackPurgeDLQ, modal.CallbackID)
	}
	if modal.Title.Text != "Purge DLQ" {
		t.Fatalf("expected title 'Purge DLQ', got %q", modal.Title.Text)
	}

	// Should have warning section + confirm input
	if len(modal.Blocks.BlockSet) != 2 {
		t.Fatalf("expected 2 blocks, got %d", len(modal.Blocks.BlockSet))
	}
}

func TestBuildPurgeDLQModal_NoChannelName(t *testing.T) {
	modal := control.BuildPurgeDLQModal("")

	// The warning text should be generic
	if len(modal.Blocks.BlockSet) < 1 {
		t.Fatal("expected at least 1 block")
	}
}

func TestModalSubmission_SubscribeOpensModal(t *testing.T) {
	env := newTestEnv(t)

	// Calling subscribe with no args should attempt to open a modal.
	// It will succeed because the fake server accepts views.open.
	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:      "subscribe",
		UserID:    "U001",
		TriggerID: "T001",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// When a modal is opened successfully, the response is nil (no ephemeral needed)
	if msg != nil {
		t.Fatalf("expected nil message when modal opens, got %q", msg.Text)
	}
}

func TestModalSubmission_UnsubscribeOpensModal(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:      "unsubscribe",
		UserID:    "U001",
		TriggerID: "T002",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg != nil {
		t.Fatalf("expected nil message when modal opens, got %q", msg.Text)
	}
}

func TestModalSubmission_InspectOpensModal(t *testing.T) {
	env := newTestEnv(t)

	msg, err := env.handler.HandleSlashCommand(slack.SlashCommand{
		Text:      "inspect",
		UserID:    "U001",
		TriggerID: "T003",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg != nil {
		t.Fatalf("expected nil message when modal opens, got %v", msg)
	}
}
