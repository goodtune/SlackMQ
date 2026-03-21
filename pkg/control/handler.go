package control

import (
	"context"
	"fmt"
	"strings"

	"github.com/garysassano/slackmq/internal/slackutil"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// Handler dispatches /smq slash commands and interaction callbacks for the
// SlackMQ control plane.
type Handler struct {
	client       *slack.Client
	bus          *broker.EventBus
	store        state.Store
	controlCh    string // control channel ID
	recentEvents *recentEventBuffer
}

// NewHandler creates a new control-plane Handler.
func NewHandler(client *slack.Client, bus *broker.EventBus, store state.Store, controlCh string) *Handler {
	h := &Handler{
		client:       client,
		bus:          bus,
		store:        store,
		controlCh:    controlCh,
		recentEvents: newRecentEventBuffer(50),
	}
	// Start a long-lived subscriber to accumulate recent events.
	if bus != nil {
		go h.recentEvents.run(bus)
	}
	return h
}

// HandleSlashCommand dispatches /smq subcommands.
// command.Text contains the subcommand and arguments (e.g., "topic #deployments").
func (h *Handler) HandleSlashCommand(command slack.SlashCommand) (*slack.Msg, error) {
	text := strings.TrimSpace(command.Text)
	if text == "" {
		return h.helpResponse(), nil
	}

	parts := strings.Fields(text)
	subcommand := strings.ToLower(parts[0])
	args := ""
	if len(parts) > 1 {
		args = strings.TrimSpace(text[len(parts[0]):])
	}

	switch subcommand {
	case "topic":
		return h.handleTopic(command, args)
	case "untopic":
		return h.handleUntopic(command, args)
	case "subscribe":
		return h.handleSubscribe(command, args)
	case "unsubscribe":
		return h.handleUnsubscribe(command, args)
	case "dlq":
		return h.handleDLQ(command, args)
	case "inspect":
		return h.handleInspect(command, args)
	case "replay":
		return h.handleReplay(command, args)
	case "purge-dlq":
		return h.handlePurgeDLQ(command, args)
	case "pause":
		return h.handlePause(command, args)
	case "resume":
		return h.handleResume(command, args)
	case "topology":
		return h.handleTopology(command)
	case "status":
		return h.handleStatus(command)
	case "help":
		return h.helpResponse(), nil
	default:
		return h.helpResponse(), nil
	}
}

// handleTopic registers a channel as a topic.
func (h *Handler) handleTopic(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) == 0 {
		return ephemeral("Usage: `/smq topic #channel`\nPlease provide a channel reference."), nil
	}
	ref := refs[0]
	return h.topicRegister(context.Background(), ref, command.UserID)
}

// handleUntopic unregisters a topic.
func (h *Handler) handleUntopic(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) == 0 {
		return ephemeral("Usage: `/smq untopic #channel`\nPlease provide a channel reference."), nil
	}
	ref := refs[0]
	return h.topicUnregister(context.Background(), ref, command.UserID)
}

// handleSubscribe either opens a modal (no args) or creates a subscription.
func (h *Handler) handleSubscribe(command slack.SlashCommand, args string) (*slack.Msg, error) {
	if args == "" {
		modal := BuildSubscribeModal()
		_, err := h.client.OpenView(command.TriggerID, modal)
		if err != nil {
			return ephemeral(fmt.Sprintf("Failed to open subscribe modal: %v", err)), nil
		}
		return nil, nil
	}

	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) < 2 {
		return ephemeral("Usage: `/smq subscribe #queue to #topic`\nPlease provide both a queue and topic channel."), nil
	}

	// Parse: #queue to #topic
	queueRef := refs[0]
	topicRef := refs[1]
	return h.subscriptionCreate(context.Background(), topicRef, queueRef, command.UserID)
}

// handleUnsubscribe either opens a modal (no args) or removes a subscription.
func (h *Handler) handleUnsubscribe(command slack.SlashCommand, args string) (*slack.Msg, error) {
	if args == "" {
		subs, err := h.store.ListSubscriptions(context.Background())
		if err != nil {
			return ephemeral(fmt.Sprintf("Failed to list subscriptions: %v", err)), nil
		}
		modal := BuildUnsubscribeModal(subs)
		_, err = h.client.OpenView(command.TriggerID, modal)
		if err != nil {
			return ephemeral(fmt.Sprintf("Failed to open unsubscribe modal: %v", err)), nil
		}
		return nil, nil
	}

	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) < 2 {
		return ephemeral("Usage: `/smq unsubscribe #queue from #topic`\nPlease provide both a queue and topic channel."), nil
	}

	queueRef := refs[0]
	topicRef := refs[1]
	return h.subscriptionRemove(context.Background(), topicRef, queueRef, command.UserID)
}

// handleDLQ sets a DLQ channel for a queue.
func (h *Handler) handleDLQ(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) < 2 {
		return ephemeral("Usage: `/smq dlq #dlq-channel for #queue`\nPlease provide both a DLQ channel and queue channel."), nil
	}

	dlqRef := refs[0]
	queueRef := refs[1]
	return h.dlqAssign(context.Background(), queueRef, dlqRef, command.UserID)
}

// handleInspect opens an inspect modal, optionally pre-selecting a channel.
func (h *Handler) handleInspect(command slack.SlashCommand, args string) (*slack.Msg, error) {
	var preselectedChannel string
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) > 0 {
		preselectedChannel = refs[0].ID
	}

	modal := BuildInspectModal(preselectedChannel)
	_, err := h.client.OpenView(command.TriggerID, modal)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to open inspect modal: %v", err)), nil
	}
	return nil, nil
}

// handleReplay opens a replay modal.
func (h *Handler) handleReplay(command slack.SlashCommand, args string) (*slack.Msg, error) {
	var topicID, queueID string
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) >= 2 {
		queueID = refs[0].ID
		topicID = refs[1].ID
	}

	modal := BuildReplayModal(topicID, queueID)
	_, err := h.client.OpenView(command.TriggerID, modal)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to open replay modal: %v", err)), nil
	}
	return nil, nil
}

// handlePurgeDLQ opens a purge confirmation modal.
func (h *Handler) handlePurgeDLQ(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	var channelName string
	if len(refs) > 0 {
		channelName = refs[0].Name
	}

	modal := BuildPurgeDLQModal(channelName)
	_, err := h.client.OpenView(command.TriggerID, modal)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to open purge-dlq modal: %v", err)), nil
	}
	return nil, nil
}

// handlePause pauses a subscription.
func (h *Handler) handlePause(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) == 0 {
		return ephemeral("Usage: `/smq pause #queue`\nPlease provide a queue channel."), nil
	}
	queueRef := refs[0]
	return h.pauseQueue(context.Background(), queueRef, command.UserID)
}

// handleResume resumes a subscription.
func (h *Handler) handleResume(command slack.SlashCommand, args string) (*slack.Msg, error) {
	refs := slackutil.ParseAllChannelRefs(args)
	if len(refs) == 0 {
		return ephemeral("Usage: `/smq resume #queue`\nPlease provide a queue channel."), nil
	}
	queueRef := refs[0]
	return h.resumeQueue(context.Background(), queueRef, command.UserID)
}

// handleTopology shows the topology graph.
func (h *Handler) handleTopology(command slack.SlashCommand) (*slack.Msg, error) {
	ctx := context.Background()
	blocks, err := h.buildTopologyBlocks(ctx)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to build topology: %v", err)), nil
	}
	return &slack.Msg{
		ResponseType: "ephemeral",
		Blocks:       slack.Blocks{BlockSet: blocks},
	}, nil
}

// handleStatus shows the status dashboard.
func (h *Handler) handleStatus(command slack.SlashCommand) (*slack.Msg, error) {
	ctx := context.Background()
	blocks, err := h.BuildDashboardBlocks(ctx)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to build status: %v", err)), nil
	}
	return &slack.Msg{
		ResponseType: "ephemeral",
		Blocks:       slack.Blocks{BlockSet: blocks},
	}, nil
}

// helpResponse returns the help text for the /smq command.
func (h *Handler) helpResponse() *slack.Msg {
	helpText := "*SlackMQ Commands*\n\n" +
		"`/smq topic #channel` — Register channel as a topic\n" +
		"`/smq untopic #channel` — Unregister a topic\n" +
		"`/smq subscribe #queue to #topic` — Subscribe a queue to a topic\n" +
		"`/smq subscribe` — Open subscribe modal\n" +
		"`/smq unsubscribe #queue from #topic` — Remove a subscription\n" +
		"`/smq unsubscribe` — Open unsubscribe modal\n" +
		"`/smq dlq #dlq-channel for #queue` — Set DLQ for a queue\n" +
		"`/smq inspect #channel` — Inspect a channel\n" +
		"`/smq inspect` — Open inspect modal\n" +
		"`/smq replay #queue from #topic` — Open replay modal\n" +
		"`/smq purge-dlq #channel` — Purge a DLQ channel\n" +
		"`/smq pause #queue` — Pause a queue subscription\n" +
		"`/smq resume #queue` — Resume a queue subscription\n" +
		"`/smq topology` — Show topology graph\n" +
		"`/smq status` — Show status dashboard\n" +
		"`/smq help` — Show this help message"

	return ephemeral(helpText)
}

// ephemeral returns an ephemeral Slack message.
func ephemeral(text string) *slack.Msg {
	return &slack.Msg{
		ResponseType:    "ephemeral",
		ReplaceOriginal: false,
		Text:            text,
	}
}
