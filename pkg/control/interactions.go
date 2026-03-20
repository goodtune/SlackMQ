package control

import (
	"context"
	"fmt"
	"strings"

	"github.com/garysassano/slackmq/internal/slackutil"
	"github.com/slack-go/slack"
)

// Button action IDs used in dashboards and notifications.
const (
	ActionViewQueues     = "smq_view_queues"
	ActionViewDLQs       = "smq_view_dlqs"
	ActionRefresh        = "smq_refresh"
	ActionShowTopology   = "smq_show_topology"
	ActionRetryNow       = "smq_retry_now"
	ActionExtendTimeout  = "smq_extend_timeout"
	ActionForceRedeliver = "smq_force_redeliver"
	ActionInspect        = "smq_inspect"
	ActionPause          = "smq_pause"
	ActionReplay         = "smq_replay"
	ActionViewDLQ        = "smq_view_dlq"
)

// HandleInteraction handles button clicks and modal submissions.
func (h *Handler) HandleInteraction(callback slack.InteractionCallback) error {
	switch callback.Type {
	case slack.InteractionTypeViewSubmission:
		return h.handleViewSubmission(callback)
	case slack.InteractionTypeBlockActions:
		return h.handleBlockActions(callback)
	default:
		return nil
	}
}

// handleViewSubmission processes modal form submissions.
func (h *Handler) handleViewSubmission(callback slack.InteractionCallback) error {
	switch callback.View.CallbackID {
	case CallbackSubscribe:
		return h.handleSubscribeSubmission(callback)
	case CallbackUnsubscribe:
		return h.handleUnsubscribeSubmission(callback)
	case CallbackReplay:
		return h.handleReplaySubmission(callback)
	case CallbackPurgeDLQ:
		return h.handlePurgeDLQSubmission(callback)
	default:
		return nil
	}
}

// handleSubscribeSubmission processes the subscribe modal submission.
func (h *Handler) handleSubscribeSubmission(callback slack.InteractionCallback) error {
	values := callback.View.State.Values

	topicID := values[BlockTopicPicker][ActionTopicSelect].SelectedConversation
	queueID := values[BlockQueuePicker][ActionQueueSelect].SelectedConversation

	if topicID == "" || queueID == "" {
		return fmt.Errorf("topic and queue channels are required")
	}

	// Get channel info for names
	topicInfo, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: topicID})
	if err != nil {
		return fmt.Errorf("failed to get topic info: %w", err)
	}
	queueInfo, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: queueID})
	if err != nil {
		return fmt.Errorf("failed to get queue info: %w", err)
	}

	topicRef := slackutil.ChannelRef{ID: topicID, Name: topicInfo.Name}
	queueRef := slackutil.ChannelRef{ID: queueID, Name: queueInfo.Name}

	msg, err := h.subscriptionCreate(context.Background(), topicRef, queueRef, callback.User.ID)
	if err != nil {
		return err
	}

	// Handle optional DLQ
	if dlqID, ok := values[BlockDLQPicker]; ok {
		if dlqSel := dlqID[ActionDLQSelect].SelectedConversation; dlqSel != "" {
			dlqInfo, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: dlqSel})
			if err == nil {
				dlqRef := slackutil.ChannelRef{ID: dlqSel, Name: dlqInfo.Name}
				h.dlqAssign(context.Background(), queueRef, dlqRef, callback.User.ID)
			}
		}
	}

	// Post result as DM or ephemeral
	if msg != nil && msg.Text != "" {
		h.client.PostEphemeral(callback.User.ID, callback.User.ID,
			slack.MsgOptionText(msg.Text, false))
	}

	return nil
}

// handleUnsubscribeSubmission processes the unsubscribe modal submission.
func (h *Handler) handleUnsubscribeSubmission(callback slack.InteractionCallback) error {
	values := callback.View.State.Values

	subValue := values[BlockSubSelect][ActionSubSelect].SelectedOption.Value
	if subValue == "" {
		return fmt.Errorf("no subscription selected")
	}

	// Parse "topicID:queueID"
	parts := strings.SplitN(subValue, ":", 2)
	if len(parts) != 2 {
		return fmt.Errorf("invalid subscription value: %s", subValue)
	}
	topicID := parts[0]
	queueID := parts[1]

	topicRef := slackutil.ChannelRef{ID: topicID, Name: topicID}
	queueRef := slackutil.ChannelRef{ID: queueID, Name: queueID}

	// Try to get actual names
	if info, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: topicID}); err == nil {
		topicRef.Name = info.Name
	}
	if info, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: queueID}); err == nil {
		queueRef.Name = info.Name
	}

	_, err := h.subscriptionRemove(context.Background(), topicRef, queueRef, callback.User.ID)
	return err
}

// handleReplaySubmission processes the replay modal submission.
func (h *Handler) handleReplaySubmission(callback slack.InteractionCallback) error {
	// Replay is a complex operation that would interact with conversations.history.
	// For now, we acknowledge the submission and post a confirmation.
	h.postControlMessage(fmt.Sprintf(":arrows_counterclockwise: *Replay requested* by <@%s>", callback.User.ID))
	return nil
}

// handlePurgeDLQSubmission processes the purge DLQ modal submission.
func (h *Handler) handlePurgeDLQSubmission(callback slack.InteractionCallback) error {
	h.postControlMessage(fmt.Sprintf(":wastebasket: *DLQ purge requested* by <@%s>", callback.User.ID))
	return nil
}

// handleBlockActions processes button clicks.
func (h *Handler) handleBlockActions(callback slack.InteractionCallback) error {
	for _, action := range callback.ActionCallback.BlockActions {
		switch action.ActionID {
		case ActionViewQueues:
			return h.handleViewQueuesAction(callback)
		case ActionViewDLQs:
			return h.handleViewDLQsAction(callback)
		case ActionRefresh:
			return h.handleRefreshAction(callback)
		case ActionShowTopology:
			return h.handleShowTopologyAction(callback)
		case ActionRetryNow:
			return h.handleRetryNowAction(callback, action.Value)
		case ActionExtendTimeout:
			return h.handleExtendTimeoutAction(callback, action.Value)
		case ActionForceRedeliver:
			return h.handleForceRedeliverAction(callback, action.Value)
		case ActionPause:
			return h.handlePauseAction(callback, action.Value)
		}
	}
	return nil
}

func (h *Handler) handleViewQueuesAction(callback slack.InteractionCallback) error {
	ctx := context.Background()
	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return err
	}

	var lines []string
	for _, s := range subs {
		status := "active"
		if s.Paused {
			status = "paused"
		}
		lines = append(lines, fmt.Sprintf("- <#%s|%s> (%s)", s.QueueID, s.QueueName, status))
	}

	text := "*Queue Channels:*\n"
	if len(lines) == 0 {
		text += "_No queues registered._"
	} else {
		text += strings.Join(lines, "\n")
	}

	h.client.PostEphemeral(callback.Channel.ID, callback.User.ID,
		slack.MsgOptionText(text, false))
	return nil
}

func (h *Handler) handleViewDLQsAction(callback slack.InteractionCallback) error {
	ctx := context.Background()
	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return err
	}

	var lines []string
	for _, s := range subs {
		if s.DLQID != "" {
			lines = append(lines, fmt.Sprintf("- <#%s|%s> (for <#%s|%s>)", s.DLQID, s.DLQName, s.QueueID, s.QueueName))
		}
	}

	text := "*DLQ Channels:*\n"
	if len(lines) == 0 {
		text += "_No DLQs configured._"
	} else {
		text += strings.Join(lines, "\n")
	}

	h.client.PostEphemeral(callback.Channel.ID, callback.User.ID,
		slack.MsgOptionText(text, false))
	return nil
}

func (h *Handler) handleRefreshAction(callback slack.InteractionCallback) error {
	ctx := context.Background()
	blocks, err := h.BuildDashboardBlocks(ctx)
	if err != nil {
		return err
	}

	h.client.PostEphemeral(callback.Channel.ID, callback.User.ID,
		slack.MsgOptionBlocks(blocks...))
	return nil
}

func (h *Handler) handleShowTopologyAction(callback slack.InteractionCallback) error {
	ctx := context.Background()
	blocks, err := h.buildTopologyBlocks(ctx)
	if err != nil {
		return err
	}

	h.client.PostEphemeral(callback.Channel.ID, callback.User.ID,
		slack.MsgOptionBlocks(blocks...))
	return nil
}

func (h *Handler) handleRetryNowAction(callback slack.InteractionCallback, value string) error {
	h.postControlMessage(fmt.Sprintf(":arrows_counterclockwise: *Retry requested* by <@%s> for %s", callback.User.ID, value))
	return nil
}

func (h *Handler) handleExtendTimeoutAction(callback slack.InteractionCallback, value string) error {
	h.postControlMessage(fmt.Sprintf(":hourglass: *Timeout extended* by <@%s> for %s", callback.User.ID, value))
	return nil
}

func (h *Handler) handleForceRedeliverAction(callback slack.InteractionCallback, value string) error {
	h.postControlMessage(fmt.Sprintf(":arrows_counterclockwise: *Force redeliver* by <@%s> for %s", callback.User.ID, value))
	return nil
}

func (h *Handler) handlePauseAction(callback slack.InteractionCallback, value string) error {
	ref := slackutil.ChannelRef{ID: value, Name: value}
	if info, err := h.client.GetConversationInfo(&slack.GetConversationInfoInput{ChannelID: value}); err == nil {
		ref.Name = info.Name
	}

	sub, _ := h.store.GetSubscriptionByQueue(context.Background(), value)
	if sub == nil {
		return nil
	}

	if sub.Paused {
		h.resumeQueue(context.Background(), ref, callback.User.ID)
	} else {
		h.pauseQueue(context.Background(), ref, callback.User.ID)
	}
	return nil
}
