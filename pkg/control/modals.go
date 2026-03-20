package control

import (
	"fmt"

	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// Callback IDs for modal submissions.
const (
	CallbackSubscribe   = "smq_subscribe"
	CallbackUnsubscribe = "smq_unsubscribe"
	CallbackReplay      = "smq_replay"
	CallbackPurgeDLQ    = "smq_purge_dlq"
	CallbackInspect     = "smq_inspect"
)

// Block IDs for modal form elements.
const (
	BlockTopicPicker   = "topic_picker"
	BlockQueuePicker   = "queue_picker"
	BlockDLQPicker     = "dlq_picker"
	BlockSubSelect     = "sub_select"
	BlockConfirmCheck  = "confirm_check"
	BlockChannelPicker = "channel_picker"
	BlockFromDate      = "from_date"
	BlockFromTime      = "from_time"
	BlockToDate        = "to_date"
	BlockToTime        = "to_time"
	BlockConfirmName   = "confirm_name"
)

// Action IDs for modal form elements.
const (
	ActionTopicSelect   = "topic_select_action"
	ActionQueueSelect   = "queue_select_action"
	ActionDLQSelect     = "dlq_select_action"
	ActionSubSelect     = "sub_select_action"
	ActionConfirmCheck  = "confirm_check_action"
	ActionChannelSelect = "channel_select_action"
	ActionFromDate      = "from_date_action"
	ActionFromTime      = "from_time_action"
	ActionToDate        = "to_date_action"
	ActionToTime        = "to_time_action"
	ActionConfirmName   = "confirm_name_action"
)

// newConversationSelect creates a conversations_select element with standard filters.
func newConversationSelect(actionID string) *slack.SelectBlockElement {
	return &slack.SelectBlockElement{
		Type:     slack.OptTypeConversations,
		ActionID: actionID,
		Filter: &slack.SelectBlockElementFilter{
			Include:                       []string{"public"},
			ExcludeExternalSharedChannels: true,
			ExcludeBotUsers:               true,
		},
	}
}

// BuildSubscribeModal builds the subscribe modal view.
func BuildSubscribeModal() slack.ModalViewRequest {
	topicSelect := newConversationSelect(ActionTopicSelect)
	topicPicker := slack.NewInputBlock(
		BlockTopicPicker,
		slack.NewTextBlockObject(slack.PlainTextType, "Topic Channel", false, false),
		slack.NewTextBlockObject(slack.PlainTextType, "Select the topic to subscribe to", false, false),
		topicSelect,
	)

	queueSelect := newConversationSelect(ActionQueueSelect)
	queuePicker := slack.NewInputBlock(
		BlockQueuePicker,
		slack.NewTextBlockObject(slack.PlainTextType, "Queue Channel", false, false),
		slack.NewTextBlockObject(slack.PlainTextType, "Select the queue channel to receive messages", false, false),
		queueSelect,
	)

	dlqSelect := newConversationSelect(ActionDLQSelect)
	dlqPicker := slack.NewInputBlock(
		BlockDLQPicker,
		slack.NewTextBlockObject(slack.PlainTextType, "DLQ Channel (optional)", false, false),
		slack.NewTextBlockObject(slack.PlainTextType, "Optional dead-letter queue for failed messages", false, false),
		dlqSelect,
	)
	dlqPicker.Optional = true

	return slack.ModalViewRequest{
		Type:       slack.VTModal,
		CallbackID: CallbackSubscribe,
		Title:      slack.NewTextBlockObject(slack.PlainTextType, "Subscribe", false, false),
		Submit:     slack.NewTextBlockObject(slack.PlainTextType, "Subscribe", false, false),
		Close:      slack.NewTextBlockObject(slack.PlainTextType, "Cancel", false, false),
		Blocks: slack.Blocks{
			BlockSet: []slack.Block{
				slack.NewSectionBlock(
					slack.NewTextBlockObject(slack.MarkdownType, "Create a new subscription to fan out messages from a topic to a queue.", false, false),
					nil, nil,
				),
				topicPicker,
				queuePicker,
				dlqPicker,
			},
		},
	}
}

// BuildUnsubscribeModal builds the unsubscribe modal with existing subscriptions.
func BuildUnsubscribeModal(subs []state.Subscription) slack.ModalViewRequest {
	var options []*slack.OptionBlockObject
	for _, s := range subs {
		label := fmt.Sprintf("#%s -> #%s", s.QueueName, s.TopicID)
		value := fmt.Sprintf("%s:%s", s.TopicID, s.QueueID)
		options = append(options, slack.NewOptionBlockObject(
			value,
			slack.NewTextBlockObject(slack.PlainTextType, label, false, false),
			nil,
		))
	}

	blocks := []slack.Block{
		slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, ":warning: *Remove a subscription*\nThis will stop message delivery from the topic to the queue.", false, false),
			nil, nil,
		),
	}

	if len(options) > 0 {
		subSelect := slack.NewInputBlock(
			BlockSubSelect,
			slack.NewTextBlockObject(slack.PlainTextType, "Subscription", false, false),
			slack.NewTextBlockObject(slack.PlainTextType, "Select the subscription to remove", false, false),
			slack.NewOptionsSelectBlockElement(
				slack.OptTypeStatic,
				slack.NewTextBlockObject(slack.PlainTextType, "Choose a subscription...", false, false),
				ActionSubSelect,
				options...,
			),
		)
		blocks = append(blocks, subSelect)
	} else {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, "_No active subscriptions._", false, false),
			nil, nil,
		))
	}

	return slack.ModalViewRequest{
		Type:       slack.VTModal,
		CallbackID: CallbackUnsubscribe,
		Title:      slack.NewTextBlockObject(slack.PlainTextType, "Unsubscribe", false, false),
		Submit:     slack.NewTextBlockObject(slack.PlainTextType, "Remove", false, false),
		Close:      slack.NewTextBlockObject(slack.PlainTextType, "Cancel", false, false),
		Blocks:     slack.Blocks{BlockSet: blocks},
	}
}

// BuildInspectModal builds the inspect modal view.
func BuildInspectModal(preselectedChannel string) slack.ModalViewRequest {
	channelPicker := newConversationSelect(ActionChannelSelect)
	if preselectedChannel != "" {
		channelPicker.InitialConversation = preselectedChannel
	}

	pickerBlock := slack.NewInputBlock(
		BlockChannelPicker,
		slack.NewTextBlockObject(slack.PlainTextType, "Channel", false, false),
		slack.NewTextBlockObject(slack.PlainTextType, "Select a channel to inspect", false, false),
		channelPicker,
	)

	return slack.ModalViewRequest{
		Type:       slack.VTModal,
		CallbackID: CallbackInspect,
		Title:      slack.NewTextBlockObject(slack.PlainTextType, "Inspect Channel", false, false),
		Submit:     slack.NewTextBlockObject(slack.PlainTextType, "Inspect", false, false),
		Close:      slack.NewTextBlockObject(slack.PlainTextType, "Cancel", false, false),
		Blocks: slack.Blocks{
			BlockSet: []slack.Block{
				slack.NewSectionBlock(
					slack.NewTextBlockObject(slack.MarkdownType, "View detailed stats and configuration for a SlackMQ channel.", false, false),
					nil, nil,
				),
				pickerBlock,
			},
		},
	}
}

// BuildReplayModal builds the replay modal view.
func BuildReplayModal(topicID, queueID string) slack.ModalViewRequest {
	topicPicker := newConversationSelect(ActionTopicSelect)
	if topicID != "" {
		topicPicker.InitialConversation = topicID
	}

	queuePicker := newConversationSelect(ActionQueueSelect)
	if queueID != "" {
		queuePicker.InitialConversation = queueID
	}

	fromDatePicker := slack.NewDatePickerBlockElement(ActionFromDate)
	toDatePicker := slack.NewDatePickerBlockElement(ActionToDate)
	fromTimePicker := slack.NewTimePickerBlockElement(ActionFromTime)
	toTimePicker := slack.NewTimePickerBlockElement(ActionToTime)

	return slack.ModalViewRequest{
		Type:       slack.VTModal,
		CallbackID: CallbackReplay,
		Title:      slack.NewTextBlockObject(slack.PlainTextType, "Replay Messages", false, false),
		Submit:     slack.NewTextBlockObject(slack.PlainTextType, "Replay", false, false),
		Close:      slack.NewTextBlockObject(slack.PlainTextType, "Cancel", false, false),
		Blocks: slack.Blocks{
			BlockSet: []slack.Block{
				slack.NewSectionBlock(
					slack.NewTextBlockObject(slack.MarkdownType, ":arrows_counterclockwise: *Replay messages from a topic to a queue*\nSelect a time range to replay messages.", false, false),
					nil, nil,
				),
				slack.NewInputBlock(
					BlockTopicPicker,
					slack.NewTextBlockObject(slack.PlainTextType, "Source Topic", false, false),
					nil,
					topicPicker,
				),
				slack.NewInputBlock(
					BlockQueuePicker,
					slack.NewTextBlockObject(slack.PlainTextType, "Target Queue", false, false),
					nil,
					queuePicker,
				),
				slack.NewInputBlock(
					BlockFromDate,
					slack.NewTextBlockObject(slack.PlainTextType, "From Date", false, false),
					nil,
					fromDatePicker,
				),
				slack.NewInputBlock(
					BlockFromTime,
					slack.NewTextBlockObject(slack.PlainTextType, "From Time", false, false),
					nil,
					fromTimePicker,
				),
				slack.NewInputBlock(
					BlockToDate,
					slack.NewTextBlockObject(slack.PlainTextType, "To Date", false, false),
					nil,
					toDatePicker,
				),
				slack.NewInputBlock(
					BlockToTime,
					slack.NewTextBlockObject(slack.PlainTextType, "To Time", false, false),
					nil,
					toTimePicker,
				),
			},
		},
	}
}

// BuildPurgeDLQModal builds the purge DLQ confirmation modal.
func BuildPurgeDLQModal(channelName string) slack.ModalViewRequest {
	warningText := ":warning: *This will permanently delete all messages from the DLQ channel.*\n\nThis action cannot be undone."
	if channelName != "" {
		warningText = fmt.Sprintf(":warning: *This will permanently delete all messages from #%s.*\n\nThis action cannot be undone.", channelName)
	}

	confirmInput := slack.NewPlainTextInputBlockElement(
		slack.NewTextBlockObject(slack.PlainTextType, "Type the channel name to confirm", false, false),
		ActionConfirmName,
	)

	return slack.ModalViewRequest{
		Type:       slack.VTModal,
		CallbackID: CallbackPurgeDLQ,
		Title:      slack.NewTextBlockObject(slack.PlainTextType, "Purge DLQ", false, false),
		Submit:     slack.NewTextBlockObject(slack.PlainTextType, "Purge", false, false),
		Close:      slack.NewTextBlockObject(slack.PlainTextType, "Cancel", false, false),
		Blocks: slack.Blocks{
			BlockSet: []slack.Block{
				slack.NewSectionBlock(
					slack.NewTextBlockObject(slack.MarkdownType, warningText, false, false),
					nil, nil,
				),
				slack.NewInputBlock(
					BlockConfirmName,
					slack.NewTextBlockObject(slack.PlainTextType, "Channel Name Confirmation", false, false),
					slack.NewTextBlockObject(slack.PlainTextType, "Type the channel name to confirm", false, false),
					confirmInput,
				),
			},
		},
	}
}
