package control

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/garysassano/slackmq/internal/slackutil"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/slack-go/slack"
)

// topicRegister adds a channel as a topic.
func (h *Handler) topicRegister(ctx context.Context, ref slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	// Check if already a topic
	existing, _ := h.store.GetTopic(ctx, ref.ID)
	if existing != nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is already registered as a topic.", ref.ID, ref.Name)), nil
	}

	// Join the channel
	_, _, _, err := h.client.JoinConversation(ref.ID)
	if err != nil {
		return ephemeral(fmt.Sprintf("Failed to join <#%s|%s>: %v", ref.ID, ref.Name, err)), nil
	}

	// Register topic in the store
	if err := h.store.AddTopic(ctx, ref.ID, ref.Name, userID); err != nil {
		return ephemeral(fmt.Sprintf("Failed to register topic: %v", err)), nil
	}

	// Update channel topic description
	topicDesc := fmt.Sprintf("\U0001F4E1 SlackMQ Topic \u2014 no subscribers yet")
	h.client.SetTopicOfConversation(ref.ID, topicDesc)

	// Post confirmation to control channel
	h.postControlMessage(fmt.Sprintf("\U0001F4E1 *Topic registered*: <#%s|%s> by <@%s>", ref.ID, ref.Name, userID))

	// Emit topology changed event
	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		TopicChannel: ref.ID,
		Detail:       map[string]any{"action": "topic_added", "by": userID},
	})

	return ephemeral(fmt.Sprintf("Registered <#%s|%s> as a topic.", ref.ID, ref.Name)), nil
}

// topicUnregister removes a channel as a topic.
func (h *Handler) topicUnregister(ctx context.Context, ref slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	existing, _ := h.store.GetTopic(ctx, ref.ID)
	if existing == nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not registered as a topic.", ref.ID, ref.Name)), nil
	}

	// Check for orphaned subscriptions
	subs, _ := h.store.GetSubscriptionsForTopic(ctx, ref.ID)

	if err := h.store.RemoveTopic(ctx, ref.ID); err != nil {
		return ephemeral(fmt.Sprintf("Failed to unregister topic: %v", err)), nil
	}

	// Post confirmation to control channel
	msg := fmt.Sprintf("\U0001F4E1 *Topic unregistered*: <#%s|%s> by <@%s>", ref.ID, ref.Name, userID)
	if len(subs) > 0 {
		var queueNames []string
		for _, s := range subs {
			queueNames = append(queueNames, fmt.Sprintf("<#%s|%s>", s.QueueID, s.QueueName))
		}
		msg += fmt.Sprintf("\n:warning: Orphaned subscriptions: %s", strings.Join(queueNames, ", "))
	}
	h.postControlMessage(msg)

	// Emit topology changed event
	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		TopicChannel: ref.ID,
		Detail:       map[string]any{"action": "topic_removed", "by": userID, "orphaned_queues": len(subs)},
	})

	warnText := fmt.Sprintf("Unregistered <#%s|%s> as a topic.", ref.ID, ref.Name)
	if len(subs) > 0 {
		warnText += fmt.Sprintf(" Warning: %d subscription(s) are now orphaned.", len(subs))
	}
	return ephemeral(warnText), nil
}

// subscriptionCreate adds a subscription from a topic to a queue.
func (h *Handler) subscriptionCreate(ctx context.Context, topicRef, queueRef slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	// Verify topic exists
	topic, _ := h.store.GetTopic(ctx, topicRef.ID)
	if topic == nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not a registered topic. Register it first with `/smq topic #%s`.", topicRef.ID, topicRef.Name, topicRef.Name)), nil
	}

	// Check for circular subscription (queue is also a topic subscribed to us)
	if h.detectCycle(ctx, topicRef.ID, queueRef.ID) {
		return ephemeral("Circular subscription detected. A queue cannot subscribe to a topic if it would create a cycle."), nil
	}

	// Join both channels
	h.client.JoinConversation(topicRef.ID)
	h.client.JoinConversation(queueRef.ID)

	// Create subscription
	if err := h.store.AddSubscription(ctx, topicRef.ID, queueRef.ID, queueRef.Name, userID); err != nil {
		if strings.Contains(err.Error(), "already exists") || strings.Contains(err.Error(), "UNIQUE") || strings.Contains(err.Error(), "unique") {
			return ephemeral(fmt.Sprintf("<#%s|%s> is already subscribed to <#%s|%s>.", queueRef.ID, queueRef.Name, topicRef.ID, topicRef.Name)), nil
		}
		return ephemeral(fmt.Sprintf("Failed to create subscription: %v", err)), nil
	}

	// Update channel topic descriptions
	h.updateTopicChannelDescription(ctx, topicRef.ID)
	h.updateQueueChannelDescription(ctx, queueRef.ID)

	// Post confirmation to control channel
	h.postControlMessage(fmt.Sprintf("\U0001F4E5 *Subscription created*: <#%s|%s> \u2192 <#%s|%s> by <@%s>",
		topicRef.ID, topicRef.Name, queueRef.ID, queueRef.Name, userID))

	// Emit topology changed event
	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		TopicChannel: topicRef.ID,
		QueueChannel: queueRef.ID,
		Detail:       map[string]any{"action": "subscribe", "by": userID},
	})

	return ephemeral(fmt.Sprintf("Subscribed <#%s|%s> to <#%s|%s>.", queueRef.ID, queueRef.Name, topicRef.ID, topicRef.Name)), nil
}

// subscriptionRemove removes a subscription.
func (h *Handler) subscriptionRemove(ctx context.Context, topicRef, queueRef slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	if err := h.store.RemoveSubscription(ctx, topicRef.ID, queueRef.ID); err != nil {
		return ephemeral(fmt.Sprintf("Failed to remove subscription: %v", err)), nil
	}

	// Update channel topic descriptions
	h.updateTopicChannelDescription(ctx, topicRef.ID)

	// Post confirmation to control channel
	h.postControlMessage(fmt.Sprintf("\u274C *Subscription removed*: <#%s|%s> \u2192 <#%s|%s> by <@%s>",
		topicRef.ID, topicRef.Name, queueRef.ID, queueRef.Name, userID))

	// Emit topology changed event
	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		TopicChannel: topicRef.ID,
		QueueChannel: queueRef.ID,
		Detail:       map[string]any{"action": "unsubscribe", "by": userID},
	})

	return ephemeral(fmt.Sprintf("Unsubscribed <#%s|%s> from <#%s|%s>.", queueRef.ID, queueRef.Name, topicRef.ID, topicRef.Name)), nil
}

// dlqAssign sets a DLQ channel for a queue.
func (h *Handler) dlqAssign(ctx context.Context, queueRef, dlqRef slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	// Verify queue exists as a subscription
	sub, _ := h.store.GetSubscriptionByQueue(ctx, queueRef.ID)
	if sub == nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not a registered queue.", queueRef.ID, queueRef.Name)), nil
	}

	// Join DLQ channel
	h.client.JoinConversation(dlqRef.ID)

	// Set DLQ
	if err := h.store.SetDLQ(ctx, queueRef.ID, dlqRef.ID, dlqRef.Name); err != nil {
		return ephemeral(fmt.Sprintf("Failed to set DLQ: %v", err)), nil
	}

	// Update DLQ channel topic
	dlqDesc := fmt.Sprintf("\U0001F480 SlackMQ DLQ \u2014 failed messages from <#%s|%s> | use /smq purge-dlq to clear", queueRef.ID, queueRef.Name)
	h.client.SetTopicOfConversation(dlqRef.ID, dlqDesc)

	// Post confirmation to control channel
	h.postControlMessage(fmt.Sprintf("\U0001F480 *DLQ assigned*: <#%s|%s> for <#%s|%s> by <@%s>",
		dlqRef.ID, dlqRef.Name, queueRef.ID, queueRef.Name, userID))

	// Emit topology changed event
	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		QueueChannel: queueRef.ID,
		Detail:       map[string]any{"action": "dlq_assigned", "dlq": dlqRef.ID, "by": userID},
	})

	return ephemeral(fmt.Sprintf("Set <#%s|%s> as DLQ for <#%s|%s>.", dlqRef.ID, dlqRef.Name, queueRef.ID, queueRef.Name)), nil
}

// pauseQueue pauses a subscription.
func (h *Handler) pauseQueue(ctx context.Context, queueRef slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	sub, _ := h.store.GetSubscriptionByQueue(ctx, queueRef.ID)
	if sub == nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not a registered queue.", queueRef.ID, queueRef.Name)), nil
	}

	if sub.Paused {
		return ephemeral(fmt.Sprintf("<#%s|%s> is already paused.", queueRef.ID, queueRef.Name)), nil
	}

	if err := h.store.SetPaused(ctx, sub.TopicID, queueRef.ID, true); err != nil {
		return ephemeral(fmt.Sprintf("Failed to pause: %v", err)), nil
	}

	h.postControlMessage(fmt.Sprintf("\u23F8\uFE0F *Queue paused*: <#%s|%s> by <@%s>", queueRef.ID, queueRef.Name, userID))

	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		QueueChannel: queueRef.ID,
		Detail:       map[string]any{"action": "paused", "by": userID},
	})

	return ephemeral(fmt.Sprintf("Paused <#%s|%s>.", queueRef.ID, queueRef.Name)), nil
}

// resumeQueue resumes a subscription.
func (h *Handler) resumeQueue(ctx context.Context, queueRef slackutil.ChannelRef, userID string) (*slack.Msg, error) {
	sub, _ := h.store.GetSubscriptionByQueue(ctx, queueRef.ID)
	if sub == nil {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not a registered queue.", queueRef.ID, queueRef.Name)), nil
	}

	if !sub.Paused {
		return ephemeral(fmt.Sprintf("<#%s|%s> is not paused.", queueRef.ID, queueRef.Name)), nil
	}

	if err := h.store.SetPaused(ctx, sub.TopicID, queueRef.ID, false); err != nil {
		return ephemeral(fmt.Sprintf("Failed to resume: %v", err)), nil
	}

	h.postControlMessage(fmt.Sprintf("\u25B6\uFE0F *Queue resumed*: <#%s|%s> by <@%s>", queueRef.ID, queueRef.Name, userID))

	h.bus.Publish(broker.Event{
		Type:         broker.EventTopologyChanged,
		Timestamp:    time.Now().UTC(),
		QueueChannel: queueRef.ID,
		Detail:       map[string]any{"action": "resumed", "by": userID},
	})

	return ephemeral(fmt.Sprintf("Resumed <#%s|%s>.", queueRef.ID, queueRef.Name)), nil
}

// detectCycle checks if subscribing queueID to topicID would create a cycle.
// A cycle exists if queueID is itself a topic, and topicID is reachable from it
// by following subscription links.
func (h *Handler) detectCycle(ctx context.Context, topicID, queueID string) bool {
	// Quick check: is the queue also a topic?
	qTopic, _ := h.store.GetTopic(ctx, queueID)
	if qTopic == nil {
		return false // queue is not a topic, no cycle possible
	}

	// BFS from queueID (as a topic) to see if topicID is reachable.
	visited := map[string]bool{queueID: true}
	queue := []string{queueID}

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		subs, _ := h.store.GetSubscriptionsForTopic(ctx, current)
		for _, sub := range subs {
			if sub.QueueID == topicID {
				return true // cycle found
			}
			if !visited[sub.QueueID] {
				visited[sub.QueueID] = true
				// Only follow if queueID is also a topic
				if t, _ := h.store.GetTopic(ctx, sub.QueueID); t != nil {
					queue = append(queue, sub.QueueID)
				}
			}
		}
	}

	return false
}

// updateTopicChannelDescription updates the channel topic for a topic channel.
func (h *Handler) updateTopicChannelDescription(ctx context.Context, topicID string) {
	subs, _ := h.store.GetSubscriptionsForTopic(ctx, topicID)
	var desc string
	if len(subs) == 0 {
		desc = "\U0001F4E1 SlackMQ Topic \u2014 no subscribers yet"
	} else {
		var queueLinks []string
		for _, s := range subs {
			queueLinks = append(queueLinks, fmt.Sprintf("<#%s|%s>", s.QueueID, s.QueueName))
		}
		desc = fmt.Sprintf("\U0001F4E1 SlackMQ Topic \u2014 fanning out to %s", strings.Join(queueLinks, ", "))
	}
	h.client.SetTopicOfConversation(topicID, desc)
}

// updateQueueChannelDescription updates the channel topic for a queue channel.
func (h *Handler) updateQueueChannelDescription(ctx context.Context, queueID string) {
	sub, _ := h.store.GetSubscriptionByQueue(ctx, queueID)
	if sub == nil {
		return
	}
	topic, _ := h.store.GetTopic(ctx, sub.TopicID)
	topicName := sub.TopicID
	if topic != nil {
		topicName = fmt.Sprintf("<#%s|%s>", topic.ChannelID, topic.ChannelName)
	}
	desc := fmt.Sprintf("\U0001F4E5 SlackMQ Queue \u2014 subscribed to %s | \U0001F440 = claimed, \U0001F44D = done, \U0001F44E = failed", topicName)
	h.client.SetTopicOfConversation(queueID, desc)
}

// postControlMessage posts a message to the control channel.
func (h *Handler) postControlMessage(text string) {
	if h.controlCh == "" {
		return
	}
	h.client.PostMessage(h.controlCh, slack.MsgOptionText(text, false))
}

// buildTopologyBlocks builds Block Kit blocks showing the topology graph.
func (h *Handler) buildTopologyBlocks(ctx context.Context) ([]slack.Block, error) {
	topics, err := h.store.ListTopics(ctx)
	if err != nil {
		return nil, err
	}

	subs, err := h.store.ListSubscriptions(ctx)
	if err != nil {
		return nil, err
	}

	blocks := []slack.Block{
		slack.NewHeaderBlock(
			slack.NewTextBlockObject(slack.PlainTextType, "\U0001F5FA SlackMQ Topology", false, false),
		),
		slack.NewDividerBlock(),
	}

	if len(topics) == 0 {
		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType, "_No topics registered. Use `/smq topic #channel` to get started._", false, false),
			nil, nil,
		))
		return blocks, nil
	}

	// Build a map of topic -> subscriptions
	topicSubs := make(map[string][]state.Subscription)
	for _, s := range subs {
		topicSubs[s.TopicID] = append(topicSubs[s.TopicID], s)
	}

	for _, t := range topics {
		subList := topicSubs[t.ChannelID]
		var subText string
		if len(subList) == 0 {
			subText = "_no subscribers_"
		} else {
			var lines []string
			for _, s := range subList {
				status := "\u25B6\uFE0F"
				if s.Paused {
					status = "\u23F8\uFE0F"
				}
				line := fmt.Sprintf("  %s <#%s|%s>", status, s.QueueID, s.QueueName)
				if s.DLQID != "" {
					line += fmt.Sprintf(" (DLQ: <#%s|%s>)", s.DLQID, s.DLQName)
				}
				lines = append(lines, line)
			}
			subText = strings.Join(lines, "\n")
		}

		blocks = append(blocks, slack.NewSectionBlock(
			slack.NewTextBlockObject(slack.MarkdownType,
				fmt.Sprintf("\U0001F4E1 *<#%s|%s>* (%d subscribers)\n%s", t.ChannelID, t.ChannelName, len(subList), subText),
				false, false),
			nil, nil,
		))
	}

	return blocks, nil
}
