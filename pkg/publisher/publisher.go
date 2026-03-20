package publisher

import (
	"context"
	"fmt"

	"github.com/garysassano/slackmq/internal/slackutil"
	"github.com/slack-go/slack"
)

// Publisher sends messages to a SlackMQ topic channel.
type Publisher struct {
	client  *slack.Client
	topicID string
}

// NewPublisher creates a publisher for the given channel.
// channel can be a Slack channel ID ("C0123ABCD") or a channel name ("deployments").
func NewPublisher(client *slack.Client, channel string) (*Publisher, error) {
	channelID, err := slackutil.ResolveChannel(client, channel)
	if err != nil {
		return nil, fmt.Errorf("resolve channel: %w", err)
	}
	return &Publisher{client: client, topicID: channelID}, nil
}

// Publish posts a plain text message to the topic channel.
// Returns the Slack message timestamp (ts).
func (p *Publisher) Publish(ctx context.Context, text string) (string, error) {
	_, ts, err := p.client.PostMessageContext(ctx, p.topicID,
		slack.MsgOptionText(text, false),
	)
	if err != nil {
		return "", fmt.Errorf("publish message: %w", err)
	}
	return ts, nil
}

// PublishBlocks posts a message with Slack Block Kit blocks.
// The text parameter is used as the fallback text for notifications.
// Returns the Slack message timestamp (ts).
func (p *Publisher) PublishBlocks(ctx context.Context, text string, blocks ...slack.Block) (string, error) {
	_, ts, err := p.client.PostMessageContext(ctx, p.topicID,
		slack.MsgOptionText(text, false),
		slack.MsgOptionBlocks(blocks...),
	)
	if err != nil {
		return "", fmt.Errorf("publish blocks message: %w", err)
	}
	return ts, nil
}

// TopicID returns the resolved channel ID.
func (p *Publisher) TopicID() string {
	return p.topicID
}
