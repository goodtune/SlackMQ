package control

import (
	"github.com/garysassano/slackmq/config"
	"github.com/slack-go/slack"
)

// SetupBookmarks adds bookmarks to a channel based on configuration.
func (h *Handler) SetupBookmarks(channelID string, cfg config.BookmarkConfig) error {
	type bm struct {
		title string
		url   string
		emoji string
	}

	bookmarks := []bm{
		{title: "Prometheus Metrics", url: cfg.PrometheusURL, emoji: ":bar_chart:"},
		{title: "Documentation", url: cfg.DocsURL, emoji: ":book:"},
		{title: "Configuration", url: cfg.ConfigURL, emoji: ":gear:"},
	}

	for _, b := range bookmarks {
		if b.url == "" {
			continue
		}

		params := slack.AddBookmarkParameters{
			Title: b.title,
			Type:  "link",
			Link:  b.url,
			Emoji: b.emoji,
		}

		if _, err := h.client.AddBookmark(channelID, params); err != nil {
			return err
		}
	}

	return nil
}
