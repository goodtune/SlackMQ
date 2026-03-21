package slackutil

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/slack-go/slack"
)

// slackChannelListResponse mimics the Slack API response for conversations.list.
type slackChannelListResponse struct {
	OK               bool             `json:"ok"`
	Channels         []slack.Channel  `json:"channels"`
	ResponseMetadata responseMetadata `json:"response_metadata"`
}

type responseMetadata struct {
	NextCursor string `json:"next_cursor"`
}

func newTestServer(handler http.HandlerFunc) (*httptest.Server, *slack.Client) {
	server := httptest.NewServer(handler)
	client := slack.New("xoxb-test-token", slack.OptionAPIURL(server.URL+"/"))
	return server, client
}

func TestResolveChannel_IDPassthrough(t *testing.T) {
	// When input starts with "C", it should be returned as-is without API calls.
	client := slack.New("xoxb-test-token")
	id, err := ResolveChannel(client, "C0123ABCD")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id != "C0123ABCD" {
		t.Errorf("got %q, want %q", id, "C0123ABCD")
	}
}

func TestResolveChannel_ByName(t *testing.T) {
	server, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		resp := slackChannelListResponse{
			OK: true,
			Channels: []slack.Channel{
				{GroupConversation: slack.GroupConversation{
					Conversation: slack.Conversation{ID: "C001"},
					Name:         "general",
				}},
				{GroupConversation: slack.GroupConversation{
					Conversation: slack.Conversation{ID: "C002"},
					Name:         "order-events",
				}},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	defer server.Close()

	id, err := ResolveChannel(client, "order-events")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id != "C002" {
		t.Errorf("got %q, want %q", id, "C002")
	}
}

func TestResolveChannel_ByNameWithHash(t *testing.T) {
	server, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		resp := slackChannelListResponse{
			OK: true,
			Channels: []slack.Channel{
				{GroupConversation: slack.GroupConversation{
					Conversation: slack.Conversation{ID: "C042"},
					Name:         "billing",
				}},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	defer server.Close()

	id, err := ResolveChannel(client, "#billing")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id != "C042" {
		t.Errorf("got %q, want %q", id, "C042")
	}
}

func TestResolveChannel_NotFound(t *testing.T) {
	server, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		resp := slackChannelListResponse{
			OK: true,
			Channels: []slack.Channel{
				{GroupConversation: slack.GroupConversation{
					Conversation: slack.Conversation{ID: "C001"},
					Name:         "general",
				}},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	defer server.Close()

	_, err := ResolveChannel(client, "nonexistent")
	if err == nil {
		t.Error("expected error for non-existent channel")
	}
}

func TestResolveChannel_Pagination(t *testing.T) {
	callCount := 0
	server, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		var resp slackChannelListResponse
		if r.FormValue("cursor") == "" {
			// First page.
			resp = slackChannelListResponse{
				OK: true,
				Channels: []slack.Channel{
					{GroupConversation: slack.GroupConversation{
						Conversation: slack.Conversation{ID: "C001"},
						Name:         "general",
					}},
				},
				ResponseMetadata: responseMetadata{NextCursor: "page2"},
			}
		} else {
			// Second page.
			resp = slackChannelListResponse{
				OK: true,
				Channels: []slack.Channel{
					{GroupConversation: slack.GroupConversation{
						Conversation: slack.Conversation{ID: "C999"},
						Name:         "target-channel",
					}},
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	defer server.Close()

	id, err := ResolveChannel(client, "target-channel")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id != "C999" {
		t.Errorf("got %q, want %q", id, "C999")
	}
	if callCount < 2 {
		t.Errorf("expected at least 2 API calls for pagination, got %d", callCount)
	}
}

func TestResolveChannel_APIError(t *testing.T) {
	server, client := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"ok":    false,
			"error": "invalid_auth",
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	defer server.Close()

	_, err := ResolveChannel(client, "some-channel")
	if err == nil {
		t.Error("expected error from API failure")
	}
}
