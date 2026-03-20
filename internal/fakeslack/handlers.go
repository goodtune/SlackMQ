package fakeslack

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// registerHandlers wires up all the Slack API endpoint handlers.
func (f *FakeSlack) registerHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/api/chat.postMessage", f.handleChatPostMessage)
	mux.HandleFunc("/api/chat.update", f.handleChatUpdate)
	mux.HandleFunc("/api/chat.scheduleMessage", f.handleChatScheduleMessage)
	mux.HandleFunc("/api/conversations.history", f.handleConversationsHistory)
	mux.HandleFunc("/api/conversations.replies", f.handleConversationsReplies)
	mux.HandleFunc("/api/conversations.info", f.handleConversationsInfo)
	mux.HandleFunc("/api/conversations.list", f.handleConversationsList)
	mux.HandleFunc("/api/conversations.join", f.handleConversationsJoin)
	mux.HandleFunc("/api/reactions.add", f.handleReactionsAdd)
	mux.HandleFunc("/api/reactions.get", f.handleReactionsGet)
	mux.HandleFunc("/api/views.open", f.handleViewsOpen)
	mux.HandleFunc("/api/views.update", f.handleViewsUpdate)
	mux.HandleFunc("/api/views.publish", f.handleViewsPublish)
	mux.HandleFunc("/api/conversations.setTopic", f.handleConversationsSetTopic)
	mux.HandleFunc("/api/bookmarks.add", f.handleBookmarksAdd)
	mux.HandleFunc("/api/pins.add", f.handlePinsAdd)
	mux.HandleFunc("/api/users.info", f.handleUsersInfo)
}

// parseParams extracts parameters from either form-encoded or JSON request bodies.
// The slack-go library sends most requests as form-encoded, but some (like
// chat.postMessage) use form-encoded as well. We support both for robustness.
func parseParams(r *http.Request) url.Values {
	contentType := r.Header.Get("Content-Type")

	if strings.Contains(contentType, "application/json") {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return url.Values{}
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			return url.Values{}
		}
		vals := url.Values{}
		for k, v := range m {
			switch tv := v.(type) {
			case string:
				vals.Set(k, tv)
			case float64:
				vals.Set(k, strconv.FormatFloat(tv, 'f', -1, 64))
			case bool:
				vals.Set(k, strconv.FormatBool(tv))
			default:
				b, _ := json.Marshal(tv)
				vals.Set(k, string(b))
			}
		}
		return vals
	}

	// Default: form-encoded
	if err := r.ParseForm(); err != nil {
		return url.Values{}
	}
	return r.Form
}

// jsonOK writes an "ok" JSON response with optional extra fields.
func jsonOK(w http.ResponseWriter, extra map[string]any) {
	resp := map[string]any{"ok": true}
	for k, v := range extra {
		resp[k] = v
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// jsonError writes an error JSON response.
func jsonError(w http.ResponseWriter, errStr string) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"ok":    false,
		"error": errStr,
	})
}

// handleChatPostMessage handles POST /api/chat.postMessage
func (f *FakeSlack) handleChatPostMessage(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	text := params.Get("text")
	threadTS := params.Get("thread_ts")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	ts := f.nextTS()

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	msg := &Message{
		TS:       ts,
		Channel:  channelID,
		User:     f.botUserID,
		Text:     text,
		ThreadTS: threadTS,
		BotID:    "B001",
	}

	// Parse blocks if present
	if blocksStr := params.Get("blocks"); blocksStr != "" {
		var blocks []map[string]any
		if err := json.Unmarshal([]byte(blocksStr), &blocks); err == nil {
			msg.Blocks = blocks
		}
	}

	ch.Messages = append(ch.Messages, msg)
	f.mu.Unlock()

	// Emit message event
	f.eventCh <- MessageEvent{
		Type:     "message",
		Channel:  channelID,
		User:     f.botUserID,
		Text:     text,
		TS:       ts,
		ThreadTS: threadTS,
	}

	jsonOK(w, map[string]any{
		"channel": channelID,
		"ts":      ts,
		"message": map[string]any{
			"text":      text,
			"ts":        ts,
			"type":      "message",
			"user":      f.botUserID,
			"bot_id":    "B001",
			"thread_ts": threadTS,
		},
	})
}

// handleChatUpdate handles POST /api/chat.update
func (f *FakeSlack) handleChatUpdate(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	ts := params.Get("ts")
	text := params.Get("text")

	if channelID == "" || ts == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	var found bool
	for _, m := range ch.Messages {
		if m.TS == ts {
			m.Text = text
			if blocksStr := params.Get("blocks"); blocksStr != "" {
				var blocks []map[string]any
				if err := json.Unmarshal([]byte(blocksStr), &blocks); err == nil {
					m.Blocks = blocks
				}
			}
			found = true
			break
		}
	}
	f.mu.Unlock()

	if !found {
		jsonError(w, "message_not_found")
		return
	}

	jsonOK(w, map[string]any{
		"channel": channelID,
		"ts":      ts,
		"text":    text,
	})
}

// handleChatScheduleMessage handles POST /api/chat.scheduleMessage
func (f *FakeSlack) handleChatScheduleMessage(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	text := params.Get("text")
	postAt := params.Get("post_at")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.Lock()
	if _, ok := f.channels[channelID]; !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	scheduledID := f.nextTS()
	msg := &Message{
		TS:      postAt,
		Channel: channelID,
		User:    f.botUserID,
		Text:    text,
		BotID:   "B001",
	}
	f.scheduled = append(f.scheduled, msg)
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"channel":              channelID,
		"scheduled_message_id": scheduledID,
		"post_at":              postAt,
	})
}

// handleConversationsHistory handles POST /api/conversations.history
func (f *FakeSlack) handleConversationsHistory(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	oldest := params.Get("oldest")
	latest := params.Get("latest")
	limitStr := params.Get("limit")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.RLock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.RUnlock()
		jsonError(w, "channel_not_found")
		return
	}

	// Collect top-level messages (not thread replies)
	var msgs []map[string]any
	for _, m := range ch.Messages {
		if m.ThreadTS != "" && m.ThreadTS != m.TS {
			continue // skip thread replies
		}
		if oldest != "" && m.TS <= oldest {
			continue
		}
		if latest != "" && m.TS > latest {
			continue
		}

		msgMap := f.messageToMap(m, channelID)
		msgs = append(msgs, msgMap)
	}
	f.mu.RUnlock()

	// Apply limit
	if limitStr != "" {
		limit, err := strconv.Atoi(limitStr)
		if err == nil && limit > 0 && limit < len(msgs) {
			msgs = msgs[:limit]
		}
	}

	if msgs == nil {
		msgs = []map[string]any{}
	}

	jsonOK(w, map[string]any{
		"messages": msgs,
		"has_more": false,
		"response_metadata": map[string]any{
			"next_cursor": "",
		},
	})
}

// handleConversationsReplies handles POST /api/conversations.replies
func (f *FakeSlack) handleConversationsReplies(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	ts := params.Get("ts")

	if channelID == "" || ts == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.RLock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.RUnlock()
		jsonError(w, "channel_not_found")
		return
	}

	// The parent message is included as the first message in replies
	var msgs []map[string]any
	for _, m := range ch.Messages {
		if m.TS == ts || m.ThreadTS == ts {
			msgMap := f.messageToMap(m, channelID)
			msgs = append(msgs, msgMap)
		}
	}
	f.mu.RUnlock()

	if msgs == nil {
		msgs = []map[string]any{}
	}

	jsonOK(w, map[string]any{
		"messages": msgs,
		"has_more": false,
		"response_metadata": map[string]any{
			"next_cursor": "",
		},
	})
}

// handleConversationsInfo handles POST /api/conversations.info
func (f *FakeSlack) handleConversationsInfo(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.RLock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.RUnlock()
		jsonError(w, "channel_not_found")
		return
	}

	isMember := false
	for _, m := range ch.Members {
		if m == f.botUserID {
			isMember = true
			break
		}
	}

	chJSON := map[string]any{
		"id":          ch.ID,
		"name":        ch.Name,
		"is_channel":  true,
		"is_member":   isMember,
		"is_archived": false,
		"is_private":  false,
		"is_im":       false,
		"is_mpim":     false,
		"is_group":    false,
		"creator":     "",
		"created":     ch.CreatedAt.Unix(),
		"topic": map[string]any{
			"value":    ch.Topic,
			"creator":  "",
			"last_set": 0,
		},
		"purpose": map[string]any{
			"value":    ch.Purpose,
			"creator":  "",
			"last_set": 0,
		},
		"num_members": len(ch.Members),
		"members":     ch.Members,
	}
	f.mu.RUnlock()

	jsonOK(w, map[string]any{
		"channel": chJSON,
	})
}

// handleConversationsList handles POST /api/conversations.list
func (f *FakeSlack) handleConversationsList(w http.ResponseWriter, r *http.Request) {
	f.mu.RLock()
	var channels []map[string]any
	for _, ch := range f.channels {
		isMember := false
		for _, m := range ch.Members {
			if m == f.botUserID {
				isMember = true
				break
			}
		}
		channels = append(channels, map[string]any{
			"id":          ch.ID,
			"name":        ch.Name,
			"is_channel":  true,
			"is_member":   isMember,
			"is_archived": false,
			"is_private":  false,
			"is_im":       false,
			"is_mpim":     false,
			"is_group":    false,
			"creator":     "",
			"created":     ch.CreatedAt.Unix(),
			"topic": map[string]any{
				"value":    ch.Topic,
				"creator":  "",
				"last_set": 0,
			},
			"purpose": map[string]any{
				"value":    ch.Purpose,
				"creator":  "",
				"last_set": 0,
			},
			"num_members": len(ch.Members),
		})
	}
	f.mu.RUnlock()

	if channels == nil {
		channels = []map[string]any{}
	}

	jsonOK(w, map[string]any{
		"channels": channels,
		"response_metadata": map[string]any{
			"next_cursor": "",
		},
	})
}

// handleConversationsJoin handles POST /api/conversations.join
func (f *FakeSlack) handleConversationsJoin(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	// Add bot to members if not already present
	found := false
	for _, m := range ch.Members {
		if m == f.botUserID {
			found = true
			break
		}
	}
	if !found {
		ch.Members = append(ch.Members, f.botUserID)
	}

	chJSON := map[string]any{
		"id":          ch.ID,
		"name":        ch.Name,
		"is_channel":  true,
		"is_member":   true,
		"is_archived": false,
		"is_private":  false,
		"is_im":       false,
		"is_mpim":     false,
		"is_group":    false,
		"creator":     "",
		"created":     ch.CreatedAt.Unix(),
		"topic": map[string]any{
			"value":    ch.Topic,
			"creator":  "",
			"last_set": 0,
		},
		"purpose": map[string]any{
			"value":    ch.Purpose,
			"creator":  "",
			"last_set": 0,
		},
		"num_members": len(ch.Members),
	}
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"channel": chJSON,
	})
}

// handleReactionsAdd handles POST /api/reactions.add
func (f *FakeSlack) handleReactionsAdd(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	name := params.Get("name")
	channelID := params.Get("channel")
	timestamp := params.Get("timestamp")

	if name == "" || channelID == "" || timestamp == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	key := reactionKey(channelID, timestamp)

	f.mu.Lock()
	// Check channel exists
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	// Check for duplicate
	for _, rxn := range f.reactions[key] {
		if rxn.Name == name && rxn.User == f.botUserID {
			f.mu.Unlock()
			jsonError(w, "already_reacted")
			return
		}
	}

	// Find the message author for ItemUser
	var itemUser string
	for _, m := range ch.Messages {
		if m.TS == timestamp {
			itemUser = m.User
			break
		}
	}

	f.reactions[key] = append(f.reactions[key], Reaction{
		Name: name,
		User: f.botUserID,
		TS:   timestamp,
	})
	f.mu.Unlock()

	// Emit reaction_added event
	f.eventCh <- ReactionAddedEvent{
		Type:     "reaction_added",
		User:     f.botUserID,
		Reaction: name,
		ItemUser: itemUser,
		Item: ReactionItem{
			Type:    "message",
			Channel: channelID,
			TS:      timestamp,
		},
	}

	jsonOK(w, nil)
}

// handleReactionsGet handles POST /api/reactions.get
func (f *FakeSlack) handleReactionsGet(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	timestamp := params.Get("timestamp")

	if channelID == "" || timestamp == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	key := reactionKey(channelID, timestamp)

	f.mu.RLock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.RUnlock()
		jsonError(w, "channel_not_found")
		return
	}

	// Find the message
	var msgText string
	var msgUser string
	for _, m := range ch.Messages {
		if m.TS == timestamp {
			msgText = m.Text
			msgUser = m.User
			break
		}
	}

	// Aggregate reactions by name
	reactionMap := make(map[string][]string) // emoji -> []userID
	for _, rxn := range f.reactions[key] {
		reactionMap[rxn.Name] = append(reactionMap[rxn.Name], rxn.User)
	}

	var reactionsList []map[string]any
	for name, users := range reactionMap {
		reactionsList = append(reactionsList, map[string]any{
			"name":  name,
			"count": len(users),
			"users": users,
		})
	}
	f.mu.RUnlock()

	if reactionsList == nil {
		reactionsList = []map[string]any{}
	}

	jsonOK(w, map[string]any{
		"type":    "message",
		"channel": channelID,
		"message": map[string]any{
			"type":      "message",
			"text":      msgText,
			"user":      msgUser,
			"ts":        timestamp,
			"reactions": reactionsList,
		},
	})
}

// handleViewsOpen handles POST /api/views.open
func (f *FakeSlack) handleViewsOpen(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	triggerID := params.Get("trigger_id")
	viewJSON := params.Get("view")

	if triggerID == "" || viewJSON == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	var viewData map[string]any
	if err := json.Unmarshal([]byte(viewJSON), &viewData); err != nil {
		jsonError(w, "invalid_arguments")
		return
	}

	viewID := f.nextViewID()

	view := &View{
		ID:   viewID,
		Type: "modal",
	}
	if t, ok := viewData["type"].(string); ok {
		view.Type = t
	}
	if title, ok := viewData["title"].(map[string]any); ok {
		if text, ok := title["text"].(string); ok {
			view.Title = text
		}
	}
	if blocks, ok := viewData["blocks"].([]any); ok {
		var blockMaps []map[string]any
		for _, b := range blocks {
			if bm, ok := b.(map[string]any); ok {
				blockMaps = append(blockMaps, bm)
			}
		}
		view.Blocks = blockMaps
	}
	if extID, ok := viewData["external_id"].(string); ok {
		view.ExternalID = extID
	}

	f.mu.Lock()
	f.views[viewID] = view
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"view": map[string]any{
			"id":          viewID,
			"type":        view.Type,
			"title":       viewData["title"],
			"blocks":      viewData["blocks"],
			"external_id": view.ExternalID,
		},
	})
}

// handleViewsUpdate handles POST /api/views.update
func (f *FakeSlack) handleViewsUpdate(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	viewID := params.Get("view_id")
	viewJSON := params.Get("view")

	if viewID == "" || viewJSON == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	var viewData map[string]any
	if err := json.Unmarshal([]byte(viewJSON), &viewData); err != nil {
		jsonError(w, "invalid_arguments")
		return
	}

	f.mu.Lock()
	view, ok := f.views[viewID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "not_found")
		return
	}

	if title, ok := viewData["title"].(map[string]any); ok {
		if text, ok := title["text"].(string); ok {
			view.Title = text
		}
	}
	if blocks, ok := viewData["blocks"].([]any); ok {
		var blockMaps []map[string]any
		for _, b := range blocks {
			if bm, ok := b.(map[string]any); ok {
				blockMaps = append(blockMaps, bm)
			}
		}
		view.Blocks = blockMaps
	}
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"view": map[string]any{
			"id":          viewID,
			"type":        view.Type,
			"title":       viewData["title"],
			"blocks":      viewData["blocks"],
			"external_id": view.ExternalID,
		},
	})
}

// handleViewsPublish handles POST /api/views.publish
func (f *FakeSlack) handleViewsPublish(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	userID := params.Get("user_id")
	viewJSON := params.Get("view")

	if userID == "" || viewJSON == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	var viewData map[string]any
	if err := json.Unmarshal([]byte(viewJSON), &viewData); err != nil {
		jsonError(w, "invalid_arguments")
		return
	}

	viewID := f.nextViewID()

	view := &View{
		ID:     viewID,
		Type:   "home",
		UserID: userID,
	}
	if title, ok := viewData["title"].(map[string]any); ok {
		if text, ok := title["text"].(string); ok {
			view.Title = text
		}
	}
	if blocks, ok := viewData["blocks"].([]any); ok {
		var blockMaps []map[string]any
		for _, b := range blocks {
			if bm, ok := b.(map[string]any); ok {
				blockMaps = append(blockMaps, bm)
			}
		}
		view.Blocks = blockMaps
	}
	if extID, ok := viewData["external_id"].(string); ok {
		view.ExternalID = extID
	}

	f.mu.Lock()
	f.views[viewID] = view
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"view": map[string]any{
			"id":          viewID,
			"type":        view.Type,
			"user_id":     userID,
			"title":       viewData["title"],
			"blocks":      viewData["blocks"],
			"external_id": view.ExternalID,
		},
	})
}

// handleConversationsSetTopic handles POST /api/conversations.setTopic
func (f *FakeSlack) handleConversationsSetTopic(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	topic := params.Get("topic")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}
	ch.Topic = topic
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"channel": map[string]any{
			"id":    channelID,
			"topic": map[string]any{"value": topic, "creator": "", "last_set": 0},
		},
	})
}

// handleBookmarksAdd handles POST /api/bookmarks.add
func (f *FakeSlack) handleBookmarksAdd(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel_id")
	title := params.Get("title")
	link := params.Get("link")
	bmType := params.Get("type")

	if channelID == "" {
		jsonError(w, "channel_not_found")
		return
	}

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	bookmark := map[string]any{
		"id":         f.nextViewID(), // reuse counter for unique IDs
		"channel_id": channelID,
		"title":      title,
		"link":       link,
		"type":       bmType,
	}
	ch.Bookmarks = append(ch.Bookmarks, bookmark)
	f.mu.Unlock()

	jsonOK(w, map[string]any{
		"bookmark": bookmark,
	})
}

// handlePinsAdd handles POST /api/pins.add
func (f *FakeSlack) handlePinsAdd(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	channelID := params.Get("channel")
	timestamp := params.Get("timestamp")

	if channelID == "" || timestamp == "" {
		jsonError(w, "invalid_arguments")
		return
	}

	f.mu.Lock()
	ch, ok := f.channels[channelID]
	if !ok {
		f.mu.Unlock()
		jsonError(w, "channel_not_found")
		return
	}

	ch.Pins = append(ch.Pins, timestamp)
	f.mu.Unlock()

	jsonOK(w, nil)
}

// handleUsersInfo handles POST /api/users.info
func (f *FakeSlack) handleUsersInfo(w http.ResponseWriter, r *http.Request) {
	params := parseParams(r)
	userID := params.Get("user")

	if userID == "" {
		jsonError(w, "user_not_found")
		return
	}

	f.mu.RLock()
	name, ok := f.users[userID]
	f.mu.RUnlock()

	if !ok {
		jsonError(w, "user_not_found")
		return
	}

	jsonOK(w, map[string]any{
		"user": map[string]any{
			"id":        userID,
			"name":      name,
			"real_name": name,
			"is_bot":    false,
			"deleted":   false,
			"profile": map[string]any{
				"display_name": name,
				"real_name":    name,
			},
		},
	})
}

// messageToMap converts an internal Message to a JSON-compatible map,
// including reactions from the reactions store.
func (f *FakeSlack) messageToMap(m *Message, channelID string) map[string]any {
	msgMap := map[string]any{
		"type": "message",
		"text": m.Text,
		"ts":   m.TS,
		"user": m.User,
	}
	if m.ThreadTS != "" {
		msgMap["thread_ts"] = m.ThreadTS
	}
	if m.BotID != "" {
		msgMap["bot_id"] = m.BotID
	}
	if m.Blocks != nil {
		msgMap["blocks"] = m.Blocks
	}

	// Attach reactions
	key := reactionKey(channelID, m.TS)
	if rxns, ok := f.reactions[key]; ok && len(rxns) > 0 {
		reactionMap := make(map[string][]string)
		for _, rxn := range rxns {
			reactionMap[rxn.Name] = append(reactionMap[rxn.Name], rxn.User)
		}
		var reactionsList []map[string]any
		for name, users := range reactionMap {
			reactionsList = append(reactionsList, map[string]any{
				"name":  name,
				"count": len(users),
				"users": users,
			})
		}
		msgMap["reactions"] = reactionsList
	}

	return msgMap
}
