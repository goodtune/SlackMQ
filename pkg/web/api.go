package web

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// --- JSON response types ---

// TopologyResponse is the JSON envelope for GET /api/topology.
type TopologyResponse struct {
	Topics []TopologyTopic `json:"topics"`
}

// TopologyTopic is a single topic entry in the topology response.
type TopologyTopic struct {
	ChannelID   string                `json:"channel_id"`
	ChannelName string                `json:"channel_name"`
	Subscribers []TopologySubscriber  `json:"subscribers"`
}

// TopologySubscriber is a queue subscribed to a topic.
type TopologySubscriber struct {
	QueueID   string       `json:"queue_id"`
	QueueName string       `json:"queue_name"`
	Paused    bool         `json:"paused"`
	DLQ       *TopologyDLQ `json:"dlq,omitempty"`
}

// TopologyDLQ is the dead-letter queue info for a subscriber.
type TopologyDLQ struct {
	ChannelID   string `json:"channel_id"`
	ChannelName string `json:"channel_name"`
}

// StatsResponse is the JSON envelope for GET /api/stats.
type StatsResponse struct {
	Queues []QueueStatsEntry `json:"queues"`
	Broker BrokerStats       `json:"broker"`
}

// QueueStatsEntry is per-queue statistics.
type QueueStatsEntry struct {
	QueueID      string `json:"queue_id"`
	QueueName    string `json:"queue_name"`
	TopicID      string `json:"topic_id"`
	TopicName    string `json:"topic_name"`
	Delivered    int64  `json:"delivered"`
	InFlight     int64  `json:"in_flight"`
	Acked        int64  `json:"acked"`
	Nacked       int64  `json:"nacked"`
	DeadLettered int64  `json:"dead_lettered"`
	Redelivered  int64  `json:"redelivered"`
}

// BrokerStats holds summary broker information.
type BrokerStats struct {
	UptimeSeconds float64 `json:"uptime_seconds"`
	Version       string  `json:"version"`
}

// --- Handlers ---

// handleTopology returns the full topology as JSON.
func (s *Server) handleTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()

	topics, err := s.store.ListTopics(ctx)
	if err != nil {
		http.Error(w, "failed to list topics: "+err.Error(), http.StatusInternalServerError)
		return
	}

	resp := TopologyResponse{
		Topics: make([]TopologyTopic, 0, len(topics)),
	}

	for _, t := range topics {
		subs, err := s.store.GetSubscriptionsForTopic(ctx, t.ChannelID)
		if err != nil {
			http.Error(w, "failed to get subscriptions: "+err.Error(), http.StatusInternalServerError)
			return
		}

		tt := TopologyTopic{
			ChannelID:   t.ChannelID,
			ChannelName: t.ChannelName,
			Subscribers: make([]TopologySubscriber, 0, len(subs)),
		}

		for _, sub := range subs {
			ts := TopologySubscriber{
				QueueID:   sub.QueueID,
				QueueName: sub.QueueName,
				Paused:    sub.Paused,
			}
			if sub.DLQID != "" {
				ts.DLQ = &TopologyDLQ{
					ChannelID:   sub.DLQID,
					ChannelName: sub.DLQName,
				}
			}
			tt.Subscribers = append(tt.Subscribers, ts)
		}

		resp.Topics = append(resp.Topics, tt)
	}

	writeJSON(w, resp)
}

// handleStats returns queue/topic statistics as JSON.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()

	subs, err := s.store.ListSubscriptions(ctx)
	if err != nil {
		http.Error(w, "failed to list subscriptions: "+err.Error(), http.StatusInternalServerError)
		return
	}

	topics, err := s.store.ListTopics(ctx)
	if err != nil {
		http.Error(w, "failed to list topics: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Build a topic ID -> name map for enrichment.
	topicNames := make(map[string]string, len(topics))
	for _, t := range topics {
		topicNames[t.ChannelID] = t.ChannelName
	}

	queues := make([]QueueStatsEntry, 0, len(subs))
	for _, sub := range subs {
		stats, err := s.store.GetDeliveryStats(ctx, sub.QueueID)
		if err != nil {
			http.Error(w, "failed to get stats for "+sub.QueueID+": "+err.Error(), http.StatusInternalServerError)
			return
		}

		entry := QueueStatsEntry{
			QueueID:   sub.QueueID,
			QueueName: sub.QueueName,
			TopicID:   sub.TopicID,
			TopicName: topicNames[sub.TopicID],
		}
		if stats != nil {
			entry.Delivered = stats.Delivered
			entry.InFlight = stats.InFlight
			entry.Acked = stats.Acked
			entry.Nacked = stats.Nacked
			entry.DeadLettered = stats.DeadLettered
			entry.Redelivered = stats.Redelivered
		}
		queues = append(queues, entry)
	}

	var uptimeSeconds float64
	if s.broker != nil {
		uptimeSeconds = s.broker.Uptime().Seconds()
	}

	resp := StatsResponse{
		Queues: queues,
		Broker: BrokerStats{
			UptimeSeconds: uptimeSeconds,
			Version:       "0.1.0",
		},
	}

	writeJSON(w, resp)
}

// handlePause pauses fan-out to a queue.
func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	queueID := extractQueueID(r.URL.Path, "/api/queues/", "/pause")
	if queueID == "" {
		http.Error(w, "missing queue ID", http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	sub, err := s.store.GetSubscriptionByQueue(ctx, queueID)
	if err != nil {
		http.Error(w, "failed to get subscription: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if sub == nil {
		http.Error(w, "queue not found", http.StatusNotFound)
		return
	}

	if err := s.store.SetPaused(ctx, sub.TopicID, queueID, true); err != nil {
		http.Error(w, "failed to pause: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]any{
		"status":   "paused",
		"queue_id": queueID,
	})
}

// handleResume resumes fan-out to a queue.
func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	queueID := extractQueueID(r.URL.Path, "/api/queues/", "/resume")
	if queueID == "" {
		http.Error(w, "missing queue ID", http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	sub, err := s.store.GetSubscriptionByQueue(ctx, queueID)
	if err != nil {
		http.Error(w, "failed to get subscription: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if sub == nil {
		http.Error(w, "queue not found", http.StatusNotFound)
		return
	}

	if err := s.store.SetPaused(ctx, sub.TopicID, queueID, false); err != nil {
		http.Error(w, "failed to resume: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]any{
		"status":   "resumed",
		"queue_id": queueID,
	})
}

// --- Helpers ---

// extractQueueID extracts the queue ID from a URL path like /api/queues/{id}/pause.
func extractQueueID(path, prefix, suffix string) string {
	path = strings.TrimPrefix(path, prefix)
	path = strings.TrimSuffix(path, suffix)
	path = strings.Trim(path, "/")
	if path == "" {
		return ""
	}
	return path
}

// writeJSON writes a JSON response with the appropriate Content-Type header.
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// formatUptime formats a duration into a human-readable uptime string.
func formatUptime(d time.Duration) string {
	days := int(d.Hours()) / 24
	hours := int(d.Hours()) % 24
	minutes := int(d.Minutes()) % 60

	if days > 0 {
		return strings.TrimSpace(strings.Join([]string{
			itoa(days) + "d",
			itoa(hours) + "h",
			itoa(minutes) + "m",
		}, " "))
	}
	if hours > 0 {
		return itoa(hours) + "h " + itoa(minutes) + "m"
	}
	return itoa(minutes) + "m"
}

func itoa(i int) string {
	return strings.TrimLeft(strings.Replace(string(rune('0'+i%10)), "", "", 0), "")
}
