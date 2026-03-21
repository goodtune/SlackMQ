package protocol

import (
	"encoding/json"
	"fmt"
)

// BrokerMetadata is posted as a thread reply on queue messages.
// It records the source of the message, the delivery attempt number,
// and optional fields for replay and dead-letter scenarios.
type BrokerMetadata struct {
	SMQMeta       bool   `json:"smq_meta"`
	SourceChannel string `json:"source_channel"`
	SourceTS      string `json:"source_ts"`
	Attempt       int    `json:"attempt"`
	Replay        bool   `json:"replay,omitempty"`
	DeadLettered  bool   `json:"dead_lettered,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// LockNotification is posted as a separate thread reply in at-least-once
// (separate token) topology. It identifies the winning consumer.
type LockNotification struct {
	SMQLock  bool   `json:"smq_lock"`
	Winner   string `json:"winner"`
	LockedAt string `json:"locked_at"`
}

// ParseBrokerMetadata parses a JSON string into a BrokerMetadata struct.
// Returns an error if the input is not valid JSON or does not contain smq_meta: true.
func ParseBrokerMetadata(text string) (*BrokerMetadata, error) {
	var m BrokerMetadata
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		return nil, fmt.Errorf("parse broker metadata: %w", err)
	}
	if !m.SMQMeta {
		return nil, fmt.Errorf("parse broker metadata: smq_meta is not true")
	}
	return &m, nil
}

// String returns the JSON representation of the BrokerMetadata.
func (m *BrokerMetadata) String() string {
	b, err := json.Marshal(m)
	if err != nil {
		return fmt.Sprintf("{\"error\": %q}", err.Error())
	}
	return string(b)
}

// ParseLockNotification parses a JSON string into a LockNotification struct.
// Returns an error if the input is not valid JSON or does not contain smq_lock: true.
func ParseLockNotification(text string) (*LockNotification, error) {
	var n LockNotification
	if err := json.Unmarshal([]byte(text), &n); err != nil {
		return nil, fmt.Errorf("parse lock notification: %w", err)
	}
	if !n.SMQLock {
		return nil, fmt.Errorf("parse lock notification: smq_lock is not true")
	}
	return &n, nil
}

// String returns the JSON representation of the LockNotification.
func (n *LockNotification) String() string {
	b, err := json.Marshal(n)
	if err != nil {
		return fmt.Sprintf("{\"error\": %q}", err.Error())
	}
	return string(b)
}
