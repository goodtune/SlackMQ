package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBrokerMetadata_RoundTrip(t *testing.T) {
	original := &BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: "C001",
		SourceTS:      "1711000530.000100",
		Attempt:       1,
	}

	serialized := original.String()
	parsed, err := ParseBrokerMetadata(serialized)
	if err != nil {
		t.Fatalf("ParseBrokerMetadata() error = %v", err)
	}

	if parsed.SMQMeta != original.SMQMeta {
		t.Errorf("SMQMeta = %v, want %v", parsed.SMQMeta, original.SMQMeta)
	}
	if parsed.SourceChannel != original.SourceChannel {
		t.Errorf("SourceChannel = %q, want %q", parsed.SourceChannel, original.SourceChannel)
	}
	if parsed.SourceTS != original.SourceTS {
		t.Errorf("SourceTS = %q, want %q", parsed.SourceTS, original.SourceTS)
	}
	if parsed.Attempt != original.Attempt {
		t.Errorf("Attempt = %d, want %d", parsed.Attempt, original.Attempt)
	}
}

func TestBrokerMetadata_RoundTripWithOptionalFields(t *testing.T) {
	original := &BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: "C002",
		SourceTS:      "1711000531.000200",
		Attempt:       3,
		Replay:        true,
		DeadLettered:  true,
		Reason:        "max attempts exceeded",
	}

	serialized := original.String()
	parsed, err := ParseBrokerMetadata(serialized)
	if err != nil {
		t.Fatalf("ParseBrokerMetadata() error = %v", err)
	}

	if !parsed.Replay {
		t.Error("Replay should be true")
	}
	if !parsed.DeadLettered {
		t.Error("DeadLettered should be true")
	}
	if parsed.Reason != "max attempts exceeded" {
		t.Errorf("Reason = %q, want %q", parsed.Reason, "max attempts exceeded")
	}
}

func TestBrokerMetadata_OmitEmptyFields(t *testing.T) {
	m := &BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: "C001",
		SourceTS:      "1711000530.000100",
		Attempt:       1,
	}

	serialized := m.String()

	if strings.Contains(serialized, "replay") {
		t.Error("serialized metadata should not contain 'replay' when false")
	}
	if strings.Contains(serialized, "dead_lettered") {
		t.Error("serialized metadata should not contain 'dead_lettered' when false")
	}
	if strings.Contains(serialized, "reason") {
		t.Error("serialized metadata should not contain 'reason' when empty")
	}
}

func TestParseBrokerMetadata_InvalidJSON(t *testing.T) {
	_, err := ParseBrokerMetadata("not json")
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestParseBrokerMetadata_EmptyString(t *testing.T) {
	_, err := ParseBrokerMetadata("")
	if err == nil {
		t.Error("expected error for empty string")
	}
}

func TestParseBrokerMetadata_SMQMetaFalse(t *testing.T) {
	input := `{"smq_meta": false, "source_channel": "C001", "source_ts": "123", "attempt": 1}`
	_, err := ParseBrokerMetadata(input)
	if err == nil {
		t.Error("expected error when smq_meta is false")
	}
	if !strings.Contains(err.Error(), "smq_meta is not true") {
		t.Errorf("error = %q, should mention smq_meta", err.Error())
	}
}

func TestParseBrokerMetadata_SMQMetaMissing(t *testing.T) {
	input := `{"source_channel": "C001", "source_ts": "123", "attempt": 1}`
	_, err := ParseBrokerMetadata(input)
	if err == nil {
		t.Error("expected error when smq_meta is missing")
	}
}

func TestParseBrokerMetadata_ValidMinimal(t *testing.T) {
	input := `{"smq_meta": true, "source_channel": "C001", "source_ts": "123.456", "attempt": 2}`
	m, err := ParseBrokerMetadata(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m.SourceChannel != "C001" {
		t.Errorf("SourceChannel = %q, want %q", m.SourceChannel, "C001")
	}
	if m.SourceTS != "123.456" {
		t.Errorf("SourceTS = %q, want %q", m.SourceTS, "123.456")
	}
	if m.Attempt != 2 {
		t.Errorf("Attempt = %d, want %d", m.Attempt, 2)
	}
}

func TestBrokerMetadata_String_IsValidJSON(t *testing.T) {
	m := &BrokerMetadata{
		SMQMeta:       true,
		SourceChannel: "C001",
		SourceTS:      "123.456",
		Attempt:       1,
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(m.String()), &parsed); err != nil {
		t.Errorf("String() did not produce valid JSON: %v", err)
	}
}

// --- LockNotification tests ---

func TestLockNotification_RoundTrip(t *testing.T) {
	original := &LockNotification{
		SMQLock:  true,
		Winner:   "U0CONSUMER_A",
		LockedAt: "2026-03-21T10:00:06Z",
	}

	serialized := original.String()
	parsed, err := ParseLockNotification(serialized)
	if err != nil {
		t.Fatalf("ParseLockNotification() error = %v", err)
	}

	if parsed.SMQLock != original.SMQLock {
		t.Errorf("SMQLock = %v, want %v", parsed.SMQLock, original.SMQLock)
	}
	if parsed.Winner != original.Winner {
		t.Errorf("Winner = %q, want %q", parsed.Winner, original.Winner)
	}
	if parsed.LockedAt != original.LockedAt {
		t.Errorf("LockedAt = %q, want %q", parsed.LockedAt, original.LockedAt)
	}
}

func TestParseLockNotification_InvalidJSON(t *testing.T) {
	_, err := ParseLockNotification("{bad json")
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestParseLockNotification_EmptyString(t *testing.T) {
	_, err := ParseLockNotification("")
	if err == nil {
		t.Error("expected error for empty string")
	}
}

func TestParseLockNotification_SMQLockFalse(t *testing.T) {
	input := `{"smq_lock": false, "winner": "U001", "locked_at": "2026-03-21T10:00:06Z"}`
	_, err := ParseLockNotification(input)
	if err == nil {
		t.Error("expected error when smq_lock is false")
	}
	if !strings.Contains(err.Error(), "smq_lock is not true") {
		t.Errorf("error = %q, should mention smq_lock", err.Error())
	}
}

func TestParseLockNotification_SMQLockMissing(t *testing.T) {
	input := `{"winner": "U001", "locked_at": "2026-03-21T10:00:06Z"}`
	_, err := ParseLockNotification(input)
	if err == nil {
		t.Error("expected error when smq_lock is missing")
	}
}

func TestLockNotification_String_IsValidJSON(t *testing.T) {
	n := &LockNotification{
		SMQLock:  true,
		Winner:   "U001",
		LockedAt: "2026-03-21T10:00:06Z",
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(n.String()), &parsed); err != nil {
		t.Errorf("String() did not produce valid JSON: %v", err)
	}
}

func TestParseBrokerMetadata_ExtraFields(t *testing.T) {
	// Ensure extra/unknown JSON fields don't cause errors.
	input := `{"smq_meta": true, "source_channel": "C001", "source_ts": "1.2", "attempt": 1, "unknown_field": "xyz"}`
	m, err := ParseBrokerMetadata(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m.SourceChannel != "C001" {
		t.Errorf("SourceChannel = %q, want %q", m.SourceChannel, "C001")
	}
}

func TestParseLockNotification_ExtraFields(t *testing.T) {
	input := `{"smq_lock": true, "winner": "U001", "locked_at": "2026-03-21T10:00:06Z", "extra": 42}`
	n, err := ParseLockNotification(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n.Winner != "U001" {
		t.Errorf("Winner = %q, want %q", n.Winner, "U001")
	}
}
