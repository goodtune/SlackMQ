package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefault(t *testing.T) {
	cfg := Default()

	if cfg.Broker.ClaimTimeout != 60*time.Second {
		t.Fatalf("expected claim timeout 60s, got %v", cfg.Broker.ClaimTimeout)
	}
	if cfg.Broker.ProcessingTimeout != 300*time.Second {
		t.Fatalf("expected processing timeout 300s, got %v", cfg.Broker.ProcessingTimeout)
	}
	if cfg.Broker.MaxAttempts != 3 {
		t.Fatalf("expected max attempts 3, got %d", cfg.Broker.MaxAttempts)
	}
	if cfg.Broker.PollInterval != 5*time.Second {
		t.Fatalf("expected poll interval 5s, got %v", cfg.Broker.PollInterval)
	}
	if cfg.State.Driver != "sqlite" {
		t.Fatalf("expected driver 'sqlite', got %q", cfg.State.Driver)
	}
	if cfg.State.SQLite.Path != "./smqbroker.db" {
		t.Fatalf("expected sqlite path './smqbroker.db', got %q", cfg.State.SQLite.Path)
	}
	if cfg.Logging.Level != "info" {
		t.Fatalf("expected log level 'info', got %q", cfg.Logging.Level)
	}
	if cfg.Logging.Format != "json" {
		t.Fatalf("expected log format 'json', got %q", cfg.Logging.Format)
	}
	if !cfg.Metrics.Enabled {
		t.Fatal("expected metrics enabled by default")
	}
	if cfg.Metrics.Port != 9090 {
		t.Fatalf("expected metrics port 9090, got %d", cfg.Metrics.Port)
	}
	if !cfg.Slack.SocketMode {
		t.Fatal("expected socket mode enabled by default")
	}
	if cfg.Control.Channel != "#smq-ctrl" {
		t.Fatalf("expected control channel '#smq-ctrl', got %q", cfg.Control.Channel)
	}
	if !cfg.Control.DailyDigest.Enabled {
		t.Fatal("expected daily digest enabled by default")
	}
	if cfg.Control.DailyDigest.Time != "09:00" {
		t.Fatalf("expected digest time '09:00', got %q", cfg.Control.DailyDigest.Time)
	}
	if !cfg.Control.Notifications.DeadLetter {
		t.Fatal("expected dead letter notifications enabled by default")
	}
}

func TestLoad_FromYAML(t *testing.T) {
	yamlContent := `
slack:
  bot_token: "xoxb-test-token"
  app_token: "xapp-test-token"
  socket_mode: true

broker:
  poll_interval: 10s
  claim_timeout: 120s
  processing_timeout: 600s
  max_attempts: 5

state:
  driver: sqlite
  sqlite:
    path: "/tmp/test.db"

control:
  channel: "#test-ctrl"

logging:
  level: debug
  format: console

metrics:
  enabled: false
  port: 8080
`
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "test-config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Slack.BotToken != "xoxb-test-token" {
		t.Fatalf("expected bot_token 'xoxb-test-token', got %q", cfg.Slack.BotToken)
	}
	if cfg.Slack.AppToken != "xapp-test-token" {
		t.Fatalf("expected app_token 'xapp-test-token', got %q", cfg.Slack.AppToken)
	}
	if cfg.Broker.PollInterval != 10*time.Second {
		t.Fatalf("expected poll interval 10s, got %v", cfg.Broker.PollInterval)
	}
	if cfg.Broker.ClaimTimeout != 120*time.Second {
		t.Fatalf("expected claim timeout 120s, got %v", cfg.Broker.ClaimTimeout)
	}
	if cfg.Broker.ProcessingTimeout != 600*time.Second {
		t.Fatalf("expected processing timeout 600s, got %v", cfg.Broker.ProcessingTimeout)
	}
	if cfg.Broker.MaxAttempts != 5 {
		t.Fatalf("expected max attempts 5, got %d", cfg.Broker.MaxAttempts)
	}
	if cfg.State.SQLite.Path != "/tmp/test.db" {
		t.Fatalf("expected sqlite path '/tmp/test.db', got %q", cfg.State.SQLite.Path)
	}
	if cfg.Control.Channel != "#test-ctrl" {
		t.Fatalf("expected control channel '#test-ctrl', got %q", cfg.Control.Channel)
	}
	if cfg.Logging.Level != "debug" {
		t.Fatalf("expected log level 'debug', got %q", cfg.Logging.Level)
	}
	if cfg.Logging.Format != "console" {
		t.Fatalf("expected log format 'console', got %q", cfg.Logging.Format)
	}
	if cfg.Metrics.Enabled {
		t.Fatal("expected metrics disabled")
	}
	if cfg.Metrics.Port != 8080 {
		t.Fatalf("expected metrics port 8080, got %d", cfg.Metrics.Port)
	}
}

func TestLoad_EnvVarExpansion(t *testing.T) {
	t.Setenv("SMQ_TEST_BOT_TOKEN", "xoxb-from-env")
	t.Setenv("SMQ_TEST_APP_TOKEN", "xapp-from-env")

	yamlContent := `
slack:
  bot_token: "${SMQ_TEST_BOT_TOKEN}"
  app_token: "${SMQ_TEST_APP_TOKEN}"
`
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "env-config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Slack.BotToken != "xoxb-from-env" {
		t.Fatalf("expected bot_token 'xoxb-from-env', got %q", cfg.Slack.BotToken)
	}
	if cfg.Slack.AppToken != "xapp-from-env" {
		t.Fatalf("expected app_token 'xapp-from-env', got %q", cfg.Slack.AppToken)
	}
}

func TestLoad_FileNotFound(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Fatal("expected error for nonexistent config file")
	}
}

func TestLoad_InvalidYAML(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "bad.yaml")
	if err := os.WriteFile(cfgPath, []byte("{{{{invalid yaml"), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := Load(cfgPath)
	if err == nil {
		t.Fatal("expected error for invalid YAML")
	}
}

func TestLoad_PartialConfig_DefaultsFill(t *testing.T) {
	// Only specify a few fields; the rest should use defaults.
	yamlContent := `
broker:
  max_attempts: 10
`
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "partial.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Broker.MaxAttempts != 10 {
		t.Fatalf("expected max_attempts 10, got %d", cfg.Broker.MaxAttempts)
	}
	// Defaults should still be present for unspecified fields.
	if cfg.Broker.ClaimTimeout != 60*time.Second {
		t.Fatalf("expected default claim timeout, got %v", cfg.Broker.ClaimTimeout)
	}
	if cfg.Metrics.Port != 9090 {
		t.Fatalf("expected default metrics port, got %d", cfg.Metrics.Port)
	}
}
