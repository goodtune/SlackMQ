package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds all configuration for the SlackMQ broker.
type Config struct {
	Slack   SlackConfig   `yaml:"slack"`
	Broker  BrokerConfig  `yaml:"broker"`
	State   StateConfig   `yaml:"state"`
	Control ControlConfig `yaml:"control"`
	Logging LoggingConfig `yaml:"logging"`
	Metrics MetricsConfig `yaml:"metrics"`
}

// SlackConfig holds Slack API connection settings.
type SlackConfig struct {
	BotToken   string `yaml:"bot_token"`
	AppToken   string `yaml:"app_token"`
	SocketMode bool   `yaml:"socket_mode"`
}

// BrokerConfig holds core broker operational parameters.
type BrokerConfig struct {
	PollInterval      time.Duration `yaml:"poll_interval"`
	ClaimTimeout      time.Duration `yaml:"claim_timeout"`
	ProcessingTimeout time.Duration `yaml:"processing_timeout"`
	MaxAttempts       int           `yaml:"max_attempts"`
}

// StateConfig selects and configures the persistence backend.
type StateConfig struct {
	Driver string       `yaml:"driver"`
	SQLite SQLiteConfig `yaml:"sqlite"`
}

// SQLiteConfig holds SQLite-specific settings.
type SQLiteConfig struct {
	Path string `yaml:"path"`
}

// ControlConfig holds settings for the control channel and operational features.
type ControlConfig struct {
	Channel       string             `yaml:"channel"`
	DailyDigest   DigestConfig       `yaml:"daily_digest"`
	StallWarnings StallConfig        `yaml:"stall_warnings"`
	AppHome       AppHomeConfig      `yaml:"app_home"`
	Bookmarks     BookmarkConfig     `yaml:"bookmarks"`
	Notifications NotificationConfig `yaml:"notifications"`
}

// DigestConfig controls the daily digest feature.
type DigestConfig struct {
	Enabled  bool   `yaml:"enabled"`
	Time     string `yaml:"time"`
	Timezone string `yaml:"timezone"`
}

// StallConfig controls consumer stall warnings.
type StallConfig struct {
	Enabled      bool `yaml:"enabled"`
	ThresholdPct int  `yaml:"threshold_pct"`
}

// AppHomeConfig controls the Slack App Home tab.
type AppHomeConfig struct {
	Enabled       bool `yaml:"enabled"`
	RefreshOnOpen bool `yaml:"refresh_on_open"`
}

// BookmarkConfig holds URLs for channel bookmarks.
type BookmarkConfig struct {
	PrometheusURL string `yaml:"prometheus_url"`
	DocsURL       string `yaml:"docs_url"`
	ConfigURL     string `yaml:"config_url"`
}

// NotificationConfig controls which events trigger control channel notifications.
type NotificationConfig struct {
	DeadLetter          bool `yaml:"dead_letter"`
	SubscriptionChanges bool `yaml:"subscription_changes"`
	BrokerLifecycle     bool `yaml:"broker_lifecycle"`
	ConsumerStalls      bool `yaml:"consumer_stalls"`
}

// LoggingConfig holds logging settings.
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// MetricsConfig controls the Prometheus metrics endpoint.
type MetricsConfig struct {
	Enabled bool `yaml:"enabled"`
	Port    int  `yaml:"port"`
}

// Load reads a YAML config file, expands environment variables, and returns
// a parsed Config. Environment variable references like ${VAR} in the YAML
// are expanded before parsing.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	// Expand environment variable references.
	expanded := os.ExpandEnv(string(data))

	cfg := Default()
	if err := yaml.Unmarshal([]byte(expanded), cfg); err != nil {
		return nil, fmt.Errorf("parse config file: %w", err)
	}

	return cfg, nil
}

// Default returns a Config with sensible default values.
func Default() *Config {
	return &Config{
		Slack: SlackConfig{
			SocketMode: true,
		},
		Broker: BrokerConfig{
			PollInterval:      5 * time.Second,
			ClaimTimeout:      60 * time.Second,
			ProcessingTimeout: 300 * time.Second,
			MaxAttempts:       3,
		},
		State: StateConfig{
			Driver: "sqlite",
			SQLite: SQLiteConfig{
				Path: "./smqbroker.db",
			},
		},
		Control: ControlConfig{
			Channel: "#smq-ctrl",
			DailyDigest: DigestConfig{
				Enabled:  true,
				Time:     "09:00",
				Timezone: "Australia/Sydney",
			},
			StallWarnings: StallConfig{
				Enabled:      true,
				ThresholdPct: 80,
			},
			AppHome: AppHomeConfig{
				Enabled:       true,
				RefreshOnOpen: true,
			},
			Notifications: NotificationConfig{
				DeadLetter:          true,
				SubscriptionChanges: true,
				BrokerLifecycle:     true,
				ConsumerStalls:      true,
			},
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
		Metrics: MetricsConfig{
			Enabled: true,
			Port:    9090,
		},
	}
}
