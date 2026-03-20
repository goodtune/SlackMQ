package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/garysassano/slackmq/config"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
)

func main() {
	configPath := flag.String("config", "smqbroker.yaml", "path to config file")
	flag.Parse()

	// Load configuration.
	cfg, err := config.Load(*configPath)
	if err != nil {
		// Fall back to defaults if no config file exists.
		cfg = config.Default()
	}

	// Set up zerolog.
	level, err := zerolog.ParseLevel(cfg.Logging.Level)
	if err != nil {
		level = zerolog.InfoLevel
	}
	zerolog.SetGlobalLevel(level)

	var logger zerolog.Logger
	if cfg.Logging.Format == "console" {
		logger = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr}).With().Timestamp().Logger()
	} else {
		logger = zerolog.New(os.Stderr).With().Timestamp().Logger()
	}

	// Open SQLite store.
	store, err := state.NewSQLiteStore(cfg.State.SQLite.Path)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to open state store")
	}

	// Create Slack client.
	slackClient := slack.New(cfg.Slack.BotToken)

	// Create and start broker.
	b := broker.New(cfg, slackClient, store, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("failed to start broker")
	}

	// NOTE: Socket Mode event loop will be wired here in the infra wave.
	// For now the broker runs idle, processing only redelivery sweeps.

	// Wait for shutdown signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	sig := <-sigCh
	logger.Info().Str("signal", sig.String()).Msg("received shutdown signal")

	if err := b.Shutdown(ctx); err != nil {
		logger.Error().Err(err).Msg("broker shutdown error")
	}

	if err := store.Close(); err != nil {
		logger.Error().Err(err).Msg("state store close error")
	}

	logger.Info().Msg("smqbroker exited")
}
