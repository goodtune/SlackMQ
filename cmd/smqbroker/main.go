package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/garysassano/slackmq/config"
	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/control"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/garysassano/slackmq/pkg/web"
	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

var version = "dev"

func main() {
	configPath := flag.String("config", "smqbroker.yaml", "path to config file")
	flag.Parse()

	// Load configuration.
	cfg, err := config.Load(*configPath)
	if err != nil {
		if os.IsNotExist(err) {
			cfg = config.Default()
		} else {
			logger := zerolog.New(os.Stderr).With().Timestamp().Logger()
			logger.Fatal().Err(err).Msg("failed to load config")
		}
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

	// Create Slack API client (bot token for Web API calls).
	slackClient := slack.New(
		cfg.Slack.BotToken,
		slack.OptionAppLevelToken(cfg.Slack.AppToken),
	)

	// Create Socket Mode client.
	smClient := socketmode.New(
		slackClient,
		socketmode.OptionLog(newSocketModeLogger(logger)),
	)

	// Create and start broker.
	b := broker.New(cfg, slackClient, store, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("failed to start broker")
	}

	// Create control-plane handler.
	ctrl := control.NewHandler(slackClient, b.EventBus(), store, cfg.Control.Channel)

	// Create and start web server in a goroutine (only if metrics/web enabled).
	var webServer *web.Server
	if cfg.Metrics.Enabled {
		web.Version = version
		webServer = web.NewServer(b, store, b.EventBus(), cfg.Metrics.Port)
		go func() {
			if err := webServer.Start(ctx); err != nil {
				logger.Error().Err(err).Msg("web server error")
			}
		}()
	}

	// Start Socket Mode client in a goroutine.
	go func() {
		if err := smClient.RunContext(ctx); err != nil {
			logger.Error().Err(err).Msg("socket mode error")
		}
	}()

	// Process Socket Mode events in a goroutine.
	go func() {
		for evt := range smClient.Events {
			handleSocketModeEvent(ctx, smClient, evt, b, ctrl, logger)
		}
	}()

	logger.Info().Int("metrics_port", cfg.Metrics.Port).Msg("smqbroker started")

	// Wait for shutdown signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	sig := <-sigCh
	logger.Info().Str("signal", sig.String()).Msg("received shutdown signal")

	// Cancel the root context to stop all goroutines.
	cancel()

	if webServer != nil {
		if err := webServer.Shutdown(context.Background()); err != nil {
			logger.Error().Err(err).Msg("web server shutdown error")
		}
	}

	if err := b.Shutdown(context.Background()); err != nil {
		logger.Error().Err(err).Msg("broker shutdown error")
	}

	if err := store.Close(); err != nil {
		logger.Error().Err(err).Msg("state store close error")
	}

	logger.Info().Msg("smqbroker exited")
}

// handleSocketModeEvent dispatches a single Socket Mode event to the
// appropriate broker or control-plane handler.
func handleSocketModeEvent(
	ctx context.Context,
	smClient *socketmode.Client,
	evt socketmode.Event,
	b *broker.Broker,
	ctrl *control.Handler,
	logger zerolog.Logger,
) {
	switch evt.Type {
	case socketmode.EventTypeEventsAPI:
		eventsAPIEvent, ok := evt.Data.(slackevents.EventsAPIEvent)
		if !ok {
			return
		}
		// Acknowledge immediately.
		smClient.Ack(*evt.Request)

		handleEventsAPI(ctx, eventsAPIEvent, b, ctrl, logger)

	case socketmode.EventTypeSlashCommand:
		cmd, ok := evt.Data.(slack.SlashCommand)
		if !ok {
			return
		}
		resp, err := ctrl.HandleSlashCommand(cmd)
		if err != nil {
			logger.Error().Err(err).Str("command", cmd.Command).Msg("slash command error")
			smClient.Ack(*evt.Request)
			return
		}
		// Acknowledge with optional response payload.
		if resp != nil {
			smClient.Ack(*evt.Request, resp)
		} else {
			smClient.Ack(*evt.Request)
		}

	case socketmode.EventTypeInteractive:
		callback, ok := evt.Data.(slack.InteractionCallback)
		if !ok {
			return
		}
		// Acknowledge immediately.
		smClient.Ack(*evt.Request)

		if err := ctrl.HandleInteraction(callback); err != nil {
			logger.Error().Err(err).Str("type", string(callback.Type)).Msg("interaction error")
		}

	default:
		// Ignore other event types (hello, connecting, etc.).
	}
}

// handleEventsAPI dispatches Events API inner events to the broker or
// control-plane handler.
func handleEventsAPI(
	ctx context.Context,
	event slackevents.EventsAPIEvent,
	b *broker.Broker,
	ctrl *control.Handler,
	logger zerolog.Logger,
) {
	innerEvent := event.InnerEvent
	switch ev := innerEvent.Data.(type) {
	case *slackevents.MessageEvent:
		// Only handle new messages (no subtype = user-posted message).
		if ev.SubType != "" {
			return
		}
		if err := b.HandleMessage(ctx, ev.Channel, ev.TimeStamp, ev.Text); err != nil {
			logger.Error().Err(err).
				Str("channel", ev.Channel).
				Str("ts", ev.TimeStamp).
				Msg("handle message error")
		}

	case *slackevents.ReactionAddedEvent:
		if err := b.HandleReactionAdded(ctx, ev.Item.Channel, ev.Item.Timestamp, ev.Reaction, ev.User); err != nil {
			logger.Error().Err(err).
				Str("channel", ev.Item.Channel).
				Str("reaction", ev.Reaction).
				Msg("handle reaction_added error")
		}

	case *slackevents.ReactionRemovedEvent:
		if err := b.HandleReactionRemoved(ctx, ev.Item.Channel, ev.Item.Timestamp, ev.Reaction, ev.User); err != nil {
			logger.Error().Err(err).
				Str("channel", ev.Item.Channel).
				Str("reaction", ev.Reaction).
				Msg("handle reaction_removed error")
		}

	case *slackevents.AppHomeOpenedEvent:
		if err := ctrl.HandleAppHomeOpened(ev.User); err != nil {
			logger.Error().Err(err).
				Str("user", ev.User).
				Msg("handle app_home_opened error")
		}
	}
}

// socketModeLogger adapts zerolog to the socketmode logger interface.
type socketModeLogger struct {
	logger zerolog.Logger
}

func newSocketModeLogger(l zerolog.Logger) *socketModeLogger {
	return &socketModeLogger{logger: l.With().Str("component", "socketmode").Logger()}
}

func (l *socketModeLogger) Output(calldepth int, s string) error {
	l.logger.Debug().Msg(s)
	return nil
}
