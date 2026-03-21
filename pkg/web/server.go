package web

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"net/http"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/garysassano/slackmq/pkg/state"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//go:embed static/*
var staticFS embed.FS

// Version is the broker version, set via -ldflags at build time.
var Version = "dev"

// Server is the SlackMQ web dashboard HTTP server.
type Server struct {
	broker     *broker.Broker
	store      state.Store
	bus        *broker.EventBus
	sse        *SSEBroadcaster
	metrics    *Metrics
	httpServer *http.Server
	mux        *http.ServeMux
}

// NewServer creates a new web dashboard server.
func NewServer(b *broker.Broker, store state.Store, bus *broker.EventBus, port int) *Server {
	s := &Server{
		broker:  b,
		store:   store,
		bus:     bus,
		sse:     NewSSEBroadcaster(),
		metrics: NewMetrics(),
		mux:     http.NewServeMux(),
	}

	s.registerRoutes()

	s.httpServer = &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: s.mux,
	}

	return s
}

// newServerForTest creates a server using a custom mux and registry, without
// starting the HTTP listener. Useful for tests via httptest.
func newServerForTest(b *broker.Broker, store state.Store, bus *broker.EventBus) *Server {
	s := &Server{
		broker: b,
		store:  store,
		bus:    bus,
		sse:    NewSSEBroadcaster(),
		mux:    http.NewServeMux(),
	}
	// metrics will be nil for test servers; the /metrics endpoint is tested
	// separately via the real promhttp handler.
	s.registerRoutesForTest()
	return s
}

func (s *Server) registerRoutes() {
	// Dashboard — serve index.html from embedded static dir.
	staticSub, _ := fs.Sub(staticFS, "static")
	s.mux.Handle("GET /", http.FileServer(http.FS(staticSub)))

	// SSE events.
	s.mux.Handle("GET /events", s.sse)

	// REST API.
	s.mux.HandleFunc("GET /api/topology", s.handleTopology)
	s.mux.HandleFunc("GET /api/stats", s.handleStats)
	s.mux.HandleFunc("POST /api/queues/", s.handleQueueAction)

	// Prometheus metrics.
	s.mux.Handle("GET /metrics", promhttp.Handler())
}

func (s *Server) registerRoutesForTest() {
	staticSub, _ := fs.Sub(staticFS, "static")
	s.mux.Handle("GET /", http.FileServer(http.FS(staticSub)))
	s.mux.Handle("GET /events", s.sse)
	s.mux.HandleFunc("GET /api/topology", s.handleTopology)
	s.mux.HandleFunc("GET /api/stats", s.handleStats)
	s.mux.HandleFunc("POST /api/queues/", s.handleQueueAction)
	s.mux.Handle("GET /metrics", promhttp.Handler())
}

// handleQueueAction routes POST /api/queues/{queueID}/pause and /resume.
func (s *Server) handleQueueAction(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case len(path) > len("/api/queues/") && pathEndsWith(path, "/pause"):
		s.handlePause(w, r)
	case len(path) > len("/api/queues/") && pathEndsWith(path, "/resume"):
		s.handleResume(w, r)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func pathEndsWith(path, suffix string) bool {
	return len(path) >= len(suffix) && path[len(path)-len(suffix):] == suffix
}

// Start starts the HTTP server and the SSE broadcaster. Blocks until ctx
// is cancelled or the server returns an error.
func (s *Server) Start(ctx context.Context) error {
	// Start the SSE broadcaster in the background.
	go s.sse.Run(ctx, s.bus)

	// Start the metrics event consumer in the background.
	if s.metrics != nil {
		go s.runMetricsConsumer(ctx)
	}

	// Start HTTP server.
	errCh := make(chan error, 1)
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		return s.Shutdown(context.Background())
	case err := <-errCh:
		return err
	}
}

// Shutdown gracefully shuts down the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

// runMetricsConsumer subscribes to the event bus and updates Prometheus metrics.
func (s *Server) runMetricsConsumer(ctx context.Context) {
	ch := s.bus.Subscribe("prometheus-metrics", 256)
	defer s.bus.Unsubscribe("prometheus-metrics")

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-ch:
			if !ok {
				return
			}
			s.metrics.HandleEvent(event)
		}
	}
}

// ServeHTTP allows the server to be used directly as an http.Handler (useful
// for tests with httptest.NewServer).
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}
