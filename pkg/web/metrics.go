package web

import (
	"time"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds Prometheus counters, histograms, and gauges for the broker.
type Metrics struct {
	messagesPublished    *prometheus.CounterVec
	messagesDelivered    *prometheus.CounterVec
	messagesAcked        *prometheus.CounterVec
	messagesNacked       *prometheus.CounterVec
	messagesDeadLettered *prometheus.CounterVec
	messagesRedelivered  *prometheus.CounterVec
	deliveryLatency      *prometheus.HistogramVec
	processingDuration   *prometheus.HistogramVec
	activeDeliveries     *prometheus.GaugeVec
}

// NewMetrics creates and registers all Prometheus metrics.
func NewMetrics() *Metrics {
	m := &Metrics{
		messagesPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_published_total",
			Help: "Total messages published to topics.",
		}, []string{"topic_channel"}),
		messagesDelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_delivered_total",
			Help: "Total messages delivered to queues.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesAcked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_acked_total",
			Help: "Total messages acknowledged.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesNacked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_nacked_total",
			Help: "Total messages negatively acknowledged.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesDeadLettered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_dead_lettered_total",
			Help: "Total messages sent to dead-letter queues.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesRedelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_redelivered_total",
			Help: "Total messages redelivered.",
		}, []string{"topic_channel", "queue_channel"}),
		deliveryLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "slackmq_delivery_latency_seconds",
			Help:    "Latency from publish to delivery.",
			Buckets: prometheus.DefBuckets,
		}, []string{"topic_channel", "queue_channel"}),
		processingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "slackmq_processing_duration_seconds",
			Help:    "Time from delivery to ACK/NACK.",
			Buckets: prometheus.DefBuckets,
		}, []string{"topic_channel", "queue_channel"}),
		activeDeliveries: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "slackmq_active_deliveries",
			Help: "Number of currently in-flight deliveries.",
		}, []string{"topic_channel", "queue_channel"}),
	}

	prometheus.MustRegister(
		m.messagesPublished,
		m.messagesDelivered,
		m.messagesAcked,
		m.messagesNacked,
		m.messagesDeadLettered,
		m.messagesRedelivered,
		m.deliveryLatency,
		m.processingDuration,
		m.activeDeliveries,
	)

	return m
}

// newMetricsWithRegistry creates metrics registered against a custom registry
// (useful for testing to avoid global state conflicts).
func newMetricsWithRegistry(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		messagesPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_published_total",
			Help: "Total messages published to topics.",
		}, []string{"topic_channel"}),
		messagesDelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_delivered_total",
			Help: "Total messages delivered to queues.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesAcked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_acked_total",
			Help: "Total messages acknowledged.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesNacked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_nacked_total",
			Help: "Total messages negatively acknowledged.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesDeadLettered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_dead_lettered_total",
			Help: "Total messages sent to dead-letter queues.",
		}, []string{"topic_channel", "queue_channel"}),
		messagesRedelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "slackmq_messages_redelivered_total",
			Help: "Total messages redelivered.",
		}, []string{"topic_channel", "queue_channel"}),
		deliveryLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "slackmq_delivery_latency_seconds",
			Help:    "Latency from publish to delivery.",
			Buckets: prometheus.DefBuckets,
		}, []string{"topic_channel", "queue_channel"}),
		processingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "slackmq_processing_duration_seconds",
			Help:    "Time from delivery to ACK/NACK.",
			Buckets: prometheus.DefBuckets,
		}, []string{"topic_channel", "queue_channel"}),
		activeDeliveries: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "slackmq_active_deliveries",
			Help: "Number of currently in-flight deliveries.",
		}, []string{"topic_channel", "queue_channel"}),
	}

	reg.MustRegister(
		m.messagesPublished,
		m.messagesDelivered,
		m.messagesAcked,
		m.messagesNacked,
		m.messagesDeadLettered,
		m.messagesRedelivered,
		m.deliveryLatency,
		m.processingDuration,
		m.activeDeliveries,
	)

	return m
}

// HandleEvent updates Prometheus metrics based on the event type.
func (m *Metrics) HandleEvent(event broker.Event) {
	topic := event.TopicChannel
	queue := event.QueueChannel

	switch event.Type {
	case broker.EventPublished:
		m.messagesPublished.WithLabelValues(topic).Inc()

	case broker.EventDelivered:
		m.messagesDelivered.WithLabelValues(topic, queue).Inc()
		m.activeDeliveries.WithLabelValues(topic, queue).Inc()
		// Record delivery latency if timestamp info is available.
		if !event.Timestamp.IsZero() {
			latency := time.Since(event.Timestamp).Seconds()
			if latency > 0 {
				m.deliveryLatency.WithLabelValues(topic, queue).Observe(latency)
			}
		}

	case broker.EventAcked:
		m.messagesAcked.WithLabelValues(topic, queue).Inc()
		m.activeDeliveries.WithLabelValues(topic, queue).Dec()
		// Use processing_duration_seconds from event detail if provided by the broker,
		// rather than computing time.Since(event.Timestamp) which measures time since
		// the event was created, not the actual processing duration.
		if event.Detail != nil {
			if d, ok := event.Detail["processing_duration_seconds"].(float64); ok && d > 0 {
				m.processingDuration.WithLabelValues(topic, queue).Observe(d)
			}
		}

	case broker.EventNacked:
		m.messagesNacked.WithLabelValues(topic, queue).Inc()
		m.activeDeliveries.WithLabelValues(topic, queue).Dec()

	case broker.EventDeadLettered:
		m.messagesDeadLettered.WithLabelValues(topic, queue).Inc()

	case broker.EventRedelivered:
		m.messagesRedelivered.WithLabelValues(topic, queue).Inc()
	}
}
