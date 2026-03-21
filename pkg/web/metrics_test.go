package web

import (
	"testing"
	"time"

	"github.com/garysassano/slackmq/pkg/broker"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// testMetrics creates Metrics registered against an isolated registry.
func testMetrics(t *testing.T) (*Metrics, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := newMetricsWithRegistry(reg)
	return m, reg
}

func TestMetricsPublished(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventPublished,
		TopicChannel: "C_TOPIC",
	})

	val := counterValue(t, m.messagesPublished, "C_TOPIC")
	if val != 1 {
		t.Fatalf("expected published=1, got %f", val)
	}
}

func TestMetricsDelivered(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventDelivered,
		Timestamp:    time.Now().UTC(),
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})

	val := counterValue(t, m.messagesDelivered, "C_TOPIC", "C_QUEUE")
	if val != 1 {
		t.Fatalf("expected delivered=1, got %f", val)
	}

	gauge := gaugeValue(t, m.activeDeliveries, "C_TOPIC", "C_QUEUE")
	if gauge != 1 {
		t.Fatalf("expected active_deliveries=1, got %f", gauge)
	}
}

func TestMetricsAcked(t *testing.T) {
	m, _ := testMetrics(t)

	// Deliver first to set gauge to 1.
	m.HandleEvent(broker.Event{
		Type:         broker.EventDelivered,
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})
	m.HandleEvent(broker.Event{
		Type:         broker.EventAcked,
		Timestamp:    time.Now().UTC(),
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})

	val := counterValue(t, m.messagesAcked, "C_TOPIC", "C_QUEUE")
	if val != 1 {
		t.Fatalf("expected acked=1, got %f", val)
	}

	gauge := gaugeValue(t, m.activeDeliveries, "C_TOPIC", "C_QUEUE")
	if gauge != 0 {
		t.Fatalf("expected active_deliveries=0 after ack, got %f", gauge)
	}
}

func TestMetricsNacked(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventDelivered,
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})
	m.HandleEvent(broker.Event{
		Type:         broker.EventNacked,
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})

	val := counterValue(t, m.messagesNacked, "C_TOPIC", "C_QUEUE")
	if val != 1 {
		t.Fatalf("expected nacked=1, got %f", val)
	}

	gauge := gaugeValue(t, m.activeDeliveries, "C_TOPIC", "C_QUEUE")
	if gauge != 0 {
		t.Fatalf("expected active_deliveries=0 after nack, got %f", gauge)
	}
}

func TestMetricsDeadLettered(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventDeadLettered,
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})

	val := counterValue(t, m.messagesDeadLettered, "C_TOPIC", "C_QUEUE")
	if val != 1 {
		t.Fatalf("expected dead_lettered=1, got %f", val)
	}
}

func TestMetricsRedelivered(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventRedelivered,
		TopicChannel: "C_TOPIC",
		QueueChannel: "C_QUEUE",
	})

	val := counterValue(t, m.messagesRedelivered, "C_TOPIC", "C_QUEUE")
	if val != 1 {
		t.Fatalf("expected redelivered=1, got %f", val)
	}
}

func TestMetricsLabels(t *testing.T) {
	m, _ := testMetrics(t)

	m.HandleEvent(broker.Event{
		Type:         broker.EventDelivered,
		TopicChannel: "C_ORDERS",
		QueueChannel: "C_BILLING",
	})
	m.HandleEvent(broker.Event{
		Type:         broker.EventDelivered,
		TopicChannel: "C_ORDERS",
		QueueChannel: "C_ANALYTICS",
	})

	billing := counterValue(t, m.messagesDelivered, "C_ORDERS", "C_BILLING")
	analytics := counterValue(t, m.messagesDelivered, "C_ORDERS", "C_ANALYTICS")

	if billing != 1 {
		t.Fatalf("expected billing delivered=1, got %f", billing)
	}
	if analytics != 1 {
		t.Fatalf("expected analytics delivered=1, got %f", analytics)
	}
}

// --- Test helpers ---

func counterValue(t *testing.T, cv *prometheus.CounterVec, labels ...string) float64 {
	t.Helper()
	counter, err := cv.GetMetricWithLabelValues(labels...)
	if err != nil {
		t.Fatalf("get counter metric: %v", err)
	}
	m := &dto.Metric{}
	if err := counter.Write(m); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	return m.GetCounter().GetValue()
}

func gaugeValue(t *testing.T, gv *prometheus.GaugeVec, labels ...string) float64 {
	t.Helper()
	gauge, err := gv.GetMetricWithLabelValues(labels...)
	if err != nil {
		t.Fatalf("get gauge metric: %v", err)
	}
	m := &dto.Metric{}
	if err := gauge.Write(m); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	return m.GetGauge().GetValue()
}
