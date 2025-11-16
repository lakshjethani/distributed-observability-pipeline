package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/kafka"
)

const serviceName = "collector"

// TraceBatch is a simplified, OTLP-inspired JSON format for trace data.
// It is compatible with typical OpenTelemetry exporters when using custom HTTP exporters
// or small translation layers.
type TraceBatch struct {
	Resource map[string]any `json:"resource"`
	Spans    []TraceSpan    `json:"spans"`
}

type TraceSpan struct {
	TraceID string                 `json:"trace_id"`
	SpanID  string                 `json:"span_id"`
	Name    string                 `json:"name"`
	Attrs   map[string]any         `json:"attrs"`
}

// LogBatch is a simplified, OTLP-inspired JSON format for log data.
type LogBatch struct {
	Resource map[string]any `json:"resource"`
	Logs     []LogRecord    `json:"logs"`
}

type LogRecord struct {
	TraceID  string                 `json:"trace_id"`
	SpanID   string                 `json:"span_id"`
	Severity string                 `json:"severity"`
	Body     map[string]any         `json:"body"`
	Attrs    map[string]any         `json:"attrs"`
}

func main() {
	logging.Init(serviceName)

	kCfg := config.LoadKafkaConfig(serviceName)
	producer, err := kafka.NewProducer(kCfg)
	if err != nil {
		logging.Fatal("failed to create kafka producer: %v", err)
	}
	defer producer.Close()

	mux := http.NewServeMux()
	mux.Handle("/v1/traces", traceHandler(producer))
	mux.Handle("/v1/logs", logHandler(producer))

	server := &http.Server{
		Addr:    ":4318",
		Handler: mux,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logging.Info("collector HTTP listening on :4318")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logging.Fatal("HTTP server failed: %v", err)
		}
	}()

	<-ctx.Done()
	logging.Info("shutting down collector")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logging.Error("error during HTTP server shutdown: %v", err)
	}
}

func traceHandler(producer *kafka.Producer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var batch TraceBatch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}

		ctx := r.Context()
		now := time.Now()
		serviceName, _ := batch.Resource["service.name"].(string)

		for _, span := range batch.Spans {
			event := kafka.Event{
				Type:      "trace",
				Timestamp: now,
				TraceID:   span.TraceID,
				SpanID:    span.SpanID,
				Name:      span.Name,
				Service:   serviceName,
				Attrs:     span.Attrs,
				Resource:  batch.Resource,
			}
			if err := producer.SendTrace(ctx, event); err != nil {
				logging.Error("failed to send trace event to Kafka: %v", err)
			}
		}

		w.WriteHeader(http.StatusAccepted)
	}
}

func logHandler(producer *kafka.Producer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var batch LogBatch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}

		ctx := r.Context()
		now := time.Now()
		serviceName, _ := batch.Resource["service.name"].(string)

		for _, rec := range batch.Logs {
			event := kafka.Event{
				Type:      "log",
				Timestamp: now,
				TraceID:   rec.TraceID,
				SpanID:    rec.SpanID,
				Severity:  rec.Severity,
				Service:   serviceName,
				Attrs:     rec.Attrs,
				Resource:  batch.Resource,
				Body:      rec.Body,
			}
			if err := producer.SendLog(ctx, event); err != nil {
				logging.Error("failed to send log event to Kafka: %v", err)
			}
		}

		w.WriteHeader(http.StatusAccepted)
	}
}

