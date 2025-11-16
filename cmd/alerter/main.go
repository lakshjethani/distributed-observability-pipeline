package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/kafka"
)

const serviceName = "alerter"

type errorStats struct {
	sync.Mutex
	errors   int
	total    int
	window   time.Duration
	lastTrim time.Time
}

func newErrorStats(window time.Duration) *errorStats {
	return &errorStats{
		window:   window,
		lastTrim: time.Now(),
	}
}

func (s *errorStats) record(severity string) {
	s.Lock()
	defer s.Unlock()
	s.total++
	if severity == "ERROR" || severity == "FATAL" || severity == "PANIC" {
		s.errors++
	}
}

func (s *errorStats) rate() float64 {
	s.Lock()
	defer s.Unlock()
	if s.total == 0 {
		return 0
	}
	return float64(s.errors) / float64(s.total)
}

func (s *errorStats) reset() {
	s.Lock()
	defer s.Unlock()
	s.errors = 0
	s.total = 0
	s.lastTrim = time.Now()
}

func main() {
	logging.Init(serviceName)

	kCfg := config.LoadKafkaConfig(serviceName)
	consumer, err := kafka.NewConsumer(kCfg)
	if err != nil {
		logging.Fatal("failed to create consumer: %v", err)
	}
	defer consumer.Close()

	aCfg := config.LoadAlertingConfig()
	stats := newErrorStats(aCfg.Window)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		ticker := time.NewTicker(aCfg.Window)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				rate := stats.rate()
				if rate >= aCfg.ErrorRateThresh {
					logging.Error("high error rate detected: %.2f", rate)
					if aCfg.WebhookURL != "" {
						sendAlert(aCfg.WebhookURL, rate)
					}
				}
				stats.reset()
			case <-ctx.Done():
				return
			}
		}
	}()

	logging.Info("starting alerter on logs topic: %s", kCfg.LogsTopic)

	if err := consumer.Consume(ctx, []string{kCfg.LogsTopic}, func(ctx context.Context, e *kafka.Event) error {
		stats.record(e.Severity)
		return nil
	}); err != nil {
		logging.Fatal("alerter consumer exited with error: %v", err)
	}
}

func sendAlert(webhook string, rate float64) {
	payload := map[string]any{
		"message":        "High error rate detected in observability pipeline",
		"error_rate":     rate,
		"threshold_exceeded": true,
		"timestamp":      time.Now().UTC().Format(time.RFC3339Nano),
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(payload); err != nil {
		logging.Error("failed to encode alert payload: %v", err)
		return
	}

	resp, err := http.Post(webhook, "application/json", &buf)
	if err != nil {
		logging.Error("alert webhook request failed: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		logging.Error("alert webhook returned status %d", resp.StatusCode)
	}
}

