package kafka

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Shopify/sarama"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
)

type Producer struct {
	async sarama.AsyncProducer
	cfg   config.KafkaConfig
}

type Event struct {
	Type      string                 `json:"type"`
	Timestamp time.Time              `json:"timestamp"`
	TraceID   string                 `json:"trace_id,omitempty"`
	SpanID    string                 `json:"span_id,omitempty"`
	Severity  string                 `json:"severity,omitempty"`
	Service   string                 `json:"service,omitempty"`
	Name      string                 `json:"name,omitempty"`
	Attrs     map[string]any         `json:"attrs,omitempty"`
	Resource  map[string]any         `json:"resource,omitempty"`
	Body      map[string]any         `json:"body,omitempty"`
	Raw       map[string]any         `json:"raw,omitempty"`
}

func NewProducer(cfg config.KafkaConfig) (*Producer, error) {
	sCfg := sarama.NewConfig()
	sCfg.ClientID = cfg.ClientID
	sCfg.Producer.Return.Errors = true
	sCfg.Producer.Return.Successes = false
	sCfg.Producer.RequiredAcks = sarama.WaitForLocal
	sCfg.Producer.Retry.Max = 10
	sCfg.Producer.Compression = sarama.CompressionSnappy
	sCfg.Producer.Idempotent = true

	async, err := sarama.NewAsyncProducer(cfg.Brokers, sCfg)
	if err != nil {
		return nil, err
	}

	p := &Producer{
		async: async,
		cfg:   cfg,
	}

	go func() {
		for err := range async.Errors() {
			logging.Error("kafka producer error: %v", err)
		}
	}()

	return p, nil
}

func (p *Producer) Close() error {
	return p.async.Close()
}

func (p *Producer) sendEvent(ctx context.Context, topic string, key string, e Event) error {
	value, err := json.Marshal(e)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(value),
	}

	select {
	case p.async.Input() <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Producer) SendTrace(ctx context.Context, e Event) error {
	return p.sendEvent(ctx, p.cfg.TracesTopic, e.TraceID, e)
}

func (p *Producer) SendLog(ctx context.Context, e Event) error {
	return p.sendEvent(ctx, p.cfg.LogsTopic, e.TraceID, e)
}

