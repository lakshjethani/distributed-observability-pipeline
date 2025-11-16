package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/Shopify/sarama"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
)

type HandlerFunc func(ctx context.Context, e *Event) error

type Consumer struct {
	group sarama.ConsumerGroup
	cfg   config.KafkaConfig
}

func NewConsumer(cfg config.KafkaConfig) (*Consumer, error) {
	sCfg := sarama.NewConfig()
	sCfg.ClientID = cfg.ClientID
	sCfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	sCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	sCfg.Version = sarama.V2_5_0_0

	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.ConsumerGroup, sCfg)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		group: group,
		cfg:   cfg,
	}, nil
}

func (c *Consumer) Close() error {
	return c.group.Close()
}

type consumerGroupHandler struct {
	ctx     context.Context
	handler HandlerFunc
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *consumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			var e Event
			if err := json.Unmarshal(msg.Value, &e); err != nil {
				logging.Error("failed to unmarshal event: %v", err)
				sess.MarkMessage(msg, "")
				continue
			}

			if err := h.handler(h.ctx, &e); err != nil {
				logging.Error("handler error: %v", err)
				// do not mark message; it will be retried
				time.Sleep(500 * time.Millisecond)
				continue
			}

			sess.MarkMessage(msg, "")
		case <-h.ctx.Done():
			return nil
		}
	}
}

func (c *Consumer) Consume(ctx context.Context, topics []string, handler HandlerFunc) error {
	h := &consumerGroupHandler{
		ctx:     ctx,
		handler: handler,
	}

	for {
		if err := c.group.Consume(ctx, topics, h); err != nil {
			if errors.Is(err, sarama.ErrClosedConsumerGroup) || ctx.Err() != nil {
				return nil
			}
			logging.Error("consumer error: %v", err)
			time.Sleep(time.Second)
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

