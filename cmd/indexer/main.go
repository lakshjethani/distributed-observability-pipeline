package main

import (
	"context"
	"os/signal"
	"syscall"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/elasticsearch"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/kafka"
)

const serviceName = "indexer"

func main() {
	logging.Init(serviceName)

	kCfg := config.LoadKafkaConfig(serviceName)
	consumer, err := kafka.NewConsumer(kCfg)
	if err != nil {
		logging.Fatal("failed to create consumer: %v", err)
	}
	defer consumer.Close()

	esCfg := config.LoadElasticsearchConfig()
	esClient, err := elasticsearch.NewClient(esCfg)
	if err != nil {
		logging.Fatal("failed to create elasticsearch client: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	topics := []string{kCfg.TracesTopic, kCfg.LogsTopic}
	logging.Info("starting indexer consumer on topics: %v", topics)

	if err := consumer.Consume(ctx, topics, func(ctx context.Context, e *kafka.Event) error {
		return esClient.IndexEvent(ctx, *e)
	}); err != nil {
		logging.Fatal("consumer exited with error: %v", err)
	}
}

