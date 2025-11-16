package config

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

type KafkaConfig struct {
	Brokers        []string
	TracesTopic    string
	LogsTopic      string
	ConsumerGroup  string
	ClientID       string
}

type ElasticsearchConfig struct {
	Address         string
	Username        string
	Password        string
	IndexTraces     string
	IndexLogs       string
	BulkSize        int
	BulkFlushPeriod time.Duration
}

type AlertingConfig struct {
	WebhookURL      string
	ErrorRateThresh float64
	Window          time.Duration
}

func getEnv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		i, err := strconv.Atoi(v)
		if err == nil {
			return i
		}
		log.Printf("invalid int for %s: %v", key, err)
	}
	return def
}

func getEnvFloat(key string, def float64) float64 {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err == nil {
			return f
		}
		log.Printf("invalid float for %s: %v", key, err)
	}
	return def
}

func getEnvDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err == nil {
			return d
		}
		log.Printf("invalid duration for %s: %v", key, err)
	}
	return def
}

func LoadKafkaConfig(defaultClientID string) KafkaConfig {
	return KafkaConfig{
		Brokers:       strings.Split(getEnv("KAFKA_BROKERS", "kafka:9092"), ","),
		TracesTopic:   getEnv("KAFKA_TOPIC_TRACES", "otel-traces"),
		LogsTopic:     getEnv("KAFKA_TOPIC_LOGS", "otel-logs"),
		ConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "observability-pipeline"),
		ClientID:      getEnv("KAFKA_CLIENT_ID", defaultClientID),
	}
}

func LoadElasticsearchConfig() ElasticsearchConfig {
	return ElasticsearchConfig{
		Address:         getEnv("ELASTICSEARCH_ADDR", "http://elasticsearch:9200"),
		Username:        os.Getenv("ELASTICSEARCH_USERNAME"),
		Password:        os.Getenv("ELASTICSEARCH_PASSWORD"),
		IndexTraces:     getEnv("ELASTICSEARCH_INDEX_TRACES", "otel-traces"),
		IndexLogs:       getEnv("ELASTICSEARCH_INDEX_LOGS", "otel-logs"),
		BulkSize:        getEnvInt("ELASTICSEARCH_BULK_SIZE", 5000),
		BulkFlushPeriod: getEnvDuration("ELASTICSEARCH_BULK_FLUSH_PERIOD", 5*time.Second),
	}
}

func LoadAlertingConfig() AlertingConfig {
	return AlertingConfig{
		WebhookURL:      os.Getenv("ALERT_WEBHOOK_URL"),
		ErrorRateThresh: getEnvFloat("ALERT_ERROR_RATE_THRESHOLD", 0.05),
		Window:          getEnvDuration("ALERT_WINDOW", 1*time.Minute),
	}
}

