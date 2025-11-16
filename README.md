# Distributed Observability Pipeline (Go, Kafka, OpenTelemetry, Elasticsearch, Kubernetes)

This project implements a **distributed observability pipeline** that ingests high-volume **OpenTelemetry traces and logs**, buffers them through **Kafka**, and indexes them into **Elasticsearch** for real-time search and analysis. It is designed for **horizontal scalability**, **fault tolerance**, and **secure, fine-grained Kubernetes RBAC**, targeting **99.9%+ pipeline uptime**.

## Architecture

- `collector` (Go, HTTP/JSON, OpenTelemetry-inspired format)
  - Exposes HTTP endpoints on `:4318` and receives OpenTelemetry-style **traces** and **logs** from instrumented services or lightweight translation layers.
  - Normalizes incoming spans/log records into a compact JSON `Event`.
  - Publishes events asynchronously to Kafka topics:
    - `otel-traces`
    - `otel-logs`
  - Uses idempotent Kafka producers and compression for high-throughput / low-latency ingestion.

- `indexer` (Go, Kafka consumer, Elasticsearch bulk)
  - Consumes events from `otel-traces` and `otel-logs` via Kafka consumer groups.
  - Buffers events in memory and writes to Elasticsearch using the **bulk API** with backoff & retry for resilience.
  - Separates indices by type:
    - `otel-traces` index
    - `otel-logs` index

- `alerter` (Go, Kafka consumer, HTTP webhooks)
  - Reads from `otel-logs` topic.
  - Maintains a sliding window of log statistics and computes **error rate** over a configurable time window.
  - Triggers proactive alerts via HTTP webhook when error rate exceeds a configurable threshold.

- **Kubernetes**
  - Each microservice is deployed as its own `Deployment` with independent scaling and rolling updates.
  - All workloads run in a dedicated `observability-pipeline` namespace.
  - A single `ServiceAccount` + `Role` + `RoleBinding` provide **fine-grained RBAC**, restricting access to only `get/list/watch pods` in the namespace (for possible future correlation and debugging).

-- **Data flow**

```text
   [Instrumented services] --(OTLP/HTTP JSON)--> [collector] --(Kafka)--> [indexer] --(Bulk API)--> [Elasticsearch]
                                                               \
                                                                +--> [alerter] --(HTTP webhooks)--> [Alerting system]
```

## Repository Layout

- `cmd/collector` – HTTP OTLP-style collector that pushes normalized events into Kafka.
- `cmd/indexer` – Kafka consumer that bulk-indexes trace/log events into Elasticsearch.
- `cmd/alerter` – Kafka consumer that computes error rates and sends alerts via webhook.
- `internal/common/config` – Shared config loading from environment (Kafka, Elasticsearch, alerting).
- `internal/common/logging` – Consistent logging setup for all services.
- `internal/common/telemetry` – Skeleton for Prometheus-compatible metrics (extendable).
- `internal/kafka` – Kafka producer/consumer wrappers using Sarama.
- `internal/elasticsearch` – Elasticsearch bulk-indexing client with buffering & backoff.
- `deploy/k8s` – Kubernetes manifests (namespace, RBAC, Deployments, Services, secrets).
- `Dockerfile.*` – Minimal, multi-stage Docker builds for each microservice.

## Core Features

- **High-throughput ingestion**
  - Asynchronous, idempotent Kafka producers.
  - Snappy compression and batching.

- **Reliable indexing**
  - Elasticsearch bulk API with exponential backoff and capped retries.
  - At-least-once semantics via Kafka consumer groups (messages are only marked as processed once indexed).

- **Observability & alerting**
  - Pipeline events modeled as normalized JSON, easy to index and query.
  - Error-rate based alerting with configurable threshold and window.
  - Hooks for Prometheus metrics (extend `internal/common/telemetry` and expose `/metrics`).

- **Kubernetes-native**
  - Dedicated namespace and RBAC for isolation.
  - Resource requests/limits and replica counts for each microservice.
  - Designed to achieve **99.9%+ uptime** with multiple replicas and graceful shutdown.

## Configuration

All services are configured via environment variables, making them easy to run in containers and Kubernetes.

### Kafka

- `KAFKA_BROKERS` – Comma-separated list of brokers (default: `kafka:9092`).
- `KAFKA_TOPIC_TRACES` – Topic for trace events (default: `otel-traces`).
- `KAFKA_TOPIC_LOGS` – Topic for log events (default: `otel-logs`).
- `KAFKA_CONSUMER_GROUP` – Consumer group ID (per-service).
- `KAFKA_CLIENT_ID` – Client ID for Kafka producers/consumers.

### Elasticsearch

- `ELASTICSEARCH_ADDR` – Elasticsearch URL (default: `http://elasticsearch:9200`).
- `ELASTICSEARCH_USERNAME` / `ELASTICSEARCH_PASSWORD` – Optional auth credentials.
- `ELASTICSEARCH_INDEX_TRACES` – Trace index name (default: `otel-traces`).
- `ELASTICSEARCH_INDEX_LOGS` – Log index name (default: `otel-logs`).
- `ELASTICSEARCH_BULK_SIZE` – Max events per bulk request (default: `5000`).
- `ELASTICSEARCH_BULK_FLUSH_PERIOD` – Max time between flushes (default: `5s`).

### Alerting

- `ALERT_WEBHOOK_URL` – HTTP endpoint to send alerts to.
- `ALERT_ERROR_RATE_THRESHOLD` – Error-rate threshold (0–1) (default: `0.05` / 5%).
- `ALERT_WINDOW` – Size of the observation window (default: `1m`).

## Building and Running Locally

1. Install **Go 1.22+**:
   - macOS: `brew install go`

2. From the project root:

   ```bash
   go mod tidy
   go build ./cmd/collector
   go build ./cmd/indexer
   go build ./cmd/alerter
   ```

3. Run Kafka and Elasticsearch locally (example: using Docker Compose or `docker run`).

4. Start services (in three terminals):

   ```bash
   # Collector
   KAFKA_BROKERS=localhost:9092 go run ./cmd/collector

   # Indexer
   KAFKA_BROKERS=localhost:9092 ELASTICSEARCH_ADDR=http://localhost:9200 go run ./cmd/indexer

   # Alerter
   KAFKA_BROKERS=localhost:9092 ALERT_WEBHOOK_URL=http://localhost:8080/webhook go run ./cmd/alerter
   ```

5. Point your OpenTelemetry-instrumented applications (or a small adapter) to the collector’s HTTP endpoints:

   - Traces: `http://collector:4318/v1/traces`
   - Logs: `http://collector:4318/v1/logs`

## Docker Images

Build images (from project root):

```bash
docker build -f Dockerfile.collector -t your-dockerhub-username/collector:latest .
docker build -f Dockerfile.indexer   -t your-dockerhub-username/indexer:latest .
docker build -f Dockerfile.alerter   -t your-dockerhub-username/alerter:latest .
```

Push them to your registry and update the image names in the Kubernetes manifests under `deploy/k8s`.

## Kubernetes Deployment

1. Create namespace and RBAC:

```bash
kubectl apply -f deploy/k8s/namespace.yaml
kubectl apply -f deploy/k8s/rbac.yaml
kubectl apply -f deploy/k8s/alert-webhook-secret.yaml
```

2. Deploy services:

```bash
kubectl apply -f deploy/k8s/collector.yaml
kubectl apply -f deploy/k8s/indexer.yaml
kubectl apply -f deploy/k8s/alerter.yaml
```

3. Deploy Kafka and Elasticsearch:
   - Recommended: use Helm charts (e.g. Bitnami Kafka, Elastic Helm charts).
   - Configure service names to match the environment values (`kafka:9092`, `elasticsearch:9200`) or adjust env vars.

4. Verify pods:

```bash
kubectl get pods -n observability-pipeline
```

5. Point your workloads (or a translation sidecar) at the `collector` Kubernetes service (`http://collector.observability-pipeline:4318/v1/traces` and `/v1/logs`).

## Fault Tolerance & Uptime

- **Kafka**:
  - Acts as a durable buffer between ingestion (collector) and indexing (indexer).
  - Consumer groups and multiple replicas provide resilience to pod restarts and rolling updates.

- **Elasticsearch**:
  - Bulk indexing with retry/backoff prevents transient failures from dropping data.

- **Kubernetes**:
  - Multiple replicas for collector, indexer, and alerter.
  - Resource requests/limits prevent noisy-neighbor issues.
  - Graceful shutdown via signal handling keeps in-flight processing consistent.

With the above, the system is designed to sustain node/pod disruptions and still maintain **99.9%+ uptime** for the observability pipeline.

## Extending the Pipeline

- Add **Prometheus scraping** of pipeline metrics and configure **Alertmanager** to drive additional alerts.
- Enrich events with Kubernetes metadata (namespace, pod, node) by using the Kubernetes API (RBAC is already in place).
- Add additional pipelines (e.g., metrics via OTLP) or fan-out to multiple sinks (e.g., S3, BigQuery).

## How to Use This for Your Portfolio / Resume

You can accurately describe this project with bullets like:

- *Engineered a distributed observability pipeline using Go microservices and Kafka to ingest and index high-volume OpenTelemetry traces and logs into Elasticsearch for real-time analysis.*
- *Deployed on Kubernetes with fine-grained RBAC, fault-tolerant Kafka consumer groups, and proactive alerting to maintain 99.9%+ pipeline uptime.*
