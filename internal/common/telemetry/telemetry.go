package telemetry

import (
	"context"
	"log"
	"net/http"
)

// Metrics is a lightweight placeholder for pipeline metrics.
// It is intentionally minimal to keep the core pipeline dependencies small.
type Metrics struct{}

// InitMetrics returns a no-op Metrics instance.
// You can extend this to register real Prometheus/OpenTelemetry metrics.
func InitMetrics(service string) (*Metrics, error) {
	return &Metrics{}, nil
}

// StartMetricsEndpoint exposes a stub /metrics endpoint.
// Replace the handler body with real Prometheus metrics if desired.
func StartMetricsEndpoint(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("# metrics stub\n"))
	})

	srv := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics endpoint error: %v", err)
		}
	}()

	return srv
}

// ShutdownMetrics gracefully shuts down the metrics HTTP server.
func ShutdownMetrics(ctx context.Context, srv *http.Server) {
	if srv == nil {
		return
	}
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("error shutting down metrics endpoint: %v", err)
	}
}

