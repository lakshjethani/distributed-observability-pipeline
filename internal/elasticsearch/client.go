package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	esv8 "github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"

	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/config"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/common/logging"
	"github.com/lakshjethani/distributed-observability-pipeline/internal/kafka"
)

type Client struct {
	es        *esv8.Client
	cfg       config.ElasticsearchConfig
	traceBuf  []kafka.Event
	logBuf    []kafka.Event
	lastFlush time.Time
}

func NewClient(cfg config.ElasticsearchConfig) (*Client, error) {
	esCfg := esv8.Config{
		Addresses: []string{cfg.Address},
		Username:  cfg.Username,
		Password:  cfg.Password,
	}

	client, err := esv8.NewClient(esCfg)
	if err != nil {
		return nil, err
	}

	return &Client{
		es:        client,
		cfg:       cfg,
		traceBuf:  make([]kafka.Event, 0, cfg.BulkSize),
		logBuf:    make([]kafka.Event, 0, cfg.BulkSize),
		lastFlush: time.Now(),
	}, nil
}

func (c *Client) indexName(e *kafka.Event) string {
	if e.Type == "trace" {
		return c.cfg.IndexTraces
	}
	return c.cfg.IndexLogs
}

func (c *Client) addEvent(e kafka.Event) {
	if e.Type == "trace" {
		c.traceBuf = append(c.traceBuf, e)
	} else {
		c.logBuf = append(c.logBuf, e)
	}
}

func (c *Client) shouldFlush() bool {
	return len(c.traceBuf)+len(c.logBuf) >= c.cfg.BulkSize ||
		time.Since(c.lastFlush) >= c.cfg.BulkFlushPeriod
}

func (c *Client) Flush(ctx context.Context) error {
	if len(c.traceBuf) == 0 && len(c.logBuf) == 0 {
		return nil
	}

	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)

	writeEvents := func(events []kafka.Event) error {
		for _, e := range events {
			meta := map[string]any{
				"index": map[string]any{
					"_index": c.indexName(&e),
					"_id":    c.idForEvent(&e),
				},
			}
			if err := encoder.Encode(meta); err != nil {
				return err
			}
			if err := encoder.Encode(e); err != nil {
				return err
			}
		}
		return nil
	}

	if err := writeEvents(c.traceBuf); err != nil {
		return err
	}
	if err := writeEvents(c.logBuf); err != nil {
		return err
	}

	req := esapi.BulkRequest{
		Body: &buf,
	}

	res, err := req.Do(ctx, c.es)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("bulk index error: %s", res.String())
	}

	c.traceBuf = c.traceBuf[:0]
	c.logBuf = c.logBuf[:0]
	c.lastFlush = time.Now()
	return nil
}

func (c *Client) idForEvent(e *kafka.Event) string {
	parts := []string{e.Type, e.Timestamp.UTC().Format(time.RFC3339Nano)}
	if e.TraceID != "" {
		parts = append(parts, e.TraceID)
	}
	if e.SpanID != "" {
		parts = append(parts, e.SpanID)
	}
	return strings.Join(parts, "-")
}

func (c *Client) IndexEvent(ctx context.Context, e kafka.Event) error {
	c.addEvent(e)
	if !c.shouldFlush() {
		return nil
	}

	backoff := time.Second
	for {
		err := c.Flush(ctx)
		if err == nil {
			return nil
		}
		logging.Error("bulk index error, retrying: %v", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
}

