package main

// Redis Streams Publisher
// Redis Streams = durable, append-only log (like a lightweight Kafka)
// Each message gets an auto-generated ID: "<milliseconds>-<sequence>"
// Consumer Groups allow multiple consumers to share the work (like Kafka consumer groups)

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/redis/go-redis/v9"
)

type MetricEvent struct {
	EventID   string    `json:"event_id"`
	Service   string    `json:"service"`
	Metric    string    `json:"metric"`
	Value     float64   `json:"value"`
	Unit      string    `json:"unit"`
	Timestamp time.Time `json:"timestamp"`
}

const (
	redisAddr  = "localhost:6379"
	streamKey  = "metrics:stream"
)

func main() {
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx := context.Background()

	// Check connection
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("Redis connect: %v", err)
	}
	log.Printf("🚀 Redis Streams publisher → stream: %s", streamKey)

	services := []string{"api-gateway", "user-service", "order-service", "payment-service"}
	metrics  := []struct{ name, unit string }{
		{"request_latency_ms", "ms"},
		{"cpu_usage_pct", "percent"},
		{"memory_usage_mb", "mb"},
		{"error_rate", "percent"},
		{"rps", "req/s"},
	}

	for i := 1; i <= 20; i++ {
		svc := services[rand.Intn(len(services))]
		m   := metrics[rand.Intn(len(metrics))]

		event := MetricEvent{
			EventID:   fmt.Sprintf("evt-%04d", i),
			Service:   svc,
			Metric:    m.name,
			Value:     float64(rand.Intn(1000)) / 10.0,
			Unit:      m.unit,
			Timestamp: time.Now(),
		}

		payload, _ := json.Marshal(event)

		// XADD: append message to stream
		// "*" = auto-generate ID (recommended)
		// Returns the generated ID like "1712345678901-0"
		msgID, err := rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: streamKey,
			MaxLen: 1000,        // trim to last 1000 messages (approximate)
			Approx: true,        // ~MAXLEN (efficient)
			ID:     "*",         // auto-generate
			Values: map[string]any{
				"event_id":  event.EventID,
				"service":   event.Service,
				"metric":    event.Metric,
				"value":     event.Value,
				"unit":      event.Unit,
				"payload":   string(payload),
			},
		}).Result()

		if err != nil {
			log.Printf("XADD error: %v", err)
		} else {
			log.Printf("✅ Published [id=%s] service=%-15s metric=%-20s value=%.1f %s",
				msgID, svc, m.name, event.Value, m.unit)
		}

		time.Sleep(400 * time.Millisecond)
	}

	// Show stream info
	info, _ := rdb.XInfoStream(ctx, streamKey).Result()
	log.Printf("\n📊 Stream info: length=%d first=%s last=%s",
		info.Length, info.FirstEntry.ID, info.LastEntry.ID)
}
