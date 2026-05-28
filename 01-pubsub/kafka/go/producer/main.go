package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// ─── Event schema ──────────────────────────────────────────────────────────────

type OrderEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Amount    float64   `json:"amount"`
	Status    string    `json:"status"`
	Timestamp time.Time `json:"timestamp"`
}

// ─── Config ────────────────────────────────────────────────────────────────────

const (
	brokerAddr = "localhost:9092"
	topic      = "orders"
)

func main() {
	// kafka-go writer = Kafka producer
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokerAddr),
		Topic:                  topic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireOne, // acks=1 (leader only)
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
		WriteTimeout:           10 * time.Second,
	}
	defer writer.Close()

	log.Printf("🚀 Kafka producer started → topic: %s\n", topic)

	eventTypes := []string{"order.created", "order.updated", "order.shipped", "order.cancelled"}

	for i := 1; i <= 20; i++ {
		event := OrderEvent{
			EventID:   fmt.Sprintf("evt-%04d", i),
			EventType: eventTypes[rand.Intn(len(eventTypes))],
			OrderID:   fmt.Sprintf("ord-%04d", rand.Intn(1000)),
			UserID:    fmt.Sprintf("usr-%04d", rand.Intn(100)),
			Amount:    float64(rand.Intn(10000)) / 100.0,
			Status:    "pending",
			Timestamp: time.Now(),
		}

		payload, err := json.Marshal(event)
		if err != nil {
			log.Printf("marshal error: %v", err)
			continue
		}

		err = writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(event.OrderID), // same order_id → same partition (ordered)
				Value: payload,
				Headers: []kafka.Header{
					{Key: "content-type", Value: []byte("application/json")},
					{Key: "event-type", Value: []byte(event.EventType)},
				},
			},
		)
		if err != nil {
			log.Printf("write error: %v", err)
		} else {
			log.Printf("✅ Published [%s] event_id=%s order_id=%s amount=%.2f",
				event.EventType, event.EventID, event.OrderID, event.Amount)
		}

		time.Sleep(500 * time.Millisecond)
	}

	log.Println("Producer done.")
}
