package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

type OrderEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Amount    float64   `json:"amount"`
	Status    string    `json:"status"`
	Timestamp time.Time `json:"timestamp"`
}

const (
	brokerAddr  = "localhost:9092"
	topic       = "orders"
	groupID     = "order-processor-go"  // consumer group — Kafka tracks offset per group
)

func main() {
	// kafka-go reader = Kafka consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{brokerAddr},
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,                // fetch as soon as 1 byte available
		MaxBytes:       10e6,            // 10MB max per fetch
		CommitInterval: time.Second,     // auto-commit offset every 1s
		StartOffset:    kafka.FirstOffset, // start from beginning if no committed offset
		MaxWait:        500 * time.Millisecond,
	})
	defer reader.Close()

	log.Printf("📥 Kafka consumer started | topic=%s group=%s\n", topic, groupID)

	ctx, cancel := context.WithCancel(context.Background())

	// Graceful shutdown
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("Shutting down consumer...")
		cancel()
	}()

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break // context cancelled — clean shutdown
			}
			log.Printf("read error: %v", err)
			continue
		}

		var event OrderEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("unmarshal error: %v (raw: %s)", err, string(msg.Value))
			continue
		}

		// Process the event
		processEvent(event, msg)
	}

	log.Println("Consumer exited cleanly.")
}

func processEvent(event OrderEvent, msg kafka.Message) {
	log.Printf(
		"📨 [partition=%d offset=%d] type=%-20s event_id=%s order_id=%s user_id=%s amount=%.2f",
		msg.Partition, msg.Offset,
		event.EventType,
		event.EventID,
		event.OrderID,
		event.UserID,
		event.Amount,
	)

	// Route to handler based on event type
	switch event.EventType {
	case "order.created":
		handleOrderCreated(event)
	case "order.updated":
		handleOrderUpdated(event)
	case "order.shipped":
		handleOrderShipped(event)
	case "order.cancelled":
		handleOrderCancelled(event)
	default:
		log.Printf("  ⚠️  Unknown event type: %s", event.EventType)
	}
}

func handleOrderCreated(e OrderEvent)   { log.Printf("  → Creating order %s for user %s", e.OrderID, e.UserID) }
func handleOrderUpdated(e OrderEvent)   { log.Printf("  → Updating order %s", e.OrderID) }
func handleOrderShipped(e OrderEvent)   { log.Printf("  → Order %s shipped!", e.OrderID) }
func handleOrderCancelled(e OrderEvent) { log.Printf("  → Order %s cancelled", e.OrderID) }
