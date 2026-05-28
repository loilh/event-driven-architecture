package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ─── Event schema ──────────────────────────────────────────────────────────────
type UserEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"` // used as routing key
	UserID    string    `json:"user_id"`
	Email     string    `json:"email"`
	Data      any       `json:"data"`
	Timestamp time.Time `json:"timestamp"`
}

const amqpURL = "amqp://guest:guest@localhost:5672/"

// ─── RabbitMQ topology ─────────────────────────────────────────────────────────
// Exchange: "user.events" (topic exchange)
// Routing keys: "user.registered", "user.updated", "user.deleted"
// Consumers bind with wildcards: "user.*" or "user.registered"

func main() {
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("channel: %v", err)
	}
	defer ch.Close()

	// Declare a topic exchange
	// Topic exchange: routes based on routing key patterns (* = one word, # = zero or more)
	exchange := "user.events"
	err = ch.ExchangeDeclare(
		exchange, // name
		"topic",  // type: topic = flexible routing key matching
		true,     // durable: survives broker restart
		false,    // auto-deleted
		false,    // internal
		false,    // no-wait
		nil,
	)
	if err != nil {
		log.Fatalf("exchange declare: %v", err)
	}

	log.Printf("🚀 RabbitMQ producer started → exchange: %s (topic)", exchange)

	eventTypes := []string{"user.registered", "user.updated", "user.deleted", "user.password_changed"}

	for i := 1; i <= 15; i++ {
		eventType := eventTypes[rand.Intn(len(eventTypes))]
		event := UserEvent{
			EventID:   fmt.Sprintf("evt-%04d", i),
			EventType: eventType,
			UserID:    fmt.Sprintf("usr-%03d", rand.Intn(100)),
			Email:     fmt.Sprintf("user%d@example.com", rand.Intn(100)),
			Data:      map[string]any{"source": "web", "ip": "192.168.1.1"},
			Timestamp: time.Now(),
		}

		body, _ := json.Marshal(event)

		err = ch.PublishWithContext(
			context.Background(),
			exchange,       // exchange
			eventType,      // routing key — "user.registered", etc.
			false,          // mandatory
			false,          // immediate
			amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent, // survive broker restart
				MessageId:    event.EventID,
				Timestamp:    event.Timestamp,
				Body:         body,
			},
		)
		if err != nil {
			log.Printf("publish error: %v", err)
		} else {
			log.Printf("✅ Published [routing_key=%s] event_id=%s user_id=%s",
				eventType, event.EventID, event.UserID)
		}

		time.Sleep(400 * time.Millisecond)
	}

	log.Println("Producer done.")
}
