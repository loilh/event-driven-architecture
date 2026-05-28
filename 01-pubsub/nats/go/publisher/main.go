package main

// NATS JetStream Publisher
// NATS Core: fire-and-forget pub/sub (no persistence)
// NATS JetStream: persistent, durable, at-least-once delivery (like Kafka but lighter)
// Subject hierarchy: "notifications.email", "notifications.sms", "notifications.*"

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/nats-io/nats.go"
)

type NotificationEvent struct {
	EventID   string         `json:"event_id"`
	Type      string         `json:"type"`      // email / sms / push
	Channel   string         `json:"channel"`   // NATS subject
	UserID    string         `json:"user_id"`
	Title     string         `json:"title"`
	Body      string         `json:"body"`
	Metadata  map[string]any `json:"metadata"`
	Timestamp time.Time      `json:"timestamp"`
}

func main() {
	// Connect to NATS
	nc, err := nats.Connect("nats://localhost:4222",
		nats.Name("notification-publisher"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(5),
		nats.ReconnectWait(2*time.Second),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			log.Printf("Disconnected: %v", err)
		}),
	)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer nc.Drain() // flush pending messages before closing

	// JetStream context (persistent, at-least-once delivery)
	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}

	// Create / get stream for notifications
	// Stream captures all subjects matching "notifications.>"
	_, err = js.AddStream(&nats.StreamConfig{
		Name:      "NOTIFICATIONS",
		Subjects:  []string{"notifications.>"},  // ">" = wildcard for all subtopics
		Retention: nats.LimitsPolicy,
		MaxAge:    24 * time.Hour,
		Storage:   nats.FileStorage,  // persisted to disk
	})
	if err != nil && err != nats.ErrStreamNameAlreadyInUse {
		log.Printf("stream create: %v (may already exist)", err)
	}

	log.Println("🚀 NATS JetStream publisher → stream: NOTIFICATIONS")

	types := []string{"email", "sms", "push"}
	templates := []struct{ title, body string }{
		{"Order Confirmed", "Your order #%s has been confirmed"},
		{"Payment Received", "We received your payment of $%.2f"},
		{"Shipping Update", "Your order is now out for delivery"},
		{"Account Alert", "New login detected from %s"},
	}

	for i := 1; i <= 15; i++ {
		notifType := types[rand.Intn(len(types))]
		tmpl      := templates[rand.Intn(len(templates))]
		subject   := "notifications." + notifType // e.g. "notifications.email"

		event := NotificationEvent{
			EventID:   fmt.Sprintf("evt-%04d", i),
			Type:      notifType,
			Channel:   subject,
			UserID:    fmt.Sprintf("usr-%03d", rand.Intn(100)),
			Title:     tmpl.title,
			Body:      fmt.Sprintf(tmpl.body, rand.Intn(10000)),
			Metadata:  map[string]any{"priority": "normal", "retries": 0},
			Timestamp: time.Now(),
		}

		payload, _ := json.Marshal(event)

		// Publish to JetStream — returns ack when stored
		ack, err := js.Publish(subject, payload)
		if err != nil {
			log.Printf("publish error: %v", err)
		} else {
			log.Printf("✅ Published [%s] event_id=%s stream=%s seq=%d user=%s",
				subject, event.EventID, ack.Stream, ack.Sequence, event.UserID)
		}

		time.Sleep(400 * time.Millisecond)
	}

	log.Println("Publisher done.")
}
