package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

type NotificationEvent struct {
	EventID   string         `json:"event_id"`
	Type      string         `json:"type"`
	Channel   string         `json:"channel"`
	UserID    string         `json:"user_id"`
	Title     string         `json:"title"`
	Body      string         `json:"body"`
	Metadata  map[string]any `json:"metadata"`
	Timestamp time.Time      `json:"timestamp"`
}

func main() {
	nc, err := nats.Connect("nats://localhost:4222",
		nats.Name("notification-subscriber"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(10),
	)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer nc.Drain()

	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}

	// Durable consumer: persists position across restarts
	// Queue group: multiple subscribers share the load (like Kafka consumer group)
	sub, err := js.QueueSubscribe(
		"notifications.>",         // subscribe to ALL notification types
		"notification-workers",    // queue group name
		func(msg *nats.Msg) {
			handleMessage(msg)
		},
		nats.Durable("notification-processor"),
		nats.AckExplicit(),          // manual ack required
		nats.MaxDeliver(3),          // retry failed messages up to 3 times
		nats.AckWait(30*time.Second),// re-deliver if not acked within 30s
		nats.DeliverNew(),           // start from new messages only
	)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	log.Printf("📥 NATS subscriber | subject=notifications.> group=notification-workers")
	log.Println("Waiting for messages. Ctrl+C to exit.")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Println("Shutting down...")
}

func handleMessage(msg *nats.Msg) {
	var event NotificationEvent
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		log.Printf("unmarshal error: %v", err)
		msg.Nak() // negative ack = redeliver
		return
	}

	log.Printf("📨 [subject=%-25s] event_id=%s user=%s title=%q",
		msg.Subject, event.EventID, event.UserID, event.Title)

	// Simulate sending notification
	var err error
	switch event.Type {
	case "email":
		log.Printf("  → 📧 Sending email to user %s: %s", event.UserID, event.Title)
	case "sms":
		log.Printf("  → 📱 Sending SMS to user %s: %s", event.UserID, event.Body)
	case "push":
		log.Printf("  → 🔔 Sending push to user %s: %s", event.UserID, event.Title)
	}

	if err != nil {
		log.Printf("  ❌ Failed: %v", err)
		msg.Nak() // redeliver on failure
		return
	}

	msg.Ack() // success — remove from pending
}
