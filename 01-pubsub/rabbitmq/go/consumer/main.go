package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type UserEvent struct {
	EventID   string    `json:"event_id"`
	EventType string    `json:"event_type"`
	UserID    string    `json:"user_id"`
	Email     string    `json:"email"`
	Timestamp time.Time `json:"timestamp"`
}

const amqpURL = "amqp://guest:guest@localhost:5672/"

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

	// Declare the same exchange (idempotent)
	exchange := "user.events"
	ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil)

	// Declare an exclusive, auto-delete queue (unique per consumer instance)
	queue, err := ch.QueueDeclare(
		"",    // empty = auto-generated name (e.g. amq.gen-xxxxx)
		false, // durable
		true,  // auto-delete when consumer disconnects
		true,  // exclusive to this connection
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("queue declare: %v", err)
	}

	// Bind queue to exchange with routing key pattern
	// "user.*" matches: user.registered, user.updated, user.deleted
	bindingKey := "user.*"
	err = ch.QueueBind(queue.Name, bindingKey, exchange, false, nil)
	if err != nil {
		log.Fatalf("queue bind: %v", err)
	}

	log.Printf("📥 RabbitMQ consumer | exchange=%s binding=%s queue=%s", exchange, bindingKey, queue.Name)

	// Set QoS: process 1 message at a time before acking (fair dispatch)
	ch.Qos(1, 0, false)

	msgs, err := ch.Consume(
		queue.Name,
		"",    // consumer tag (auto-generated)
		false, // auto-ack = false → manual ack for reliability
		true,  // exclusive
		false, false, nil,
	)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	done := make(chan os.Signal, 1)
	signal.Notify(done, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Waiting for messages. Ctrl+C to exit.")

	for {
		select {
		case msg, ok := <-msgs:
			if !ok {
				log.Println("Channel closed")
				return
			}
			processMessage(msg)

		case <-done:
			log.Println("Shutting down consumer...")
			return
		}
	}
}

func processMessage(msg amqp.Delivery) {
	var event UserEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		log.Printf("unmarshal error: %v", err)
		msg.Nack(false, false) // dead-letter it
		return
	}

	log.Printf("📨 [routing_key=%-25s] event_id=%s user_id=%s email=%s",
		msg.RoutingKey, event.EventID, event.UserID, event.Email)

	// Simulate processing
	switch event.EventType {
	case "user.registered":
		log.Printf("  → Sending welcome email to %s", event.Email)
	case "user.updated":
		log.Printf("  → Updating profile for %s", event.UserID)
	case "user.deleted":
		log.Printf("  → Cleaning up data for %s", event.UserID)
	case "user.password_changed":
		log.Printf("  → Sending security alert to %s", event.Email)
	}

	// Manual ACK — tells RabbitMQ message was processed successfully
	msg.Ack(false)
}
