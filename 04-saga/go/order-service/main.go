package main

// Saga — Order Service (Choreography via RabbitMQ)
//
// Publishes: order.created
// Listens:   inventory.reserved → mark order completed → publish order.completed
//            payment.failed     → mark order cancelled → publish order.compensated
//            inventory.failed   → mark order cancelled → publish order.compensated
//
// Run: go run main.go

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	rabbitURL = "amqp://guest:guest@localhost:5672/"
	exchange  = "saga.events"
)

// ─── Event Types ───────────────────────────────────────────────────────────────

type Item struct {
	ProductID string  `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

type Order struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Items      []Item  `json:"items"`
	Total      float64 `json:"total"`
}

type SagaEvent struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	OrderID   string `json:"order_id"`
	Timestamp string `json:"timestamp"`
	Payload   any    `json:"payload"`
	Reason    string `json:"reason,omitempty"`
}

// ─── Helpers ───────────────────────────────────────────────────────────────────

func dial() *amqp.Connection {
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("RabbitMQ connect: %v", err)
	}
	return conn
}

func openChannel(conn *amqp.Connection) *amqp.Channel {
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("open channel: %v", err)
	}
	return ch
}

func declareExchange(ch *amqp.Channel) {
	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		log.Fatalf("exchange declare: %v", err)
	}
}

func publish(ch *amqp.Channel, eventType, orderID string, payload any, reason string) {
	ev := SagaEvent{
		EventID:   fmt.Sprintf("evt-%d", time.Now().UnixNano()),
		EventType: eventType,
		OrderID:   orderID,
		Timestamp: time.Now().Format(time.RFC3339),
		Payload:   payload,
		Reason:    reason,
	}
	body, _ := json.Marshal(ev)
	err := ch.Publish(exchange, eventType, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		log.Printf("  ❌ publish %s failed: %v", eventType, err)
		return
	}
	log.Printf("  📤 Published [%s] order=%s %s", eventType, orderID, reason)
}

// ─── Order Service ─────────────────────────────────────────────────────────────

func main() {
	conn := dial()
	defer conn.Close()

	pubCh := openChannel(conn)
	subCh := openChannel(conn)
	defer pubCh.Close()
	defer subCh.Close()

	declareExchange(pubCh)

	// ── Subscribe to saga outcome events ──────────────────────────────────────
	q, err := subCh.QueueDeclare("order-saga-results", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("queue declare: %v", err)
	}
	for _, key := range []string{"inventory.reserved", "payment.failed", "inventory.failed"} {
		if err := subCh.QueueBind(q.Name, key, exchange, false, nil); err != nil {
			log.Fatalf("queue bind %s: %v", key, err)
		}
	}
	subCh.Qos(1, 0, false)

	msgs, err := subCh.Consume(q.Name, "order-service", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	// ── Publish sample orders ─────────────────────────────────────────────────
	orders := []Order{
		{
			OrderID:    "ord-001",
			CustomerID: "cust-A",
			Items: []Item{
				{ProductID: "prod-001", Quantity: 2, Price: 49.99},
				{ProductID: "prod-002", Quantity: 1, Price: 199.99},
			},
			Total: 299.97,
		},
		{
			OrderID:    "ord-002",
			CustomerID: "cust-B",
			Items:      []Item{{ProductID: "prod-003", Quantity: 5, Price: 9.99}},
			Total:      49.95,
		},
		{
			OrderID:    "ord-003",
			CustomerID: "cust-C",
			Items:      []Item{{ProductID: "prod-004", Quantity: 1, Price: 1500.00}},
			Total:      1500.00,
		},
	}

	log.Println("🛒 Order Service started")
	log.Println("📋 Submitting orders...")

	for i, order := range orders {
		time.Sleep(time.Duration(i) * 600 * time.Millisecond)
		publish(pubCh, "order.created", order.OrderID, order, "")
	}

	// ── Listen for saga results ───────────────────────────────────────────────
	log.Println("👂 Listening for saga outcomes (inventory.reserved / payment.failed / inventory.failed)...")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	for {
		select {
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			var ev SagaEvent
			if err := json.Unmarshal(msg.Body, &ev); err != nil {
				msg.Nack(false, false)
				continue
			}

			switch ev.EventType {
			case "inventory.reserved":
				log.Printf("✅ [order-service] Order %s COMPLETED — inventory reserved", ev.OrderID)
				publish(pubCh, "order.completed", ev.OrderID, ev.Payload, "")

			case "payment.failed":
				log.Printf("⚠️  [order-service] Order %s CANCELLED — payment failed: %s", ev.OrderID, ev.Reason)
				publish(pubCh, "order.compensated", ev.OrderID, ev.Payload, "payment failed: "+ev.Reason)

			case "inventory.failed":
				log.Printf("⚠️  [order-service] Order %s CANCELLED — inventory failed: %s", ev.OrderID, ev.Reason)
				publish(pubCh, "order.compensated", ev.OrderID, ev.Payload, "inventory failed: "+ev.Reason)
			}

			msg.Ack(false)

		case <-sigCh:
			log.Println("Order Service shutting down.")
			return
		}
	}
}
