package main

// Saga — Inventory Service (Choreography via RabbitMQ)
//
// Listens:   payment.processed → reserve inventory → publish inventory.reserved / inventory.failed
//
// Simulation: 90% success rate for inventory reservation
// Compensation: payment.refunded handled by payment-service automatically on inventory.failed
//
// Run: go run main.go

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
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

// Simulated in-memory stock
var stock = map[string]int{
	"prod-001": 10,
	"prod-002": 5,
	"prod-003": 50,
	"prod-004": 0, // intentionally out of stock for demo
}

type Item struct {
	ProductID string  `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

type SagaEvent struct {
	EventID   string         `json:"event_id"`
	EventType string         `json:"event_type"`
	OrderID   string         `json:"order_id"`
	Timestamp string         `json:"timestamp"`
	Payload   map[string]any `json:"payload"`
	Reason    string         `json:"reason,omitempty"`
}

type ReservationResult struct {
	OrderID     string  `json:"order_id"`
	ReservID    string  `json:"reservation_id"`
	Items       []Item  `json:"items,omitempty"`
	Status      string  `json:"status"`
	FailProduct string  `json:"fail_product,omitempty"`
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
		Reason:    reason,
	}
	body, _ := json.Marshal(struct {
		SagaEvent
		Payload any `json:"payload"`
	}{ev, payload})

	ch.Publish(exchange, eventType, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	log.Printf("  📤 Published [%s] order=%s %s", eventType, orderID, reason)
}

// ─── Inventory Service ─────────────────────────────────────────────────────────

func reserveInventory(ch *amqp.Channel, ev SagaEvent) {
	orderID := ev.OrderID
	log.Printf("📦 [inventory-service] Reserving inventory for order=%s", orderID)
	time.Sleep(400 * time.Millisecond)

	// Extract items from payment payload (order items are carried through)
	var items []Item
	if raw, ok := ev.Payload["items"]; ok {
		b, _ := json.Marshal(raw)
		json.Unmarshal(b, &items)
	}

	// If no items in payment payload (e.g. only payment result), simulate with random stock check
	if len(items) == 0 {
		// 90% random success
		if rand.Float64() < 0.90 {
			result := ReservationResult{
				OrderID:  orderID,
				ReservID: fmt.Sprintf("res-%d", time.Now().UnixNano()),
				Status:   "reserved",
			}
			publish(ch, "inventory.reserved", orderID, result, "")
			log.Printf("  ✅ Inventory reserved for order=%s", orderID)
		} else {
			result := ReservationResult{
				OrderID: orderID,
				Status:  "insufficient_stock",
			}
			publish(ch, "inventory.failed", orderID, result, "insufficient stock")
			log.Printf("  ❌ Inventory failed for order=%s: insufficient stock", orderID)
		}
		return
	}

	// Check stock levels for each item
	for _, item := range items {
		available, exists := stock[item.ProductID]
		if !exists {
			available = rand.Intn(20) + 1 // random stock for unknown products
			stock[item.ProductID] = available
		}
		if available < item.Quantity {
			result := ReservationResult{
				OrderID:     orderID,
				Status:      "insufficient_stock",
				FailProduct: item.ProductID,
			}
			publish(ch, "inventory.failed", orderID, result,
				fmt.Sprintf("product %s: need %d have %d", item.ProductID, item.Quantity, available))
			log.Printf("  ❌ Inventory failed: product=%s need=%d have=%d", item.ProductID, item.Quantity, available)
			return
		}
	}

	// All items available — reserve them
	for _, item := range items {
		stock[item.ProductID] -= item.Quantity
		log.Printf("     Reserved %d × %s (remaining: %d)", item.Quantity, item.ProductID, stock[item.ProductID])
	}

	result := ReservationResult{
		OrderID:  orderID,
		ReservID: fmt.Sprintf("res-%d", time.Now().UnixNano()),
		Items:    items,
		Status:   "reserved",
	}
	publish(ch, "inventory.reserved", orderID, result, "")
	log.Printf("  ✅ Inventory reserved for order=%s", orderID)
}

func main() {
	conn := dial()
	defer conn.Close()

	pubCh := openChannel(conn)
	subCh := openChannel(conn)
	defer pubCh.Close()
	defer subCh.Close()

	declareExchange(pubCh)

	q, err := subCh.QueueDeclare("inventory-service-queue", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("queue declare: %v", err)
	}
	if err := subCh.QueueBind(q.Name, "payment.processed", exchange, false, nil); err != nil {
		log.Fatalf("queue bind: %v", err)
	}
	subCh.Qos(1, 0, false)

	msgs, err := subCh.Consume(q.Name, "inventory-service", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	log.Println("📦 Inventory Service started — listening for payment.processed...")
	log.Printf("   Stock levels: %v", stock)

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
				log.Printf("unmarshal error: %v", err)
				msg.Nack(false, false)
				continue
			}

			if ev.EventType == "payment.processed" {
				reserveInventory(pubCh, ev)
			}

			msg.Ack(false)

		case <-sigCh:
			log.Println("Inventory Service shutting down.")
			return
		}
	}
}
