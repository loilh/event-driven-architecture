package main

// Saga — Payment Service (Choreography via RabbitMQ)
//
// Listens:   order.created    → process payment → publish payment.processed / payment.failed
//            inventory.failed → refund payment  → publish payment.refunded (compensation)
//
// Simulation: 80% success rate for payment processing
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
	EventID   string         `json:"event_id"`
	EventType string         `json:"event_type"`
	OrderID   string         `json:"order_id"`
	Timestamp string         `json:"timestamp"`
	Payload   map[string]any `json:"payload"`
	Reason    string         `json:"reason,omitempty"`
}

type PaymentResult struct {
	OrderID       string  `json:"order_id"`
	CustomerID    string  `json:"customer_id"`
	Amount        float64 `json:"amount"`
	TransactionID string  `json:"transaction_id"`
	Status        string  `json:"status"`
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

// ─── Payment Service ───────────────────────────────────────────────────────────

// in-memory ledger: orderID → transactionID (for compensation/refund)
var transactions = map[string]string{}

func processPayment(ch *amqp.Channel, ev SagaEvent) {
	// Extract order details from payload
	orderID := ev.OrderID
	customerID, _ := ev.Payload["customer_id"].(string)
	total, _ := ev.Payload["total"].(float64)

	log.Printf("💳 [payment-service] Processing payment for order=%s amount=$%.2f", orderID, total)
	time.Sleep(300 * time.Millisecond) // simulate processing

	// 80% success rate
	if rand.Float64() < 0.80 {
		txID := fmt.Sprintf("tx-%d", time.Now().UnixNano())
		transactions[orderID] = txID

		result := PaymentResult{
			OrderID:       orderID,
			CustomerID:    customerID,
			Amount:        total,
			TransactionID: txID,
			Status:        "captured",
		}
		publish(ch, "payment.processed", orderID, result, "")
		log.Printf("  ✅ Payment captured: tx=%s", txID)
	} else {
		result := PaymentResult{
			OrderID:    orderID,
			CustomerID: customerID,
			Amount:     total,
			Status:     "declined",
		}
		publish(ch, "payment.failed", orderID, result, "card declined")
		log.Printf("  ❌ Payment declined for order=%s", orderID)
	}
}

func refundPayment(ch *amqp.Channel, ev SagaEvent) {
	orderID := ev.OrderID
	txID, exists := transactions[orderID]
	if !exists {
		log.Printf("  ⚠️  No transaction found for order=%s, skipping refund", orderID)
		return
	}

	log.Printf("💸 [payment-service] Refunding tx=%s for order=%s (inventory failed)", txID, orderID)
	time.Sleep(200 * time.Millisecond)

	result := map[string]string{
		"order_id":       orderID,
		"transaction_id": txID,
		"refund_id":      fmt.Sprintf("ref-%d", time.Now().UnixNano()),
		"status":         "refunded",
	}
	delete(transactions, orderID)
	publish(ch, "payment.refunded", orderID, result, "compensation for inventory failure")
	log.Printf("  ✅ Refund issued for order=%s tx=%s", orderID, txID)
}

func main() {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	_ = rng

	conn := dial()
	defer conn.Close()

	pubCh := openChannel(conn)
	subCh := openChannel(conn)
	defer pubCh.Close()
	defer subCh.Close()

	declareExchange(pubCh)

	q, err := subCh.QueueDeclare("payment-service-queue", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("queue declare: %v", err)
	}
	for _, key := range []string{"order.created", "inventory.failed"} {
		if err := subCh.QueueBind(q.Name, key, exchange, false, nil); err != nil {
			log.Fatalf("queue bind %s: %v", key, err)
		}
	}
	subCh.Qos(1, 0, false)

	msgs, err := subCh.Consume(q.Name, "payment-service", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	log.Println("💳 Payment Service started — listening for order.created / inventory.failed...")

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

			switch ev.EventType {
			case "order.created":
				processPayment(pubCh, ev)
			case "inventory.failed":
				refundPayment(pubCh, ev)
			}

			msg.Ack(false)

		case <-sigCh:
			log.Println("Payment Service shutting down.")
			return
		}
	}
}
