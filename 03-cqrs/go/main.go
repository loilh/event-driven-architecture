package main

// CQRS — Command Query Responsibility Segregation
//
// Write side:  Command → Handler → emit Event → Kafka
// Read side:   Projection listens to Kafka → builds denormalized view → Redis
//              Query → read from Redis (fast, no joins)
//
// Run order:
//   Terminal 1: go run main.go projection   ← start projection listener
//   Terminal 2: go run main.go commands     ← send commands
//   Terminal 3: go run main.go query        ← query read model

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"github.com/redis/go-redis/v9"
)

// ─── Domain: Product Catalog ───────────────────────────────────────────────────

// Commands (write side intent)
type CreateProductCommand struct {
	ProductID   string  `json:"product_id"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Price       float64 `json:"price"`
	Stock       int     `json:"stock"`
	Category    string  `json:"category"`
}

type UpdatePriceCommand struct {
	ProductID string  `json:"product_id"`
	NewPrice  float64 `json:"new_price"`
	Reason    string  `json:"reason"`
}

type AdjustStockCommand struct {
	ProductID string `json:"product_id"`
	Delta     int    `json:"delta"` // positive = add, negative = remove
}

// Events (facts that happened)
type ProductEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	ProductID   string    `json:"product_id"`
	Timestamp   time.Time `json:"timestamp"`
	Payload     any       `json:"payload"`
}

// Read model (denormalized, optimized for queries)
type ProductView struct {
	ProductID   string    `json:"product_id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Price       float64   `json:"price"`
	Stock       int       `json:"stock"`
	Category    string    `json:"category"`
	InStock     bool      `json:"in_stock"`
	LastUpdated time.Time `json:"last_updated"`
}

const (
	kafkaBroker  = "localhost:9092"
	eventsTopic  = "product-events"
	redisAddr    = "localhost:6379"
)

// ─── Write Side: Command Handlers ─────────────────────────────────────────────

type CommandHandler struct {
	writer *kafka.Writer
}

func NewCommandHandler() *CommandHandler {
	return &CommandHandler{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(kafkaBroker),
			Topic:                  eventsTopic,
			AllowAutoTopicCreation: true,
			Balancer:               &kafka.Hash{},
		},
	}
}

func (h *CommandHandler) Handle(ctx context.Context, cmd any) error {
	var event ProductEvent

	switch c := cmd.(type) {
	case CreateProductCommand:
		event = ProductEvent{
			EventID: fmt.Sprintf("evt-%d", time.Now().UnixNano()),
			EventType: "product.created",
			ProductID: c.ProductID,
			Timestamp: time.Now(),
			Payload:   c,
		}
	case UpdatePriceCommand:
		event = ProductEvent{
			EventID: fmt.Sprintf("evt-%d", time.Now().UnixNano()),
			EventType: "product.price_updated",
			ProductID: c.ProductID,
			Timestamp: time.Now(),
			Payload:   c,
		}
	case AdjustStockCommand:
		event = ProductEvent{
			EventID: fmt.Sprintf("evt-%d", time.Now().UnixNano()),
			EventType: "product.stock_adjusted",
			ProductID: c.ProductID,
			Timestamp: time.Now(),
			Payload:   c,
		}
	default:
		return fmt.Errorf("unknown command type: %T", cmd)
	}

	data, _ := json.Marshal(event)
	err := h.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.ProductID),
		Value: data,
	})
	if err == nil {
		log.Printf("  📤 Command handled → event [%s] product=%s", event.EventType, event.ProductID)
	}
	return err
}

// ─── Read Side: Projection (Kafka → Redis) ────────────────────────────────────

type Projection struct {
	reader *kafka.Reader
	rdb    *redis.Client
}

func NewProjection() *Projection {
	return &Projection{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     []string{kafkaBroker},
			Topic:       eventsTopic,
			GroupID:     "product-projection",
			StartOffset: kafka.FirstOffset,
			MaxWait:     500 * time.Millisecond,
		}),
		rdb: redis.NewClient(&redis.Options{Addr: redisAddr}),
	}
}

func (p *Projection) Run(ctx context.Context) {
	log.Println("📽️  Projection started — listening for product events...")

	for {
		msg, err := p.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil { break }
			log.Printf("read error: %v", err)
			continue
		}

		var event ProductEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}

		p.project(ctx, event)
	}
}

func (p *Projection) project(ctx context.Context, event ProductEvent) {
	redisKey := fmt.Sprintf("product:%s", event.ProductID)

	switch event.EventType {
	case "product.created":
		payload, _ := json.Marshal(event.Payload)
		var cmd CreateProductCommand
		json.Unmarshal(payload, &cmd)

		view := ProductView{
			ProductID:   cmd.ProductID,
			Name:        cmd.Name,
			Description: cmd.Description,
			Price:       cmd.Price,
			Stock:       cmd.Stock,
			Category:    cmd.Category,
			InStock:     cmd.Stock > 0,
			LastUpdated: time.Now(),
		}
		data, _ := json.Marshal(view)
		p.rdb.Set(ctx, redisKey, data, 0)
		// Add to category index
		p.rdb.SAdd(ctx, fmt.Sprintf("category:%s", cmd.Category), cmd.ProductID)
		log.Printf("  🗂️  Projected [product.created] %s → Redis", cmd.ProductID)

	case "product.price_updated":
		payload, _ := json.Marshal(event.Payload)
		var cmd UpdatePriceCommand
		json.Unmarshal(payload, &cmd)

		data, err := p.rdb.Get(ctx, redisKey).Bytes()
		if err != nil { return }
		var view ProductView
		json.Unmarshal(data, &view)
		view.Price = cmd.NewPrice
		view.LastUpdated = time.Now()
		updated, _ := json.Marshal(view)
		p.rdb.Set(ctx, redisKey, updated, 0)
		log.Printf("  🗂️  Projected [price_updated] %s → $%.2f", cmd.ProductID, cmd.NewPrice)

	case "product.stock_adjusted":
		payload, _ := json.Marshal(event.Payload)
		var cmd AdjustStockCommand
		json.Unmarshal(payload, &cmd)

		data, err := p.rdb.Get(ctx, redisKey).Bytes()
		if err != nil { return }
		var view ProductView
		json.Unmarshal(data, &view)
		view.Stock += cmd.Delta
		if view.Stock < 0 { view.Stock = 0 }
		view.InStock = view.Stock > 0
		view.LastUpdated = time.Now()
		updated, _ := json.Marshal(view)
		p.rdb.Set(ctx, redisKey, updated, 0)
		log.Printf("  🗂️  Projected [stock_adjusted] %s stock=%d", cmd.ProductID, view.Stock)
	}
}

// ─── Read Side: Query Handler ──────────────────────────────────────────────────

type QueryHandler struct {
	rdb *redis.Client
}

func NewQueryHandler() *QueryHandler {
	return &QueryHandler{rdb: redis.NewClient(&redis.Options{Addr: redisAddr})}
}

func (q *QueryHandler) GetProduct(ctx context.Context, productID string) (*ProductView, error) {
	data, err := q.rdb.Get(ctx, fmt.Sprintf("product:%s", productID)).Bytes()
	if err != nil {
		return nil, fmt.Errorf("product %s not found", productID)
	}
	var view ProductView
	json.Unmarshal(data, &view)
	return &view, nil
}

func (q *QueryHandler) GetByCategory(ctx context.Context, category string) ([]*ProductView, error) {
	ids, _ := q.rdb.SMembers(ctx, fmt.Sprintf("category:%s", category)).Result()
	var products []*ProductView
	for _, id := range ids {
		if p, err := q.GetProduct(ctx, id); err == nil {
			products = append(products, p)
		}
	}
	return products, nil
}

// ─── Main ─────────────────────────────────────────────────────────────────────

func main() {
	ctx := context.Background()
	mode := "demo"
	if len(os.Args) > 1 { mode = os.Args[1] }

	switch mode {
	case "projection":
		p := NewProjection()
		p.Run(ctx)

	case "commands":
		h := NewCommandHandler()
		defer h.writer.Close()

		log.Println("📤 Sending commands (write side)...")

		// Create products
		h.Handle(ctx, CreateProductCommand{"prod-001", "MacBook Pro M3", "Apple laptop", 2499.99, 50, "electronics"})
		h.Handle(ctx, CreateProductCommand{"prod-002", "AirPods Pro", "Wireless earbuds", 249.99, 200, "electronics"})
		h.Handle(ctx, CreateProductCommand{"prod-003", "Standing Desk", "Ergonomic desk", 799.00, 30, "furniture"})

		time.Sleep(500 * time.Millisecond)

		// Update prices
		h.Handle(ctx, UpdatePriceCommand{"prod-001", 2299.99, "Holiday sale"})
		h.Handle(ctx, UpdatePriceCommand{"prod-002", 199.99, "Clearance"})

		// Adjust stock
		h.Handle(ctx, AdjustStockCommand{"prod-001", -5})  // sold 5
		h.Handle(ctx, AdjustStockCommand{"prod-003", 20})  // restocked

		log.Println("✅ All commands sent.")

	case "query":
		time.Sleep(2 * time.Second) // wait for projection
		q := NewQueryHandler()

		log.Println("🔍 Querying read model (Redis)...")

		// Get individual product
		if p, err := q.GetProduct(ctx, "prod-001"); err == nil {
			data, _ := json.MarshalIndent(p, "", "  ")
			log.Printf("Product:\n%s", data)
		}

		// Get by category
		products, _ := q.GetByCategory(ctx, "electronics")
		log.Printf("\nElectronics category (%d products):", len(products))
		for _, p := range products {
			log.Printf("  - %s: $%.2f (stock=%d inStock=%v)", p.Name, p.Price, p.Stock, p.InStock)
		}

	default: // demo: run all in sequence
		log.Println("Starting full CQRS demo...")

		// Start projection in background
		go func() {
			p := NewProjection()
			p.Run(ctx)
		}()
		time.Sleep(time.Second)

		// Send commands
		h := NewCommandHandler()
		h.Handle(ctx, CreateProductCommand{"prod-101", "Gaming Chair", "Ergonomic gaming chair", 599.00, 100, "furniture"})
		h.Handle(ctx, CreateProductCommand{"prod-102", "Mechanical Keyboard", "RGB gaming keyboard", 149.99, 500, "electronics"})
		h.Handle(ctx, UpdatePriceCommand{"prod-102", 129.99, "Weekend sale"})
		h.Handle(ctx, AdjustStockCommand{"prod-102", -50})
		h.writer.Close()

		time.Sleep(2 * time.Second)

		// Query
		q := NewQueryHandler()
		if p, err := q.GetProduct(ctx, "prod-102"); err == nil {
			log.Printf("✅ Query result: %s price=%.2f stock=%d inStock=%v",
				p.Name, p.Price, p.Stock, p.InStock)
		}
	}
}
