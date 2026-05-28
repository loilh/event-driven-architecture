# ⚡ Event-Driven Architecture — Go & Node.js Examples

> Side-by-side implementations of core EDA patterns in **Go** and **Node.js**.
> Every pattern is implemented with **real broker connections** — no mocks.

---

## 🗺️ Patterns & Brokers

| Pattern | Broker Used | Go | Node.js |
|---------|------------|-----|---------|
| **Pub/Sub** | Kafka, RabbitMQ, Redis Streams, NATS | ✅ | ✅ |
| **Event Sourcing** | Kafka (as event log) | ✅ | ✅ |
| **CQRS** | Kafka + Redis (read model) | ✅ | ✅ |
| **Saga (Choreography)** | RabbitMQ | ✅ | ✅ |

---

## 🚀 Quick Start

### 1. Start all brokers

```bash
docker-compose up -d
# Wait ~30 seconds for Kafka to be ready
docker-compose ps   # verify all healthy
```

**Broker UIs:**
| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8090 | — |
| RabbitMQ | http://localhost:15672 | guest / guest |
| Redis Insight | http://localhost:5540 | — |
| NATS Monitor | http://localhost:8222 | — |

### 2. Run any example

**Go:**
```bash
cd 01-pubsub/kafka/go
go mod tidy
# Terminal 1
go run consumer/main.go
# Terminal 2
go run producer/main.go
```

**Node.js:**
```bash
cd 01-pubsub/kafka/nodejs
npm install
# Terminal 1
node consumer.js
# Terminal 2
node producer.js
```

---

## 📁 Repository Structure

```
event-driven-architecture/
│
├── docker-compose.yml          ← All brokers: Kafka, RabbitMQ, Redis, NATS
│
├── 01-pubsub/                  ← Publish/Subscribe pattern
│   ├── kafka/
│   │   ├── go/                 producer + consumer
│   │   └── nodejs/             producer + consumer
│   ├── rabbitmq/
│   │   ├── go/
│   │   └── nodejs/
│   ├── redis/
│   │   ├── go/
│   │   └── nodejs/
│   └── nats/
│       ├── go/
│       └── nodejs/
│
├── 02-event-sourcing/          ← Store state as immutable event log
│   ├── go/
│   └── nodejs/
│
├── 03-cqrs/                    ← Separate write (commands) from read (queries)
│   ├── go/
│   └── nodejs/
│
└── 04-saga/                    ← Distributed transaction via choreography
    ├── go/
    └── nodejs/
```

---

## 📖 Pattern Overview

### Pub/Sub (Publish/Subscribe)
Publishers emit events without knowing who consumes them. Multiple consumers can independently receive the same event (fan-out). Decouples producers from consumers completely.

```
Producer → [Broker Topic/Exchange] → Consumer A
                                  → Consumer B
                                  → Consumer C
```

**When to use:** Notifications, audit logging, data pipeline fan-out, real-time dashboards.

---

### Event Sourcing
Instead of storing current state, store every state change as an immutable event. Current state is derived by replaying events. The event log is the source of truth.

```
Command → Aggregate → Emit Events → Event Store (Kafka topic)
                                 → Rebuild state by replaying events
```

**When to use:** Audit trail requirements, time-travel debugging, financial systems, GDPR compliance (events as facts).

---

### CQRS (Command Query Responsibility Segregation)
Separate the write model (Commands → events) from the read model (projections for fast queries). Each side is optimized independently.

```
Write side:  Command → Handler → Emit Event → Kafka
Read side:   Event → Projection → Redis (denormalized read model)
             Query → Read from Redis (fast!)
```

**When to use:** High-read / high-write systems, when read and write scaling needs differ, complex domain logic.

---

### Saga Pattern (Choreography)
Manage distributed transactions across services without a central coordinator. Each service listens for events and emits the next event in the chain. On failure, emit compensating events to undo previous steps.

```
OrderService → order.created
  → PaymentService (listens) → payment.processed OR payment.failed
      → InventoryService (listens) → inventory.reserved OR inventory.failed
          → order.completed OR order.compensated (rollback)
```

**When to use:** Multi-service business workflows, when you need eventual consistency across services.

---

## 🔧 Dependencies

**Go (per module):**
- Kafka: `github.com/segmentio/kafka-go`
- RabbitMQ: `github.com/rabbitmq/amqp091-go`
- Redis: `github.com/redis/go-redis/v9`
- NATS: `github.com/nats-io/nats.go`

**Node.js (per module):**
- Kafka: `kafkajs`
- RabbitMQ: `amqplib`
- Redis: `ioredis`
- NATS: `nats`
