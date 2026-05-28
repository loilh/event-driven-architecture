package store

// Event Store using Kafka as the durable, ordered event log.
// Each account has its events on the same Kafka partition (keyed by account ID).
// This guarantees ordering of events per aggregate.

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/example/eda/event-sourcing/events"
)

const (
	brokerAddr = "localhost:9092"
	topic      = "account-events"
)

// ─── Envelope wraps any event for storage ──────────────────────────────────────
type EventEnvelope struct {
	EventID     string          `json:"event_id"`
	EventType   string          `json:"event_type"`
	AggregateID string          `json:"aggregate_id"`
	Version     int             `json:"version"`
	Timestamp   time.Time       `json:"timestamp"`
	Payload     json.RawMessage `json:"payload"` // the actual domain event
}

// ─── Event Store ───────────────────────────────────────────────────────────────
type EventStore struct {
	writer *kafka.Writer
}

func NewEventStore() *EventStore {
	return &EventStore{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokerAddr),
			Topic:                  topic,
			AllowAutoTopicCreation: true,
			RequiredAcks:           kafka.RequireAll, // all replicas must ack
			Balancer:               &kafka.Hash{},    // key-based partitioning
		},
	}
}

func (es *EventStore) Close() { es.writer.Close() }

// Append: persist uncommitted events to Kafka
func (es *EventStore) Append(ctx context.Context, domainEvents []any) error {
	var messages []kafka.Message

	for _, event := range domainEvents {
		env, err := toEnvelope(event)
		if err != nil {
			return fmt.Errorf("envelope: %w", err)
		}

		data, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("marshal: %w", err)
		}

		messages = append(messages, kafka.Message{
			Key:   []byte(env.AggregateID), // same aggregate → same partition → ordered
			Value: data,
			Headers: []kafka.Header{
				{Key: "event-type", Value: []byte(env.EventType)},
				{Key: "aggregate-id", Value: []byte(env.AggregateID)},
				{Key: "version", Value: []byte(fmt.Sprintf("%d", env.Version))},
			},
		})

		log.Printf("  💾 Appended [%s] aggregate=%s version=%d",
			env.EventType, env.AggregateID, env.Version)
	}

	return es.writer.WriteMessages(ctx, messages...)
}

// Load: replay all events for an aggregate from Kafka
// In production: use a snapshot + only replay recent events
func (es *EventStore) Load(ctx context.Context, aggregateID string) ([]any, error) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{brokerAddr},
		Topic:       topic,
		StartOffset: kafka.FirstOffset,
		MaxWait:     500 * time.Millisecond,
		// Note: to get events for ONE aggregate in production,
		// use a dedicated topic per aggregate, or a projection DB (CQRS)
	})
	defer reader.Close()

	var history []any
	deadline := time.Now().Add(3 * time.Second)
	ctx2, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	for {
		msg, err := reader.ReadMessage(ctx2)
		if err != nil {
			break // timeout = no more messages
		}

		var env EventEnvelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			continue
		}

		if env.AggregateID != aggregateID {
			continue // filter by aggregate
		}

		domainEvent, err := fromEnvelope(env)
		if err != nil {
			log.Printf("fromEnvelope: %v", err)
			continue
		}

		history = append(history, domainEvent)
	}

	return history, nil
}

// ─── Serialization helpers ─────────────────────────────────────────────────────

func toEnvelope(event any) (EventEnvelope, error) {
	payload, err := json.Marshal(event)
	if err != nil {
		return EventEnvelope{}, err
	}

	var base events.BaseEvent
	if err := json.Unmarshal(payload, &base); err != nil {
		return EventEnvelope{}, err
	}

	return EventEnvelope{
		EventID:     base.EventID,
		EventType:   base.EventType,
		AggregateID: base.AggregateID,
		Version:     base.Version,
		Timestamp:   base.Timestamp,
		Payload:     payload,
	}, nil
}

func fromEnvelope(env EventEnvelope) (any, error) {
	switch env.EventType {
	case events.EventAccountOpened:
		var e events.AccountOpenedEvent
		return e, json.Unmarshal(env.Payload, &e)
	case events.EventMoneyDeposited:
		var e events.MoneyDepositedEvent
		return e, json.Unmarshal(env.Payload, &e)
	case events.EventMoneyWithdrawn:
		var e events.MoneyWithdrawnEvent
		return e, json.Unmarshal(env.Payload, &e)
	case events.EventAccountClosed:
		var e events.AccountClosedEvent
		return e, json.Unmarshal(env.Payload, &e)
	default:
		return nil, fmt.Errorf("unknown event type: %s", env.EventType)
	}
}
