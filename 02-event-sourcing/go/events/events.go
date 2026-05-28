package events

import "time"

// ─── Event types ───────────────────────────────────────────────────────────────
// In Event Sourcing every state change is stored as an immutable event.
// Current state = replay of all events from the beginning.

const (
	EventAccountOpened    = "account.opened"
	EventMoneyDeposited   = "account.money_deposited"
	EventMoneyWithdrawn   = "account.money_withdrawn"
	EventAccountClosed    = "account.closed"
	EventTransferInitiated = "account.transfer_initiated"
)

// ─── Base event ────────────────────────────────────────────────────────────────
type BaseEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	AggregateID string    `json:"aggregate_id"` // Account ID — Kafka partition key
	Version     int       `json:"version"`       // monotonically increasing per aggregate
	Timestamp   time.Time `json:"timestamp"`
}

// ─── Domain events ─────────────────────────────────────────────────────────────
type AccountOpenedEvent struct {
	BaseEvent
	OwnerName      string  `json:"owner_name"`
	InitialBalance float64 `json:"initial_balance"`
	Currency       string  `json:"currency"`
}

type MoneyDepositedEvent struct {
	BaseEvent
	Amount        float64 `json:"amount"`
	BalanceAfter  float64 `json:"balance_after"`
	Description   string  `json:"description"`
}

type MoneyWithdrawnEvent struct {
	BaseEvent
	Amount        float64 `json:"amount"`
	BalanceAfter  float64 `json:"balance_after"`
	Description   string  `json:"description"`
}

type AccountClosedEvent struct {
	BaseEvent
	Reason        string  `json:"reason"`
	FinalBalance  float64 `json:"final_balance"`
}
