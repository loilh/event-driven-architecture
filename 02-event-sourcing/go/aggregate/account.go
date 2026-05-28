package aggregate

import (
	"errors"
	"fmt"
	"time"

	"github.com/example/eda/event-sourcing/events"
)

// ─── Account aggregate ─────────────────────────────────────────────────────────
// The aggregate is the domain object. It only knows about domain logic.
// It never reads from the database — it only processes events.
// State is rebuilt by calling Apply() for each event in order.

type AccountStatus string

const (
	StatusActive AccountStatus = "active"
	StatusClosed AccountStatus = "closed"
)

type Account struct {
	// Current state (rebuilt from events)
	ID        string
	OwnerName string
	Balance   float64
	Currency  string
	Status    AccountStatus
	Version   int // last applied event version

	// Uncommitted events (not yet persisted)
	uncommittedEvents []any
}

// ─── Commands (intent) → produce events ────────────────────────────────────────

func OpenAccount(id, ownerName string, initialBalance float64) (*Account, error) {
	if initialBalance < 0 {
		return nil, errors.New("initial balance cannot be negative")
	}

	acc := &Account{}
	event := events.AccountOpenedEvent{
		BaseEvent: events.BaseEvent{
			EventID:     fmt.Sprintf("evt-%s-open", id),
			EventType:   events.EventAccountOpened,
			AggregateID: id,
			Version:     1,
			Timestamp:   time.Now(),
		},
		OwnerName:      ownerName,
		InitialBalance: initialBalance,
		Currency:       "USD",
	}

	acc.apply(event)
	acc.uncommittedEvents = append(acc.uncommittedEvents, event)
	return acc, nil
}

func (a *Account) Deposit(amount float64, description string) error {
	if a.Status != StatusActive {
		return errors.New("account is not active")
	}
	if amount <= 0 {
		return errors.New("deposit amount must be positive")
	}

	event := events.MoneyDepositedEvent{
		BaseEvent: events.BaseEvent{
			EventID:     fmt.Sprintf("evt-%s-dep-%d", a.ID, a.Version+1),
			EventType:   events.EventMoneyDeposited,
			AggregateID: a.ID,
			Version:     a.Version + 1,
			Timestamp:   time.Now(),
		},
		Amount:       amount,
		BalanceAfter: a.Balance + amount,
		Description:  description,
	}

	a.apply(event)
	a.uncommittedEvents = append(a.uncommittedEvents, event)
	return nil
}

func (a *Account) Withdraw(amount float64, description string) error {
	if a.Status != StatusActive {
		return errors.New("account is not active")
	}
	if amount <= 0 {
		return errors.New("withdrawal amount must be positive")
	}
	if amount > a.Balance {
		return fmt.Errorf("insufficient funds: balance=%.2f requested=%.2f", a.Balance, amount)
	}

	event := events.MoneyWithdrawnEvent{
		BaseEvent: events.BaseEvent{
			EventID:     fmt.Sprintf("evt-%s-wd-%d", a.ID, a.Version+1),
			EventType:   events.EventMoneyWithdrawn,
			AggregateID: a.ID,
			Version:     a.Version + 1,
			Timestamp:   time.Now(),
		},
		Amount:       amount,
		BalanceAfter: a.Balance - amount,
		Description:  description,
	}

	a.apply(event)
	a.uncommittedEvents = append(a.uncommittedEvents, event)
	return nil
}

func (a *Account) Close(reason string) error {
	if a.Status == StatusClosed {
		return errors.New("account already closed")
	}

	event := events.AccountClosedEvent{
		BaseEvent: events.BaseEvent{
			EventID:     fmt.Sprintf("evt-%s-close", a.ID),
			EventType:   events.EventAccountClosed,
			AggregateID: a.ID,
			Version:     a.Version + 1,
			Timestamp:   time.Now(),
		},
		Reason:       reason,
		FinalBalance: a.Balance,
	}

	a.apply(event)
	a.uncommittedEvents = append(a.uncommittedEvents, event)
	return nil
}

// ─── Apply: rebuild state from events ──────────────────────────────────────────
// apply() ONLY updates state — no side effects, no validation of business rules.
// This is called both when handling new commands AND when replaying from event store.

func (a *Account) apply(event any) {
	switch e := event.(type) {
	case events.AccountOpenedEvent:
		a.ID        = e.AggregateID
		a.OwnerName = e.OwnerName
		a.Balance   = e.InitialBalance
		a.Currency  = e.Currency
		a.Status    = StatusActive
		a.Version   = e.Version

	case events.MoneyDepositedEvent:
		a.Balance  = e.BalanceAfter
		a.Version  = e.Version

	case events.MoneyWithdrawnEvent:
		a.Balance  = e.BalanceAfter
		a.Version  = e.Version

	case events.AccountClosedEvent:
		a.Status   = StatusClosed
		a.Version  = e.Version
	}
}

// ─── Rebuild from event history (time-travel) ───────────────────────────────────

func RebuildFromEvents(history []any) *Account {
	acc := &Account{}
	for _, event := range history {
		acc.apply(event)
	}
	return acc
}

// ─── Uncommitted events management ─────────────────────────────────────────────

func (a *Account) GetUncommittedEvents() []any {
	return a.uncommittedEvents
}

func (a *Account) ClearUncommittedEvents() {
	a.uncommittedEvents = nil
}

func (a *Account) String() string {
	return fmt.Sprintf("Account{id=%s owner=%s balance=%.2f %s status=%s version=%d}",
		a.ID, a.OwnerName, a.Balance, a.Currency, a.Status, a.Version)
}
