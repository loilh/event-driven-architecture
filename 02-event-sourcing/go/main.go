package main

// Event Sourcing Demo — Bank Account
//
// Pattern:
//   Command → Aggregate (domain logic) → Uncommitted Events
//   → Event Store (Kafka) → Publish to projections/listeners
//   → Rebuild state by replaying events from Event Store

import (
	"context"
	"log"
	"time"

	"github.com/example/eda/event-sourcing/aggregate"
	"github.com/example/eda/event-sourcing/store"
)

func main() {
	es := store.NewEventStore()
	defer es.Close()

	ctx := context.Background()

	// ── Scenario 1: Open account and perform transactions ──────────────────────
	log.Println("═══════════════════════════════════════════")
	log.Println(" SCENARIO 1: Open account + transactions")
	log.Println("═══════════════════════════════════════════")

	accountID := "acc-001"

	// Command: open account
	acc, err := aggregate.OpenAccount(accountID, "Alice Nguyen", 1000.00)
	if err != nil {
		log.Fatalf("OpenAccount: %v", err)
	}
	log.Printf("✅ Opened: %s", acc)

	// Command: deposit
	acc.Deposit(500.00, "Salary payment")
	log.Printf("✅ Deposited $500: %s", acc)

	// Command: withdraw
	acc.Withdraw(200.00, "Grocery shopping")
	log.Printf("✅ Withdrew $200: %s", acc)

	// Command: another deposit
	acc.Deposit(100.00, "Freelance payment")
	log.Printf("✅ Deposited $100: %s", acc)

	// Persist all uncommitted events to Kafka
	uncommitted := acc.GetUncommittedEvents()
	log.Printf("\n💾 Persisting %d events to Kafka...", len(uncommitted))

	if err := es.Append(ctx, uncommitted); err != nil {
		log.Fatalf("Append: %v", err)
	}
	acc.ClearUncommittedEvents()
	log.Printf("✅ Events persisted. Final state: %s\n", acc)

	// ── Scenario 2: Rebuild state from events (time-travel) ────────────────────
	log.Println("═══════════════════════════════════════════")
	log.Println(" SCENARIO 2: Rebuild from event history")
	log.Println("═══════════════════════════════════════════")

	time.Sleep(time.Second) // wait for Kafka to receive messages

	history, err := es.Load(ctx, accountID)
	if err != nil {
		log.Fatalf("Load: %v", err)
	}

	log.Printf("📜 Found %d events for account %s", len(history), accountID)

	rebuiltAccount := aggregate.RebuildFromEvents(history)
	log.Printf("✅ Rebuilt state: %s", rebuiltAccount)
	log.Printf("   Balance matches: %v (expected %.2f got %.2f)",
		acc.Balance == rebuiltAccount.Balance, acc.Balance, rebuiltAccount.Balance)

	// ── Scenario 3: Point-in-time reconstruction ───────────────────────────────
	log.Println("\n═══════════════════════════════════════════")
	log.Println(" SCENARIO 3: Point-in-time balance (after 2 events)")
	log.Println("═══════════════════════════════════════════")

	// Replay only first 2 events = state after account open + first deposit
	if len(history) >= 2 {
		partial := aggregate.RebuildFromEvents(history[:2])
		log.Printf("✅ State after 2 events: %s", partial)
	}

	// ── Scenario 4: Insufficient funds (business rule) ─────────────────────────
	log.Println("\n═══════════════════════════════════════════")
	log.Println(" SCENARIO 4: Business rule enforcement")
	log.Println("═══════════════════════════════════════════")

	if err := acc.Withdraw(99999.00, "Too much"); err != nil {
		log.Printf("❌ Withdrawal rejected: %v", err)
	}
	log.Printf("✅ Balance unchanged: %s", acc)
}
