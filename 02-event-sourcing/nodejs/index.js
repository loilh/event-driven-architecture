// Event Sourcing — Node.js (mirrors the Go implementation)
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';

// ─── Event types ───────────────────────────────────────────────────────────────
const Events = {
  ACCOUNT_OPENED:   'account.opened',
  MONEY_DEPOSITED:  'account.money_deposited',
  MONEY_WITHDRAWN:  'account.money_withdrawn',
  ACCOUNT_CLOSED:   'account.closed',
};

// ─── Account Aggregate ─────────────────────────────────────────────────────────
class Account {
  constructor() {
    this.id = null;
    this.ownerName = null;
    this.balance = 0;
    this.currency = 'USD';
    this.status = null;
    this.version = 0;
    this._uncommitted = [];
  }

  // ── Commands ──────────────────────────────────────────────────────────────────

  static open(id, ownerName, initialBalance) {
    if (initialBalance < 0) throw new Error('Initial balance cannot be negative');
    const acc = new Account();
    const event = {
      event_id: uuidv4(), event_type: Events.ACCOUNT_OPENED,
      aggregate_id: id, version: 1, timestamp: new Date().toISOString(),
      owner_name: ownerName, initial_balance: initialBalance, currency: 'USD',
    };
    acc._applyAndRecord(event);
    return acc;
  }

  deposit(amount, description) {
    if (this.status !== 'active') throw new Error('Account is not active');
    if (amount <= 0) throw new Error('Deposit amount must be positive');
    const event = {
      event_id: uuidv4(), event_type: Events.MONEY_DEPOSITED,
      aggregate_id: this.id, version: this.version + 1, timestamp: new Date().toISOString(),
      amount, balance_after: this.balance + amount, description,
    };
    this._applyAndRecord(event);
    return this;
  }

  withdraw(amount, description) {
    if (this.status !== 'active') throw new Error('Account is not active');
    if (amount <= 0) throw new Error('Withdrawal amount must be positive');
    if (amount > this.balance) throw new Error(`Insufficient funds: balance=${this.balance} requested=${amount}`);
    const event = {
      event_id: uuidv4(), event_type: Events.MONEY_WITHDRAWN,
      aggregate_id: this.id, version: this.version + 1, timestamp: new Date().toISOString(),
      amount, balance_after: this.balance - amount, description,
    };
    this._applyAndRecord(event);
    return this;
  }

  close(reason) {
    if (this.status === 'closed') throw new Error('Account already closed');
    const event = {
      event_id: uuidv4(), event_type: Events.ACCOUNT_CLOSED,
      aggregate_id: this.id, version: this.version + 1, timestamp: new Date().toISOString(),
      reason, final_balance: this.balance,
    };
    this._applyAndRecord(event);
    return this;
  }

  // ── Apply: pure state update (no side effects) ────────────────────────────────

  _apply(event) {
    switch (event.event_type) {
      case Events.ACCOUNT_OPENED:
        this.id = event.aggregate_id;
        this.ownerName = event.owner_name;
        this.balance = event.initial_balance;
        this.currency = event.currency;
        this.status = 'active';
        this.version = event.version;
        break;
      case Events.MONEY_DEPOSITED:
        this.balance = event.balance_after;
        this.version = event.version;
        break;
      case Events.MONEY_WITHDRAWN:
        this.balance = event.balance_after;
        this.version = event.version;
        break;
      case Events.ACCOUNT_CLOSED:
        this.status = 'closed';
        this.version = event.version;
        break;
    }
  }

  _applyAndRecord(event) {
    this._apply(event);
    this._uncommitted.push(event);
  }

  // ── Rebuild from history ───────────────────────────────────────────────────────

  static fromHistory(events) {
    const acc = new Account();
    for (const event of events) acc._apply(event);
    return acc;
  }

  getUncommitted() { return [...this._uncommitted]; }
  clearUncommitted() { this._uncommitted = []; }
  toString() {
    return `Account{id=${this.id} owner=${this.ownerName} balance=${this.balance.toFixed(2)} ${this.currency} status=${this.status} version=${this.version}}`;
  }
}

// ─── Event Store (Kafka) ───────────────────────────────────────────────────────
class EventStore {
  constructor() {
    this.kafka = new Kafka({ clientId: 'event-store', brokers: ['localhost:9092'] });
    this.producer = this.kafka.producer();
    this.topic = 'account-events';
  }

  async connect() { await this.producer.connect(); }
  async disconnect() { await this.producer.disconnect(); }

  async append(domainEvents) {
    const messages = domainEvents.map(event => ({
      key: event.aggregate_id,              // same aggregate → same partition
      value: JSON.stringify({               // envelope wrapping domain event
        event_id: event.event_id,
        event_type: event.event_type,
        aggregate_id: event.aggregate_id,
        version: event.version,
        timestamp: event.timestamp,
        payload: event,
      }),
      headers: {
        'event-type': event.event_type,
        'aggregate-id': event.aggregate_id,
        'version': String(event.version),
      },
    }));

    await this.producer.send({ topic: this.topic, messages });

    for (const e of domainEvents) {
      console.log(`  💾 Appended [${e.event_type}] aggregate=${e.aggregate_id} version=${e.version}`);
    }
  }

  async load(aggregateId) {
    const consumer = this.kafka.consumer({ groupId: `replay-${aggregateId}-${Date.now()}` });
    await consumer.connect();
    await consumer.subscribe({ topic: this.topic, fromBeginning: true });

    const history = [];
    let lastOffset = -1n;

    // Get current end offset to know when to stop
    const admin = this.kafka.admin();
    await admin.connect();
    const offsets = await admin.fetchTopicOffsets(this.topic);
    const endOffset = BigInt(offsets[0]?.high ?? 0);
    await admin.disconnect();

    if (endOffset === 0n) {
      await consumer.disconnect();
      return [];
    }

    await new Promise((resolve) => {
      consumer.run({
        eachMessage: async ({ message }) => {
          const envelope = JSON.parse(message.value.toString());
          lastOffset = BigInt(message.offset);
          if (envelope.aggregate_id === aggregateId) {
            history.push(envelope.payload);
          }
          if (lastOffset >= endOffset - 1n) resolve();
        },
      });
      setTimeout(resolve, 3000); // safety timeout
    });

    await consumer.disconnect();
    return history.sort((a, b) => a.version - b.version);
  }
}

// ─── Demo ─────────────────────────────────────────────────────────────────────
async function main() {
  const es = new EventStore();
  await es.connect();

  const accountId = 'acc-002';

  // Scenario 1: Open and transact
  console.log('═══════════════════════════════════════════');
  console.log(' SCENARIO 1: Open account + transactions');
  console.log('═══════════════════════════════════════════');

  const acc = Account.open(accountId, 'Bob Tran', 2000);
  console.log(`✅ Opened: ${acc}`);

  acc.deposit(800, 'Monthly salary');
  console.log(`✅ Deposited $800: ${acc}`);

  acc.withdraw(350, 'Rent payment');
  console.log(`✅ Withdrew $350: ${acc}`);

  acc.deposit(200, 'Side project');
  console.log(`✅ Deposited $200: ${acc}`);

  const uncommitted = acc.getUncommitted();
  console.log(`\n💾 Persisting ${uncommitted.length} events to Kafka...`);
  await es.append(uncommitted);
  acc.clearUncommitted();
  console.log(`✅ Events persisted. Final state: ${acc}`);

  // Scenario 2: Rebuild from events
  console.log('\n═══════════════════════════════════════════');
  console.log(' SCENARIO 2: Rebuild from event history');
  console.log('═══════════════════════════════════════════');

  await new Promise(r => setTimeout(r, 1000)); // wait for Kafka

  const history = await es.load(accountId);
  console.log(`📜 Found ${history.length} events for account ${accountId}`);

  const rebuilt = Account.fromHistory(history);
  console.log(`✅ Rebuilt state: ${rebuilt}`);
  console.log(`   Balance matches: ${acc.balance === rebuilt.balance} (expected ${acc.balance} got ${rebuilt.balance})`);

  // Scenario 3: Point-in-time
  console.log('\n═══════════════════════════════════════════');
  console.log(' SCENARIO 3: Point-in-time (after 2 events)');
  console.log('═══════════════════════════════════════════');

  if (history.length >= 2) {
    const partial = Account.fromHistory(history.slice(0, 2));
    console.log(`✅ State after 2 events: ${partial}`);
  }

  // Scenario 4: Business rules
  console.log('\n═══════════════════════════════════════════');
  console.log(' SCENARIO 4: Business rule enforcement');
  console.log('═══════════════════════════════════════════');

  try {
    acc.withdraw(99999, 'Too much');
  } catch (e) {
    console.log(`❌ Withdrawal rejected: ${e.message}`);
  }
  console.log(`✅ Balance unchanged: ${acc}`);

  await es.disconnect();
}

main().catch(console.error);
