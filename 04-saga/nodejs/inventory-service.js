// Saga — Inventory Service (Choreography via RabbitMQ)
// Listens:   payment.processed → reserve inventory (90% success)
// Publishes: inventory.reserved | inventory.failed

import amqp from 'amqplib';

const RABBIT_URL = 'amqp://localhost';
const EXCHANGE   = 'saga.events';

// Simulated stock levels
const stock = {
  'prod-001': 10,
  'prod-002': 5,
  'prod-003': 50,
  'prod-004': 0,  // intentionally out of stock for demo
};

// ─── Helpers ───────────────────────────────────────────────────────────────────

function makeEvent(eventType, orderID, payload, reason = '') {
  return {
    event_id:   `evt-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
    event_type: eventType,
    order_id:   orderID,
    timestamp:  new Date().toISOString(),
    payload,
    reason,
  };
}

async function publish(ch, eventType, orderID, payload, reason = '') {
  const event = makeEvent(eventType, orderID, payload, reason);
  ch.publish(EXCHANGE, eventType, Buffer.from(JSON.stringify(event)), {
    contentType: 'application/json',
    deliveryMode: 2,
  });
  console.log(`  📤 Published [${eventType}] order=${orderID} ${reason}`);
}

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

// ─── Handler ───────────────────────────────────────────────────────────────────

async function reserveInventory(ch, ev) {
  const orderID = ev.order_id;
  console.log(`📦 [inventory-service] Reserving inventory for order=${orderID}`);
  await sleep(400);

  // Try to extract items from the payment payload (which may carry original order items)
  const items = ev.payload?.items ?? [];

  if (items.length === 0) {
    // Fallback: 90% random success when no item list available
    if (Math.random() < 0.90) {
      const result = {
        order_id:       orderID,
        reservation_id: `res-${Date.now()}`,
        status:         'reserved',
      };
      await publish(ch, 'inventory.reserved', orderID, result);
      console.log(`  ✅ Inventory reserved for order=${orderID}`);
    } else {
      const result = { order_id: orderID, status: 'insufficient_stock' };
      await publish(ch, 'inventory.failed', orderID, result, 'insufficient stock');
      console.log(`  ❌ Inventory failed for order=${orderID}: insufficient stock`);
    }
    return;
  }

  // Check stock level for each item
  for (const item of items) {
    const available = stock[item.product_id] ?? (Math.floor(Math.random() * 20) + 1);
    if (stock[item.product_id] === undefined) stock[item.product_id] = available;

    if (available < item.quantity) {
      const result = {
        order_id:     orderID,
        status:       'insufficient_stock',
        fail_product: item.product_id,
      };
      const reason = `product ${item.product_id}: need ${item.quantity} have ${available}`;
      await publish(ch, 'inventory.failed', orderID, result, reason);
      console.log(`  ❌ Inventory failed: ${reason}`);
      return;
    }
  }

  // All items available — reserve them
  for (const item of items) {
    stock[item.product_id] -= item.quantity;
    console.log(`     Reserved ${item.quantity} × ${item.product_id} (remaining: ${stock[item.product_id]})`);
  }

  const result = {
    order_id:       orderID,
    reservation_id: `res-${Date.now()}`,
    items,
    status:         'reserved',
  };
  await publish(ch, 'inventory.reserved', orderID, result);
  console.log(`  ✅ Inventory reserved for order=${orderID}`);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main() {
  const conn = await amqp.connect(RABBIT_URL);
  const pubCh = await conn.createChannel();
  const subCh = await conn.createChannel();

  await pubCh.assertExchange(EXCHANGE, 'topic', { durable: true });

  const { queue } = await subCh.assertQueue('inventory-service-queue-node', { durable: true });
  await subCh.bindQueue(queue, EXCHANGE, 'payment.processed');
  await subCh.prefetch(1);

  console.log('📦 Inventory Service started (Node.js) — listening for payment.processed...');
  console.log(`   Stock levels: ${JSON.stringify(stock)}`);

  subCh.consume(queue, async (msg) => {
    if (!msg) return;

    let ev;
    try { ev = JSON.parse(msg.content.toString()); }
    catch { subCh.nack(msg, false, false); return; }

    try {
      if (ev.event_type === 'payment.processed') {
        await reserveInventory(pubCh, ev);
      }
      subCh.ack(msg);
    } catch (err) {
      console.error(`Handler error: ${err.message}`);
      subCh.nack(msg, false, false);
    }
  });

  process.on('SIGINT', async () => {
    console.log('\nInventory Service shutting down...');
    await conn.close();
    process.exit(0);
  });
}

main().catch(console.error);
