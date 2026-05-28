// Saga — Payment Service (Choreography via RabbitMQ)
// Listens:   order.created    → process payment (80% success)
//            inventory.failed → refund payment (compensation)
// Publishes: payment.processed | payment.failed | payment.refunded

import amqp from 'amqplib';

const RABBIT_URL = 'amqp://localhost';
const EXCHANGE   = 'saga.events';

// In-memory transaction ledger: orderID → transactionID
const transactions = new Map();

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

// ─── Handlers ─────────────────────────────────────────────────────────────────

async function processPayment(ch, ev) {
  const orderID    = ev.order_id;
  const customerID = ev.payload?.customer_id ?? 'unknown';
  const total      = ev.payload?.total ?? 0;

  console.log(`💳 [payment-service] Processing payment: order=${orderID} amount=$${total.toFixed(2)}`);
  await sleep(300);

  if (Math.random() < 0.80) {
    const txID = `tx-${Date.now()}`;
    transactions.set(orderID, txID);

    const result = {
      order_id:       orderID,
      customer_id:    customerID,
      amount:         total,
      transaction_id: txID,
      status:         'captured',
    };
    await publish(ch, 'payment.processed', orderID, result);
    console.log(`  ✅ Payment captured: tx=${txID}`);
  } else {
    const result = {
      order_id:    orderID,
      customer_id: customerID,
      amount:      total,
      status:      'declined',
    };
    await publish(ch, 'payment.failed', orderID, result, 'card declined');
    console.log(`  ❌ Payment declined for order=${orderID}`);
  }
}

async function refundPayment(ch, ev) {
  const orderID = ev.order_id;
  const txID = transactions.get(orderID);

  if (!txID) {
    console.log(`  ⚠️  No transaction for order=${orderID}, skipping refund`);
    return;
  }

  console.log(`💸 [payment-service] Refunding tx=${txID} for order=${orderID}`);
  await sleep(200);

  const result = {
    order_id:       orderID,
    transaction_id: txID,
    refund_id:      `ref-${Date.now()}`,
    status:         'refunded',
  };
  transactions.delete(orderID);
  await publish(ch, 'payment.refunded', orderID, result, 'compensation for inventory failure');
  console.log(`  ✅ Refund issued for order=${orderID} tx=${txID}`);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main() {
  const conn = await amqp.connect(RABBIT_URL);
  const pubCh = await conn.createChannel();
  const subCh = await conn.createChannel();

  await pubCh.assertExchange(EXCHANGE, 'topic', { durable: true });

  const { queue } = await subCh.assertQueue('payment-service-queue-node', { durable: true });
  for (const key of ['order.created', 'inventory.failed']) {
    await subCh.bindQueue(queue, EXCHANGE, key);
  }
  await subCh.prefetch(1);

  console.log('💳 Payment Service started (Node.js) — listening for order.created / inventory.failed...');

  subCh.consume(queue, async (msg) => {
    if (!msg) return;

    let ev;
    try { ev = JSON.parse(msg.content.toString()); }
    catch { subCh.nack(msg, false, false); return; }

    try {
      switch (ev.event_type) {
        case 'order.created':    await processPayment(pubCh, ev); break;
        case 'inventory.failed': await refundPayment(pubCh, ev);  break;
      }
      subCh.ack(msg);
    } catch (err) {
      console.error(`Handler error: ${err.message}`);
      subCh.nack(msg, false, false);
    }
  });

  process.on('SIGINT', async () => {
    console.log('\nPayment Service shutting down...');
    await conn.close();
    process.exit(0);
  });
}

main().catch(console.error);
