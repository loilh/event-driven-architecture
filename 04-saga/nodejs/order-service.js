// Saga — Order Service (Choreography via RabbitMQ)
// Publishes: order.created
// Listens:   inventory.reserved → order.completed
//            payment.failed     → order.compensated
//            inventory.failed   → order.compensated

import amqp from 'amqplib';

const RABBIT_URL = 'amqp://localhost';
const EXCHANGE   = 'saga.events';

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

// ─── Order Service ─────────────────────────────────────────────────────────────

async function main() {
  const conn = await amqp.connect(RABBIT_URL);
  const pubCh = await conn.createChannel();
  const subCh = await conn.createChannel();

  await pubCh.assertExchange(EXCHANGE, 'topic', { durable: true });

  // Subscribe to saga outcome events
  const { queue } = await subCh.assertQueue('order-saga-results-node', { durable: true });
  for (const key of ['inventory.reserved', 'payment.failed', 'inventory.failed']) {
    await subCh.bindQueue(queue, EXCHANGE, key);
  }
  await subCh.prefetch(1);

  // Publish sample orders
  const orders = [
    {
      order_id:    'ord-101',
      customer_id: 'cust-X',
      items: [
        { product_id: 'prod-001', quantity: 2, price: 49.99 },
        { product_id: 'prod-002', quantity: 1, price: 199.99 },
      ],
      total: 299.97,
    },
    {
      order_id:    'ord-102',
      customer_id: 'cust-Y',
      items: [{ product_id: 'prod-003', quantity: 5, price: 9.99 }],
      total: 49.95,
    },
    {
      order_id:    'ord-103',
      customer_id: 'cust-Z',
      items: [{ product_id: 'prod-004', quantity: 1, price: 1500.00 }],
      total: 1500.00,
    },
  ];

  console.log('🛒 Order Service started (Node.js)');
  console.log('📋 Submitting orders...');

  for (let i = 0; i < orders.length; i++) {
    await sleep(i * 600);
    await publish(pubCh, 'order.created', orders[i].order_id, orders[i]);
  }

  // Listen for saga results
  console.log('👂 Listening for saga outcomes...');

  subCh.consume(queue, async (msg) => {
    if (!msg) return;

    let ev;
    try { ev = JSON.parse(msg.content.toString()); }
    catch { subCh.nack(msg, false, false); return; }

    switch (ev.event_type) {
      case 'inventory.reserved':
        console.log(`✅ [order-service] Order ${ev.order_id} COMPLETED — inventory reserved`);
        await publish(pubCh, 'order.completed', ev.order_id, ev.payload);
        break;

      case 'payment.failed':
        console.log(`⚠️  [order-service] Order ${ev.order_id} CANCELLED — payment failed: ${ev.reason}`);
        await publish(pubCh, 'order.compensated', ev.order_id, ev.payload, `payment failed: ${ev.reason}`);
        break;

      case 'inventory.failed':
        console.log(`⚠️  [order-service] Order ${ev.order_id} CANCELLED — inventory failed: ${ev.reason}`);
        await publish(pubCh, 'order.compensated', ev.order_id, ev.payload, `inventory failed: ${ev.reason}`);
        break;
    }

    subCh.ack(msg);
  });

  process.on('SIGINT', async () => {
    console.log('\nOrder Service shutting down...');
    await conn.close();
    process.exit(0);
  });
}

main().catch(console.error);
