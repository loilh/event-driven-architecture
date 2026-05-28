import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'order-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'order-processor-node' });

// ─── Event handlers ───────────────────────────────────────────────────────────
const handlers = {
  'order.created':   (e) => console.log(`  → Creating order ${e.order_id} for user ${e.user_id}`),
  'order.updated':   (e) => console.log(`  → Updating order ${e.order_id}`),
  'order.shipped':   (e) => console.log(`  → Order ${e.order_id} shipped!`),
  'order.cancelled': (e) => console.log(`  → Order ${e.order_id} cancelled`),
};

// ─── Main ─────────────────────────────────────────────────────────────────────
async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  console.log('📥 Kafka consumer connected | topic=orders group=order-processor-node');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log(
        `📨 [partition=${partition} offset=${message.offset}] ` +
        `type=${event.event_type.padEnd(20)} event_id=${event.event_id} ` +
        `order_id=${event.order_id} amount=${event.amount}`
      );

      const handler = handlers[event.event_type];
      if (handler) {
        handler(event);
      } else {
        console.log(`  ⚠️  Unknown event type: ${event.event_type}`);
      }
    },
  });
}

// Graceful shutdown
const shutdown = async () => {
  console.log('\nShutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

run().catch(console.error);
