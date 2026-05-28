import { Kafka, Partitioners } from 'kafkajs';

// ─── Config ────────────────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: 'order-producer',
  brokers: ['localhost:9092'],
  retry: { initialRetryTime: 300, retries: 10 },
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

// ─── Event factory ─────────────────────────────────────────────────────────────
const EVENT_TYPES = ['order.created', 'order.updated', 'order.shipped', 'order.cancelled'];

function makeOrderEvent(i) {
  return {
    event_id: `evt-${String(i).padStart(4, '0')}`,
    event_type: EVENT_TYPES[Math.floor(Math.random() * EVENT_TYPES.length)],
    order_id: `ord-${String(Math.floor(Math.random() * 1000)).padStart(4, '0')}`,
    user_id:  `usr-${String(Math.floor(Math.random() * 100)).padStart(4, '0')}`,
    amount:   parseFloat((Math.random() * 100).toFixed(2)),
    status:   'pending',
    timestamp: new Date().toISOString(),
  };
}

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

// ─── Main ──────────────────────────────────────────────────────────────────────
async function run() {
  await producer.connect();
  console.log('🚀 Kafka producer connected → topic: orders');

  for (let i = 1; i <= 20; i++) {
    const event = makeOrderEvent(i);

    await producer.send({
      topic: 'orders',
      messages: [
        {
          key: event.order_id,          // same order_id → same partition (ordered)
          value: JSON.stringify(event),
          headers: {
            'content-type': 'application/json',
            'event-type': event.event_type,
          },
        },
      ],
    });

    console.log(`✅ Published [${event.event_type}] event_id=${event.event_id} order_id=${event.order_id} amount=${event.amount}`);
    await sleep(500);
  }

  await producer.disconnect();
  console.log('Producer done.');
}

run().catch(console.error);
