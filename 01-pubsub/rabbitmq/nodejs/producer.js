import amqp from 'amqplib';

const AMQP_URL = 'amqp://guest:guest@localhost:5672';
const EXCHANGE  = 'user.events';
const EVENT_TYPES = ['user.registered', 'user.updated', 'user.deleted', 'user.password_changed'];

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function run() {
  const conn = await amqp.connect(AMQP_URL);
  const ch   = await conn.createChannel();

  // Declare topic exchange (same as Go side — idempotent)
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });

  console.log(`🚀 RabbitMQ producer connected → exchange: ${EXCHANGE} (topic)`);

  for (let i = 1; i <= 15; i++) {
    const eventType = EVENT_TYPES[Math.floor(Math.random() * EVENT_TYPES.length)];
    const event = {
      event_id:   `evt-${String(i).padStart(4, '0')}`,
      event_type: eventType,
      user_id:    `usr-${String(Math.floor(Math.random() * 100)).padStart(3, '0')}`,
      email:      `user${Math.floor(Math.random() * 100)}@example.com`,
      data:       { source: 'web', ip: '192.168.1.1' },
      timestamp:  new Date().toISOString(),
    };

    ch.publish(
      EXCHANGE,
      eventType,                         // routing key
      Buffer.from(JSON.stringify(event)),
      {
        contentType:  'application/json',
        deliveryMode: 2,                 // persistent
        messageId:    event.event_id,
        timestamp:    Math.floor(Date.now() / 1000),
      }
    );

    console.log(`✅ Published [routing_key=${eventType}] event_id=${event.event_id} user_id=${event.user_id}`);
    await sleep(400);
  }

  await ch.close();
  await conn.close();
  console.log('Producer done.');
}

run().catch(console.error);
