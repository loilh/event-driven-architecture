import amqp from 'amqplib';

const AMQP_URL    = 'amqp://guest:guest@localhost:5672';
const EXCHANGE    = 'user.events';
const BINDING_KEY = 'user.*';           // matches user.registered, user.updated, etc.

const handlers = {
  'user.registered':       (e) => console.log(`  → Sending welcome email to ${e.email}`),
  'user.updated':          (e) => console.log(`  → Updating profile for ${e.user_id}`),
  'user.deleted':          (e) => console.log(`  → Cleaning up data for ${e.user_id}`),
  'user.password_changed': (e) => console.log(`  → Sending security alert to ${e.email}`),
};

async function run() {
  const conn = await amqp.connect(AMQP_URL);
  const ch   = await conn.createChannel();

  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });

  // Auto-named, exclusive, auto-delete queue
  const q = await ch.assertQueue('', { exclusive: true });
  await ch.bindQueue(q.queue, EXCHANGE, BINDING_KEY);

  // Fair dispatch: process 1 at a time
  ch.prefetch(1);

  console.log(`📥 RabbitMQ consumer | exchange=${EXCHANGE} binding=${BINDING_KEY} queue=${q.queue}`);
  console.log('Waiting for messages. Ctrl+C to exit.\n');

  ch.consume(q.queue, (msg) => {
    if (!msg) return;

    const event = JSON.parse(msg.content.toString());
    console.log(
      `📨 [routing_key=${msg.fields.routingKey.padEnd(25)}] ` +
      `event_id=${event.event_id} user_id=${event.user_id} email=${event.email}`
    );

    const handler = handlers[event.event_type];
    if (handler) handler(event);
    else console.log(`  ⚠️  Unhandled: ${event.event_type}`);

    ch.ack(msg);   // manual ack
  }, { noAck: false });

  process.on('SIGINT', async () => {
    console.log('\nShutting down...');
    await ch.close();
    await conn.close();
    process.exit(0);
  });
}

run().catch(console.error);
