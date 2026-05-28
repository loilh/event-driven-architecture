import { connect, JSONCodec, AckPolicy, DeliverPolicy } from 'nats';

const jc = JSONCodec();

const handlers = {
  email: (e) => console.log(`  → 📧 Sending email to user ${e.user_id}: ${e.title}`),
  sms:   (e) => console.log(`  → 📱 Sending SMS to user ${e.user_id}: ${e.body}`),
  push:  (e) => console.log(`  → 🔔 Sending push to user ${e.user_id}: ${e.title}`),
};

async function run() {
  const nc  = await connect({ servers: 'nats://localhost:4222', name: 'notification-subscriber' });
  const js  = nc.jetstream();
  const jsm = await nc.jetstreamManager();

  // Create durable consumer in the NOTIFICATIONS stream
  try {
    await jsm.consumers.add('NOTIFICATIONS', {
      durable_name:    'notification-processor',
      filter_subject:  'notifications.>',
      ack_policy:      AckPolicy.Explicit,
      deliver_policy:  DeliverPolicy.New,
      max_deliver:     3,
      ack_wait:        30 * 1e9,  // 30s in nanoseconds
    });
  } catch (e) {
    if (!e.message.includes('consumer name already in use')) throw e;
  }

  // Get consumer and start processing
  const consumer = await js.consumers.get('NOTIFICATIONS', 'notification-processor');
  const messages = await consumer.consume({ max_messages: 50 });

  console.log('📥 NATS subscriber | subject=notifications.> group=notification-workers');
  console.log('Waiting for messages. Ctrl+C to exit.\n');

  for await (const msg of messages) {
    const event = jc.decode(msg.data);

    console.log(
      `📨 [subject=${msg.subject.padEnd(25)}] ` +
      `event_id=${event.event_id} user=${event.user_id} title="${event.title}"`
    );

    const handler = handlers[event.type];
    if (handler) {
      handler(event);
      msg.ack();             // success — remove from pending
    } else {
      console.log(`  ⚠️  Unknown type: ${event.type}`);
      msg.nak();             // redeliver
    }
  }

  process.on('SIGINT', async () => {
    console.log('\nShutting down...');
    messages.stop();
    await nc.drain();
    process.exit(0);
  });
}

run().catch(console.error);
