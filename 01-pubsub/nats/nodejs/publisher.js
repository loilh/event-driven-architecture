import { connect, StringCodec, JSONCodec } from 'nats';

const jc     = JSONCodec();
const TYPES  = ['email', 'sms', 'push'];
const TEMPLATES = [
  { title: 'Order Confirmed',  body: 'Your order has been confirmed' },
  { title: 'Payment Received', body: 'We received your payment' },
  { title: 'Shipping Update',  body: 'Your order is out for delivery' },
  { title: 'Account Alert',    body: 'New login detected' },
];

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const rand  = (max) => Math.floor(Math.random() * max);

async function run() {
  const nc = await connect({ servers: 'nats://localhost:4222', name: 'notification-publisher' });
  const js = nc.jetstream();

  // Create / ensure stream exists
  const jsm = await nc.jetstreamManager();
  try {
    await jsm.streams.add({
      name: 'NOTIFICATIONS',
      subjects: ['notifications.>'],
      retention: 'limits',
      max_age: 24 * 60 * 60 * 1e9, // 24h in nanoseconds
      storage: 'file',
    });
  } catch (e) {
    if (!e.message.includes('stream name already in use')) throw e;
  }

  console.log('🚀 NATS JetStream publisher → stream: NOTIFICATIONS');

  for (let i = 1; i <= 15; i++) {
    const type    = TYPES[rand(TYPES.length)];
    const tmpl    = TEMPLATES[rand(TEMPLATES.length)];
    const subject = `notifications.${type}`;

    const event = {
      event_id:  `evt-${String(i).padStart(4, '0')}`,
      type,
      channel:   subject,
      user_id:   `usr-${String(rand(100)).padStart(3, '0')}`,
      title:     tmpl.title,
      body:      tmpl.body,
      metadata:  { priority: 'normal', retries: 0 },
      timestamp: new Date().toISOString(),
    };

    const ack = await js.publish(subject, jc.encode(event));
    console.log(`✅ Published [${subject}] event_id=${event.event_id} stream=${ack.stream} seq=${ack.seq} user=${event.user_id}`);
    await sleep(400);
  }

  await nc.drain();
  console.log('Publisher done.');
}

run().catch(console.error);
