import Redis from 'ioredis';

const redis  = new Redis({ host: 'localhost', port: 6379 });
const STREAM = 'metrics:stream';
const GROUP  = 'metrics-processors';
const CONSUMER = 'consumer-node-1';

async function createGroup() {
  try {
    // '$' = only new messages from now; '0' = all existing messages
    await redis.xgroup('CREATE', STREAM, GROUP, '$', 'MKSTREAM');
    console.log(`✅ Consumer group '${GROUP}' created`);
  } catch (err) {
    if (!err.message.includes('BUSYGROUP')) throw err;
    // Group already exists — fine
  }
}

async function reclaimPending() {
  // Reclaim messages pending > 30s (e.g. from a crashed consumer)
  const [msgs] = await redis.xautoclaim(STREAM, GROUP, CONSUMER, 30000, '0-0', 'COUNT', 10);
  if (msgs?.length) {
    console.log(`♻️  Reclaiming ${msgs.length} pending messages...`);
    for (const [id, fields] of msgs) {
      await processMessage(id, parseFields(fields));
    }
  }
}

function parseFields(fields) {
  // ioredis returns flat array: [key, val, key, val, ...]
  const obj = {};
  for (let i = 0; i < fields.length; i += 2) obj[fields[i]] = fields[i + 1];
  return obj;
}

async function processMessage(id, data) {
  console.log(
    `📨 [id=${id}] service=${data.service?.padEnd(15)} ` +
    `metric=${data.metric?.padEnd(20)} value=${data.value} ${data.unit}`
  );
  // Simulate processing
  await new Promise(r => setTimeout(r, 50));
  // XACK: remove from Pending Entry List
  await redis.xack(STREAM, GROUP, id);
}

async function run() {
  await createGroup();
  await reclaimPending();

  console.log(`📥 Redis Streams consumer | stream=${STREAM} group=${GROUP} consumer=${CONSUMER}`);
  console.log('Waiting for messages. Ctrl+C to exit.\n');

  let running = true;
  process.on('SIGINT', () => { running = false; });

  while (running) {
    // XREADGROUP: read new messages (not yet delivered to any consumer in group)
    // '>' = only undelivered messages
    const results = await redis.xreadgroup(
      'GROUP', GROUP, CONSUMER,
      'COUNT', '10',
      'BLOCK', '2000',      // block 2s if no messages
      'STREAMS', STREAM, '>'
    );

    if (!results) continue; // timeout — no new messages

    for (const [, messages] of results) {
      for (const [id, fields] of messages) {
        await processMessage(id, parseFields(fields));
      }
    }
  }

  redis.disconnect();
  console.log('Consumer exited.');
}

run().catch(console.error);
