import Redis from 'ioredis';

const redis = new Redis({ host: 'localhost', port: 6379 });
const STREAM = 'metrics:stream';

const SERVICES = ['api-gateway', 'user-service', 'order-service', 'payment-service'];
const METRICS  = [
  { name: 'request_latency_ms', unit: 'ms' },
  { name: 'cpu_usage_pct',      unit: 'percent' },
  { name: 'memory_usage_mb',    unit: 'mb' },
  { name: 'error_rate',         unit: 'percent' },
  { name: 'rps',                unit: 'req/s' },
];

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const rand  = (max) => Math.floor(Math.random() * max);

async function run() {
  console.log(`🚀 Redis Streams publisher → stream: ${STREAM}`);

  for (let i = 1; i <= 20; i++) {
    const svc    = SERVICES[rand(SERVICES.length)];
    const metric = METRICS[rand(METRICS.length)];
    const value  = (rand(1000) / 10).toFixed(1);
    const eventId = `evt-${String(i).padStart(4, '0')}`;

    // XADD: append to stream
    // '*' = auto-generate ID
    // Returns generated ID like "1712345678901-0"
    const msgId = await redis.xadd(
      STREAM,
      'MAXLEN', '~', '1000',   // keep ~1000 most recent
      '*',                      // auto ID
      'event_id', eventId,
      'service',  svc,
      'metric',   metric.name,
      'value',    value,
      'unit',     metric.unit,
      'ts',       Date.now(),
    );

    console.log(`✅ Published [id=${msgId}] service=${svc.padEnd(15)} metric=${metric.name.padEnd(20)} value=${value} ${metric.unit}`);
    await sleep(400);
  }

  // Show stream length
  const len = await redis.xlen(STREAM);
  console.log(`\n📊 Stream ${STREAM} length: ${len}`);

  redis.disconnect();
}

run().catch(console.error);
