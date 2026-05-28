// CQRS — Node.js (mirrors Go implementation)
// Write side: Command → Handler → Kafka event
// Read side:  Projection (Kafka listener) → Redis read model
//             Query handler reads from Redis

import { Kafka } from 'kafkajs';
import Redis from 'ioredis';

const BROKER = 'localhost:9092';
const TOPIC  = 'product-events';
const redis  = new Redis({ host: 'localhost', port: 6379 });

// ─── Write Side: Command Handler ───────────────────────────────────────────────
class CommandHandler {
  constructor() {
    this.kafka    = new Kafka({ clientId: 'cqrs-commands', brokers: [BROKER] });
    this.producer = this.kafka.producer();
  }

  async connect() { await this.producer.connect(); }
  async disconnect() { await this.producer.disconnect(); }

  async handle(command) {
    let eventType;
    switch (command.type) {
      case 'CreateProduct':   eventType = 'product.created';        break;
      case 'UpdatePrice':     eventType = 'product.price_updated';  break;
      case 'AdjustStock':     eventType = 'product.stock_adjusted'; break;
      default: throw new Error(`Unknown command: ${command.type}`);
    }

    const event = {
      event_id:   `evt-${Date.now()}-${Math.random().toString(36).slice(2,7)}`,
      event_type: eventType,
      product_id: command.product_id,
      timestamp:  new Date().toISOString(),
      payload:    command,
    };

    await this.producer.send({
      topic: TOPIC,
      messages: [{
        key:   event.product_id,
        value: JSON.stringify(event),
        headers: { 'event-type': eventType },
      }],
    });

    console.log(`  📤 Command handled → event [${eventType}] product=${event.product_id}`);
  }
}

// ─── Read Side: Projection ─────────────────────────────────────────────────────
class Projection {
  constructor() {
    this.kafka    = new Kafka({ clientId: 'cqrs-projection', brokers: [BROKER] });
    this.consumer = this.kafka.consumer({ groupId: 'product-projection-node' });
  }

  async run() {
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: TOPIC, fromBeginning: true });
    console.log('📽️  Projection started — listening for product events...');

    await this.consumer.run({
      eachMessage: async ({ message }) => {
        const event = JSON.parse(message.value.toString());
        await this.project(event);
      },
    });
  }

  async project(event) {
    const key = `product:${event.product_id}`;
    const p   = event.payload;

    switch (event.event_type) {
      case 'product.created': {
        const view = {
          product_id:  p.product_id,
          name:        p.name,
          description: p.description,
          price:       p.price,
          stock:       p.stock,
          category:    p.category,
          in_stock:    p.stock > 0,
          last_updated: new Date().toISOString(),
        };
        await redis.set(key, JSON.stringify(view));
        await redis.sadd(`category:${p.category}`, p.product_id);
        console.log(`  🗂️  Projected [product.created] ${p.product_id} → Redis`);
        break;
      }
      case 'product.price_updated': {
        const raw = await redis.get(key);
        if (!raw) return;
        const view = JSON.parse(raw);
        view.price = p.new_price;
        view.last_updated = new Date().toISOString();
        await redis.set(key, JSON.stringify(view));
        console.log(`  🗂️  Projected [price_updated] ${p.product_id} → $${p.new_price}`);
        break;
      }
      case 'product.stock_adjusted': {
        const raw = await redis.get(key);
        if (!raw) return;
        const view = JSON.parse(raw);
        view.stock = Math.max(0, (view.stock || 0) + p.delta);
        view.in_stock = view.stock > 0;
        view.last_updated = new Date().toISOString();
        await redis.set(key, JSON.stringify(view));
        console.log(`  🗂️  Projected [stock_adjusted] ${p.product_id} stock=${view.stock}`);
        break;
      }
    }
  }
}

// ─── Read Side: Query Handler ──────────────────────────────────────────────────
class QueryHandler {
  async getProduct(productId) {
    const data = await redis.get(`product:${productId}`);
    if (!data) throw new Error(`Product ${productId} not found`);
    return JSON.parse(data);
  }

  async getByCategory(category) {
    const ids = await redis.smembers(`category:${category}`);
    const products = await Promise.all(
      ids.map(id => this.getProduct(id).catch(() => null))
    );
    return products.filter(Boolean);
  }
}

// ─── Main ─────────────────────────────────────────────────────────────────────
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function runCommands() {
  const h = new CommandHandler();
  await h.connect();
  console.log('📤 Sending commands (write side)...');

  await h.handle({ type: 'CreateProduct', product_id: 'prod-201', name: 'iPhone 15 Pro', description: 'Apple flagship', price: 999.99, stock: 300, category: 'electronics' });
  await h.handle({ type: 'CreateProduct', product_id: 'prod-202', name: 'Logitech MX Keys', description: 'Wireless keyboard', price: 109.99, stock: 1000, category: 'electronics' });
  await h.handle({ type: 'CreateProduct', product_id: 'prod-203', name: 'Office Chair', description: 'Ergonomic chair', price: 449.00, stock: 80, category: 'furniture' });
  await sleep(300);
  await h.handle({ type: 'UpdatePrice', product_id: 'prod-201', new_price: 899.99, reason: 'Promo' });
  await h.handle({ type: 'AdjustStock', product_id: 'prod-202', delta: -150 });
  await h.handle({ type: 'AdjustStock', product_id: 'prod-203', delta: 40 });

  await h.disconnect();
  console.log('✅ All commands sent.');
}

async function runProjection() {
  const p = new Projection();
  await p.run();
}

async function runQuery() {
  const q = new QueryHandler();
  console.log('🔍 Querying read model (Redis)...');

  try {
    const product = await q.getProduct('prod-201');
    console.log('Product:', JSON.stringify(product, null, 2));
  } catch (e) { console.log(e.message); }

  const electronics = await q.getByCategory('electronics');
  console.log(`\nElectronics category (${electronics.length} products):`);
  electronics.forEach(p => console.log(`  - ${p.name}: $${p.price} (stock=${p.stock} inStock=${p.in_stock})`));

  redis.disconnect();
}

async function demo() {
  console.log('Starting full CQRS demo...\n');
  // Start projection in background
  const proj = new Projection();
  proj.run().catch(console.error);
  await sleep(1000);

  // Send commands
  await runCommands();
  await sleep(2000);

  // Query results
  await runQuery();
  process.exit(0);
}

// Dispatch by mode
const mode = process.argv[2] || 'demo';
switch (mode) {
  case 'projection': runProjection().catch(console.error); break;
  case 'commands':   runCommands().then(() => redis.disconnect()).catch(console.error); break;
  case 'query':      setTimeout(() => runQuery().catch(console.error), 2000); break;
  default:           demo().catch(console.error);
}
