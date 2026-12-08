// OUTPUT CONNECTOR — enriched risk records -> dashboard.
// Serve mode (default on Condense): keeps the latest state in memory and serves it at GET /api/state on the connector's
//   HTTP port (via the Condense ingress); the dashboard on Vercel is a static page that reads it. No database needed.
// Push mode (optional): set DASHBOARD_INGEST_URL to also POST every batch to a dashboard API (local docker compose does this).
// Offsets are committed only after the batch is applied (and pushed, if push mode is on): at-least-once delivery.
import { env, envNum, log, enforceRetention, logProduced, LOG_EVENTS, kafka, ensureTopics, waitForTopics, startHealth, onShutdown, sleep } from './common.js';
import { reduce, emptyState } from './reduce.js';
import pkg from '../package.json' with { type: 'json' };

const TOPIC = env('TOPIC_ENRICHED', 'cw.risk.enriched');
const INGEST_URL = env('DASHBOARD_INGEST_URL', ''); // optional push target
const CORS_ORIGIN = env('CORS_ORIGIN', '*'); // origin allowed to read /api/state, e.g. https://<your-dashboard>.vercel.app
const TOKEN = env('INGEST_TOKEN', 'dev-token');
const DRIVER_WEBHOOK_URL = env('DRIVER_WEBHOOK_URL', ''); // e.g. SMS / push gateway; optional
const MAX_RETRIES = envNum('MAX_RETRIES', 8);

const k = kafka('cw-dashboard-output');
const consumer = k.consumer({ groupId: env('GROUP_ID', 'cw-dashboard-output'), sessionTimeout: 30000 });
let state = emptyState();
let delivered = 0, failedBatches = 0, webhookSent = 0, lastError = null, lastDeliveryAt = null;

async function post(url, body, headers = {}) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${new URL(url).host}`);
}

async function withRetry(fn, heartbeat) {
  for (let attempt = 0; ; attempt++) {
    try { return await fn(); }
    catch (e) {
      lastError = String(e);
      if (attempt >= MAX_RETRIES) throw e;
      const wait = Math.min(15000, 500 * 2 ** attempt);
      log('warn', 'delivery failed, retrying', { attempt: attempt + 1, waitMs: wait, err: lastError });
      await sleep(wait);
      await heartbeat(); // keep the consumer-group session alive while the dashboard is down
    }
  }
}

await ensureTopics(k, [TOPIC]);
enforceRetention(k, [TOPIC]);
await waitForTopics(k, [TOPIC]);
await consumer.connect();
await consumer.subscribe({ topic: TOPIC, fromBeginning: false });
await consumer.run({
  eachBatchAutoResolve: false,
  eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary }) => {
    const records = [];
    for (const m of batch.messages) {
      try { records.push(JSON.parse(m.value.toString())); } catch { /* skip poison message */ }
    }
    if (records.length) {
      if (LOG_EVENTS) log('info', 'CONSUMED batch from kafka', { topic: TOPIC, partition: batch.partition, offsets: `${batch.firstOffset()}..${batch.lastOffset()}`, records: records.length, types: records.reduce((o, r) => ((o[r.recordType] = (o[r.recordType] || 0) + 1), o), {}) });
      state = reduce(state, records);
      try {
        if (INGEST_URL) await withRetry(() => post(INGEST_URL, { records }, { authorization: `Bearer ${TOKEN}` }), heartbeat);
        delivered += records.length;
        if (LOG_EVENTS) log('info', INGEST_URL ? 'DELIVERED to dashboard' : 'STATE UPDATED (served at /api/state)', { records: records.length, target: INGEST_URL ? new URL(INGEST_URL).origin : undefined, vehicles: records.filter((r) => r.recordType === 'vehicle').map((r) => `${r.vehicleId}:${r.risk.level}`).join(',') });
        for (const r of records.filter((x) => x.recordType === 'driver-alert')) log('info', 'DRIVER ALERT in stream', { vehicleId: r.vehicleId, alertLevel: r.level, title: r.title, channel: r.channel });
        lastDeliveryAt = new Date().toISOString();
        lastError = null;
      } catch (e) {
        failedBatches++;
        log('error', 'giving up on batch, will be redelivered', { err: String(e) });
        throw e; // consumer rebalances and re-reads from the last committed offset
      }
      if (DRIVER_WEBHOOK_URL) {
        for (const r of records.filter((x) => x.recordType === 'driver-alert')) {
          try { await post(DRIVER_WEBHOOK_URL, r); webhookSent++; } catch (e) { log('warn', 'driver webhook failed', { err: String(e) }); }
        }
      }
    }
    for (const m of batch.messages) resolveOffset(m.offset);
    await commitOffsetsIfNecessary();
    await heartbeat();
  },
});

startHealth(() => ({ version: pkg.version, delivered, failedBatches, webhookSent, lastDeliveryAt, lastError, vehicles: Object.keys(state.vehicles).length }), (req, res) => {
  const path = (req.url || '').split('?')[0];
  if (!path.endsWith('/api/state')) return false;
  const cors = { 'access-control-allow-origin': CORS_ORIGIN, 'access-control-allow-methods': 'GET, OPTIONS', 'access-control-allow-headers': 'content-type' };
  if (req.method === 'OPTIONS') { res.writeHead(204, cors); res.end(); return true; }
  res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store', ...cors });
  res.end(JSON.stringify(state));
  return true;
});
setInterval(() => log('info', 'stats', { delivered, failedBatches, webhookSent }), 30000);
log('info', 'dashboard output started', { version: pkg.version, topic: TOPIC, target: INGEST_URL ? new URL(INGEST_URL).origin : 'serve-only (GET /api/state)', driverWebhook: !!DRIVER_WEBHOOK_URL });
onShutdown(async () => { await consumer.disconnect(); });
