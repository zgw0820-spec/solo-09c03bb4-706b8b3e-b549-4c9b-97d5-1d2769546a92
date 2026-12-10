'use strict';

/*
 * new-db: 新分片库 (new sharded database).
 *
 * The container exposes N=4 internal shards; each bucket is pinned to one
 * shard by a stable hash (same bucket always lands on the same shard, so a
 * bucket's event order and block refs stay local and serializable).
 *
 * Migrated buckets receive their full version-ordered history through the
 * idempotent ingest endpoint (event replay — never a blind snapshot merge,
 * which is what prevents backfill from resurrecting deleted objects).
 *
 * Live writes allocate their globally-unique monotonic version from the old-DB
 * sequence authority, keyed by request id.
 */

const http = require('http');
const { URL } = require('url');
const path = require('path');
const fs = require('fs');
const core = require('../lib/core');

const {
  DurableLog, createBucketState, applyEvent, bucketStats, shardForBucket,
  normalizeWrite, httpError, sendJson, readJson, httpJson, makeLogger, sleep,
  nowIso, stateFingerprint,
} = core;

const log = makeLogger('new-db');
const PORT = Number(process.env.PORT || 9102);
const HOST = process.env.HOST || '0.0.0.0';
const DATA_DIR = process.env.DATA_DIR || '/data';
const SHARD_COUNT = Number(process.env.SHARD_COUNT || 4);
const MQ_URL = (process.env.MQ_URL || 'http://mq:9200').replace(/\/$/, '');
const OLDDB_URL = (process.env.OLDDB_URL || 'http://old-db:9101').replace(/\/$/, '');

const pendingMq = [];

class BucketStore {
  constructor(dataDir, bucket) {
    this.bucket = bucket;
    this.shard = shardForBucket(bucket, SHARD_COUNT);
    this.dir = path.join(dataDir, 'shards', `shard-${this.shard}`);
    fs.mkdirSync(this.dir, { recursive: true });
    this.file = path.join(this.dir, `${bucket}.jsonl`);
    this.state = createBucketState();
    this.journal = new DurableLog(this.file);
    this.chain = Promise.resolve();
    this.replay();
  }

  replay() {
    for (const rec of this.journal.records()) {
      if (rec.t === 'migrate-event' && rec.ev) {
        if (!this.state.events.some((e) => e.version === rec.ev.version)) applyEvent(this.state, rec.ev);
        if (rec.request_id && rec.outcome) this.state.idem[rec.request_id] = rec.outcome;
      } else if (rec.t === 'write') {
        const out = rec.outcome;
        if (out.status === 'applied' && out.ev && !this.state.events.some((e) => e.version === out.ev.version)) {
          applyEvent(this.state, out.ev);
        }
        this.state.idem[rec.request_id] = out;
      } else if (rec.t === 'idem') {
        this.state.idem[rec.request_id] = rec.outcome;
      }
    }
    log.info('bucket store replayed', {
      bucket: this.bucket, shard: this.shard,
      events: this.state.events.length, objects: Object.keys(this.state.objects).length,
    });
  }

  /** Serialize all mutating operations for this bucket. */
  lock(fn) {
    const run = this.chain.then(() => fn());
    this.chain = run.catch(() => {});
    return run;
  }

  async append(rec) {
    await this.journal.append(rec);
  }

  async reset() {
    this.journal.close();
    try { fs.unlinkSync(this.file); } catch { /* already gone */ }
    this.state = createBucketState();
    this.journal = new DurableLog(this.file);
  }

  fingerprint() {
    return stateFingerprint({ objects: this.state.objects, refs: this.state.refs, sizes: this.state.sizes });
  }
}

class NewShardDb {
  constructor(dataDir) {
    this.dataDir = dataDir;
    this.stores = new Map(); // bucket -> BucketStore
  }

  shardOf(bucket) {
    return shardForBucket(bucket, SHARD_COUNT);
  }

  store(bucket, create = true) {
    let s = this.stores.get(bucket);
    if (!s && create) {
      s = new BucketStore(this.dataDir, bucket);
      this.stores.set(bucket, s);
    }
    return s;
  }

  listShards() {
    const shards = Array.from({ length: SHARD_COUNT }, (_, i) => ({ shard: i, buckets: [] }));
    for (const [bucket, s] of this.stores) {
      const stats = bucketStats(s.state);
      shards[s.shard].buckets.push({
        bucket,
        events: s.state.events.length,
        object_count: stats.objectCount,
        dedup_bytes: stats.dedupBytes,
        fingerprint: s.fingerprint(),
      });
    }
    return shards;
  }

  async ingest(bucket, events, idemRecords) {
    const store = this.store(bucket);
    return store.lock(async () => {
      let ingested = 0;
      let skipped = 0;
      const sorted = [...(events || [])].sort((a, b) => a.version - b.version);
      for (const ev of sorted) {
        if (!Number.isInteger(ev.version) || ev.bucket !== bucket) {
          throw httpError(400, 'BAD_EVENT', `invalid event for ${bucket}`);
        }
        if (store.state.events.some((e) => e.version === ev.version)) {
          skipped += 1;
          continue;
        }
        applyEvent(store.state, ev);
        await store.append({ t: 'migrate-event', ev, request_id: ev.request_id,
          outcome: { status: 'applied', version: ev.version, ev, migrated: true, at: nowIso() } });
        ingested += 1;
      }
      let idemCopied = 0;
      for (const rec of idemRecords || []) {
        if (!rec || !rec.request_id || !rec.outcome) continue;
        if (store.state.idem[rec.request_id]) continue;
        store.state.idem[rec.request_id] = rec.outcome;
        await store.append({ t: 'idem', request_id: rec.request_id, outcome: rec.outcome });
        idemCopied += 1;
      }
      const stats = bucketStats(store.state);
      return {
        ok: true, bucket, shard: store.shard, ingested, skipped, idemCopied,
        eventCount: store.state.events.length,
        object_count: stats.objectCount, dedup_bytes: stats.dedupBytes,
        fingerprint: store.fingerprint(),
      };
    });
  }

  async applyWrite(bucket, norm) {
    const store = this.store(bucket);
    return store.lock(async () => {
      const state = store.state;
      const prior = state.idem[norm.requestId];
      if (prior) {
        return { httpStatus: prior.status === 'applied' ? 200 : 409,
          body: { ok: prior.status === 'applied', replayed: true, ...prior } };
      }

      if (norm.op === 'delete' && !state.objects[norm.path]) {
        const outcome = { status: 'rejected', code: 'OBJECT_NOT_FOUND',
          message: `object not found: ${norm.path}`, at: nowIso() };
        state.idem[norm.requestId] = outcome;
        await store.append({ t: 'write', request_id: norm.requestId, outcome });
        return { httpStatus: 409, body: { ok: false, ...outcome, request_id: norm.requestId } };
      }

      // Allocate the globally unique version from the old-DB authority.
      const allocKey = `newdb:${norm.requestId}`;
      const allocRes = await httpJson(`${OLDDB_URL}/internal/seq/alloc`, {
        method: 'POST', body: { key: allocKey }, timeoutMs: 10000,
      });
      if (!allocRes.ok || !allocRes.json || !Number.isInteger(allocRes.json.version)) {
        throw httpError(502, 'VERSION_ALLOC_FAILED',
          `old-db sequence alloc failed: ${allocRes.status}`);
      }
      const version = allocRes.json.version;

      const ev = {
        version, bucket, request_id: norm.requestId, op: norm.op, path: norm.path,
        ...(norm.op === 'put' ? { digest: norm.digest, bytes: norm.bytes } : {}),
        at: nowIso(), served_by: 'new-db', shard: store.shard,
      };
      applyEvent(state, ev);
      const outcome = { status: 'applied', version, ev, at: nowIso() };
      state.idem[norm.requestId] = outcome;
      await store.append({ t: 'write', request_id: norm.requestId, outcome });

      const delivered = await publishEventToMq(ev);
      return { httpStatus: 200,
        body: { ok: true, status: 'applied', version, request_id: norm.requestId, event: ev, mq_published: delivered, shard: store.shard } };
    });
  }

  async resetBucket(bucket) {
    const store = this.store(bucket, false);
    if (!store) return { ok: true, bucket, reset: false };
    return store.lock(async () => {
      await store.reset();
      this.stores.delete(bucket);
      log.info('bucket shard store reset', { bucket, shard: this.shardOf(bucket) });
      return { ok: true, bucket, reset: true, shard: this.shardOf(bucket) };
    });
  }
}

// ---------------------------------------------------------------------------
// MQ delivery
// ---------------------------------------------------------------------------

async function publishEventToMq(ev, tries = 5) {
  for (let i = 0; i < tries; i += 1) {
    try {
      const r = await httpJson(`${MQ_URL}/publish`, { method: 'POST', body: ev, timeoutMs: 5000 });
      if (r.ok) return true;
    } catch { /* retry */ }
    await sleep(120 * (i + 1));
  }
  pendingMq.push(ev);
  return false;
}

async function mqFlusher() {
  while (true) {
    if (pendingMq.length) {
      const ev = pendingMq.shift();
      const ok = await publishEventToMq(ev, 2);
      if (!ok) pendingMq.unshift(ev);
    }
    await sleep(1500);
  }
}

async function bootMqSync(db) {
  for (let attempt = 0; attempt < 30; attempt += 1) {
    try {
      const h = await httpJson(`${MQ_URL}/health`, { timeoutMs: 2000 });
      if (h.ok) break;
    } catch { /* wait */ }
    await sleep(1000);
  }
  const all = [];
  for (const store of db.stores.values()) all.push(...store.state.events);
  all.sort((a, b) => a.version - b.version);
  for (const ev of all) {
    try { await httpJson(`${MQ_URL}/publish`, { method: 'POST', body: ev, timeoutMs: 5000 }); } catch { /* flusher */ }
  }
  log.info('boot MQ sync complete', { events: all.length });
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

const db = new NewShardDb(DATA_DIR);

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  if (req.method === 'OPTIONS') return sendJson(res, 204, {});

  try {
    if (p === '/health' && req.method === 'GET') {
      return sendJson(res, 200, { ok: true, service: 'new-db', shardCount: SHARD_COUNT, ts: nowIso() });
    }

    if (p === '/internal/shards' && req.method === 'GET') {
      return sendJson(res, 200, { shardCount: SHARD_COUNT, shards: db.listShards(), ts: nowIso() });
    }

    let m = p.match(/^\/internal\/shards\/([^/]+)\/ingest$/);
    if (m && req.method === 'POST') {
      const bucket = decodeURIComponent(m[1]);
      const body = await readJson(req);
      const r = await db.ingest(bucket, body.events || [], body.idem || []);
      return sendJson(res, 200, r);
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/apply$/);
    if (m && req.method === 'POST') {
      const bucket = decodeURIComponent(m[1]);
      const body = await readJson(req);
      const norm = normalizeWrite({ ...body, bucket });
      const result = await db.applyWrite(bucket, norm);
      return sendJson(res, result.httpStatus, result.body);
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/state$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const store = db.store(bucket, false);
      if (!store) return sendJson(res, 404, { ok: false, code: 'BUCKET_ABSENT', bucket });
      const stats = bucketStats(store.state);
      return sendJson(res, 200, {
        bucket, present: true, shard: store.shard,
        objects: Object.values(store.state.objects),
        refs: stats.blocks,
        dedup_bytes: stats.dedupBytes,
        object_count: stats.objectCount,
        event_count: store.state.events.length,
        events: store.state.events,
        max_version: store.state.events.length ? store.state.events[store.state.events.length - 1].version : 0,
        fingerprint: store.fingerprint(),
      });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/events$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const store = db.store(bucket, false);
      const after = Number(url.searchParams.get('after') || 0);
      const limit = Math.min(Number(url.searchParams.get('limit') || 5000), 20000);
      if (!store) return sendJson(res, 200, { bucket, events: [], next_version: after, total: 0 });
      const events = store.state.events.filter((e) => e.version > after).slice(0, limit);
      const nextVersion = events.length ? events[events.length - 1].version : after;
      return sendJson(res, 200, { bucket, events, next_version: nextVersion, total: store.state.events.length });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/idem$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const store = db.store(bucket, false);
      if (!store) return sendJson(res, 200, { bucket, idem: {} });
      return sendJson(res, 200, { bucket, idem: store.state.idem });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/reset$/);
    if (m && req.method === 'POST') {
      const r = await db.resetBucket(decodeURIComponent(m[1]));
      return sendJson(res, 200, r);
    }

    if (p === '/internal/all-events' && req.method === 'GET') {
      const out = {};
      for (const [bucket, store] of db.stores) out[bucket] = store.state.events;
      return sendJson(res, 200, { shardCount: SHARD_COUNT, buckets: out });
    }

    return sendJson(res, 404, { ok: false, code: 'NOT_FOUND', path: p });
  } catch (err) {
    const status = err.status || 500;
    if (status >= 500) log.error('handler error', { path: p, err: err.stack || err.message });
    return sendJson(res, status, { ok: false, code: err.code || 'INTERNAL', message: err.message });
  }
});

server.listen(PORT, HOST, () => {
  log.info('new-db listening', { host: HOST, port: PORT, dataDir: DATA_DIR, shards: SHARD_COUNT, olddb: OLDDB_URL, mq: MQ_URL });
  bootMqSync(db).catch((e) => log.error('boot mq sync failed', { err: e.message }));
  mqFlusher();
});

function shutdown() {
  log.info('shutting down');
  for (const s of db.stores.values()) s.journal.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
