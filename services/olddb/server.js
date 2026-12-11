'use strict';

/*
 * old-db: 原库 (original database).
 *
 * Responsibilities:
 *  - Pre-seeded buckets whose objects share block digests, with integer
 *    version numbers 1..12 (history high-water mark).
 *  - Global monotonic version sequence authority for BOTH databases:
 *    every effective change (including writes served by the new shard DB)
 *    allocates its version here, keyed by request id for idempotent retries.
 *  - Per-bucket materialized state (objects / same-bucket block refs).
 *  - The shared bucket routing registry (old / migrating / cutting / new).
 *  - Durable append-only commit log; state is rebuilt by replay on boot.
 */

const http = require('http');
const { URL } = require('url');
const path = require('path');
const core = require('../lib/core');
const { runtime, instrumentRequest, handleInternalControl, timeStage } = require('../lib/runtime');

const {
  DurableLog, createBucketState, applyEvent, applyEventOrdered, replayEventsFast,
  bucketStats, bucketObjects, buildBenchSeedEvents, normalizeWrite,
  httpError, sendJson, readJson, httpJson, makeLogger, sleep, nowIso,
  stateFingerprint,
} = core;

runtime.role = 'old-db';
runtime.serviceName = process.env.SERVICE_NAME || 'gsb-old-db';

const log = makeLogger('old-db');
const PORT = Number(process.env.PORT || 9101);
const HOST = process.env.HOST || '0.0.0.0';
const DATA_DIR = process.env.DATA_DIR || '/data';
const MQ_URL = (process.env.MQ_URL || 'http://mq:9200').replace(/\/$/, '');

const SEED_BUCKETS = ['imgs', 'docs', 'video', 'archive'];

// Deterministic seed history. Digests are shared ACROSS buckets deliberately
// (e.g. blk-alpha is live in both imgs and archive) while ref counts stay
// per bucket. Versions are strictly increasing 1..12.
function seedEvents() {
  const E = (version, bucket, op, p, digest, bytes, request_id) => ({
    version, bucket, request_id: request_id || `seed-${version}`,
    op, path: p, digest, bytes, seeded: true,
  });
  return [
    E(1, 'imgs', 'put', '/a/photo1.jpg', 'blk-alpha', 1024),
    E(2, 'imgs', 'put', '/a/photo2.jpg', 'blk-alpha', 1024),
    E(3, 'imgs', 'put', '/a/pic.png', 'blk-beta', 2048),
    E(4, 'docs', 'put', '/r/report.pdf', 'blk-beta', 2048),
    E(5, 'docs', 'put', '/r/note.txt', 'blk-delta', 512),
    E(6, 'docs', 'put', '/r/report-v2.pdf', 'blk-beta', 2048),
    E(7, 'video', 'put', '/v/clip.mp4', 'blk-gamma', 4096),
    E(8, 'video', 'put', '/v/clip-copy.mp4', 'blk-gamma', 4096),
    E(9, 'archive', 'put', '/z/old1.bin', 'blk-alpha', 1024),
    E(10, 'archive', 'put', '/z/old2.bin', 'blk-delta', 512),
    E(11, 'imgs', 'delete', '/a/pic.png'),
    E(12, 'imgs', 'put', '/a/pic2.png', 'blk-beta', 2048),
  ];
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

class OldDb {
  constructor(dataDir) {
    this.file = path.join(dataDir, 'olddb.jsonl');
    this.journal = new DurableLog(this.file, { groupCommit: runtime.optMode === 'optimized' });
    this.buckets = new Map(); // bucket -> BucketState
    this.routing = new Map(); // bucket -> routing record
    this.allocKeys = new Map(); // alloc key -> version
    this.allocBulk = new Map(); // bulk alloc key -> {from,to}
    this.inflight = new Map(); // bucket -> count
    this.seq = 0;
    this.seeded = false;
    this._locks = new Map();
    this._routingFlush = new Map(); // bucket -> timer
    this.replay();
    if (!this.seeded) this.seed();
    // Online optimization switch: group commit for the write log. The process
    // (and its PID) is never restarted; only the commit pipeline changes.
    runtime.onModeChange((mode) => {
      this.journal.setGroupCommit(mode === 'optimized');
      log.info('optimization mode applied', { mode, pid: process.pid });
    });
  }

  lockFor(bucket) {
    if (!this._locks.has(bucket)) {
      this._locks.set(bucket, Promise.resolve());
    }
    return this._locks.get(bucket);
  }

  withLock(bucket, fn) {
    const run = this.lockFor(bucket).then(() => fn());
    // Keep the chain alive regardless of outcome.
    this._locks.set(bucket, run.catch(() => {}));
    return run;
  }

  bucket(bucket, create = false) {
    let s = this.buckets.get(bucket);
    if (!s && create) {
      s = createBucketState();
      this.buckets.set(bucket, s);
    }
    return s;
  }

  defaultRouting(bucket) {
    return {
      bucket,
      location: 'old',
      state: 'serving-old',
      migration: null,
      updated_at: nowIso(),
    };
  }

  getRouting(bucket) {
    return this.routing.get(bucket) || this.defaultRouting(bucket);
  }

  replay() {
    for (const rec of this.journal.records()) {
      switch (rec.t) {
        case 'seeded':
          this.seeded = true;
          break;
        case 'write': {
          const s = this.bucket(rec.bucket, true);
          const out = rec.outcome;
          if (out.status === 'applied' && out.ev) applyEvent(s, out.ev);
          s.idem[rec.request_id] = out;
          this.seq = Math.max(this.seq, out.ev ? out.ev.version : out.version || 0);
          break;
        }
        case 'alloc':
          this.allocKeys.set(rec.key, rec.version);
          this.seq = Math.max(this.seq, rec.version);
          break;
        case 'alloc-bulk':
          this.allocBulk.set(rec.key, { from: rec.from, to: rec.to });
          this.seq = Math.max(this.seq, rec.to || 0);
          break;
        case 'bench-bulk': {
          const s = this.bucket(rec.bucket, true);
          for (const ev of rec.events || []) {
            if (!s.events.some((e) => e.version === ev.version)) applyEventOrdered(s, ev);
          }
          this.seq = Math.max(this.seq, rec.to || 0);
          break;
        }
        case 'opt-mode-audit':
          // Runtime mode is never restored from disk (boot always defaults
          // to baseline); audit records are acknowledged and ignored.
          break;
        case 'routing':
          this.routing.set(rec.bucket, rec.routing);
          break;
        case 'purge':
          this.buckets.delete(rec.bucket);
          break;
        default:
          log.warn('unknown record type', { t: rec.t });
      }
    }
    // Ensure routing defaults for known seed buckets even on fresh replay.
    for (const b of SEED_BUCKETS) {
      if (!this.routing.has(b)) this.routing.set(b, this.defaultRouting(b));
    }
    log.info('replay complete', {
      records: this.journal.records().length,
      seq: this.seq,
      buckets: [...this.buckets.keys()],
      routing: [...this.routing.keys()],
    });
  }

  async seed() {
    const evs = seedEvents();
    await this.journal.append({ t: 'seeded', at: nowIso() });
    this.seeded = true;
    for (const ev of evs) {
      const s = this.bucket(ev.bucket, true);
      applyEvent(s, ev);
      const outcome = { status: 'applied', version: ev.version, ev, at: nowIso(), seeded: true };
      s.idem[ev.request_id] = outcome;
      await this.journal.append({ t: 'write', bucket: ev.bucket, request_id: ev.request_id, outcome });
      this.seq = Math.max(this.seq, ev.version);
    }
    for (const b of SEED_BUCKETS) {
      const r = this.defaultRouting(b);
      this.routing.set(b, r);
      await this.journal.append({ t: 'routing', bucket: b, routing: r });
    }
    log.info('seed data installed', { events: evs.length, seq: this.seq });
    // The listen-time boot sync may have raced seeding; push the complete
    // history now. MQ dedups by version, so this is always safe.
    await bootMqSync(this).catch((e) => log.error('seed MQ sync failed', { err: e.message }));
  }

  // -- version authority ----------------------------------------------------

  async allocVersion(key) {
    const existing = this.allocKeys.get(key);
    if (existing !== undefined) return { version: existing, dedup: true };
    const version = this.seq + 1;
    this.seq = version;
    this.allocKeys.set(key, version);
    await this.journal.append({ t: 'alloc', key, version, at: nowIso() });
    return { version, dedup: false };
  }

  /**
   * Reserve a contiguous global version range for bulk benchmark seeding.
   * Keyed (idempotent) so a retried setup never reserves a second range and
   * therefore never leaves a hole in the cross-DB version sequence.
   */
  async allocVersionBulk(key, count) {
    const n = Math.max(1, Number(count) || 1);
    const existing = this.allocBulk.get(key);
    if (existing) return { ...existing, count: existing.to - existing.from + 1, dedup: true };
    const from = this.seq + 1;
    const to = this.seq + n;
    this.seq = to;
    const range = { key, from, to };
    this.allocBulk.set(key, range);
    await this.journal.append({ t: 'alloc-bulk', key, from, to, count: n, at: nowIso() });
    return { ...range, count: n, dedup: false };
  }

  /**
   * Construct the same-scale 4000-change starting bucket in ONE durable bulk
   * commit (test scaffolding for the in-page benchmark). The per-event live
   * write path is what the benchmark measures; this only builds the history.
   */
  async seedBench(bucket, count) {
    const state = this.bucket(bucket, true);
    if (state.events.length >= count) {
      const stats = bucketStats(state);
      return {
        ok: true, reused: true, bucket, count: state.events.length,
        from: state.events[0]?.version || 0, to: state.events[state.events.length - 1]?.version || 0,
        object_count: stats.objectCount, dedup_bytes: stats.dedupBytes,
        fingerprint: stateFingerprint({ objects: state.objects, refs: state.refs, sizes: state.sizes }),
      };
    }
    const key = `bench-seed:${bucket}:${count}`;
    const range = await this.allocVersionBulk(key, count);
    const events = buildBenchSeedEvents(bucket, range.from, count);
    for (const ev of events) applyEventOrdered(state, ev);
    await this.journal.append({
      t: 'bench-bulk', bucket, count, from: range.from, to: range.to, events, at: nowIso(),
    });
    const mq = await bulkPublishToMq(events);
    const stats = bucketStats(state);
    return {
      ok: true, reused: false, bucket, count: events.length,
      from: range.from, to: range.to,
      object_count: stats.objectCount, dedup_bytes: stats.dedupBytes, blocks: stats.blocks.length,
      fingerprint: stateFingerprint({ objects: state.objects, refs: state.refs, sizes: state.sizes }),
      mq: mq && mq.json ? { accepted: mq.json.accepted, duplicate: mq.json.duplicate, stored: mq.json.stored } : { ok: false },
    };
  }

  /** Reconcile bundle: every bucket's materialized state + full event log. */
  reconcileBundle() {
    const buckets = {};
    for (const [b, state] of this.buckets) {
      const stats = bucketStats(state);
      buckets[b] = {
        bucket: b, present: true,
        objects: Object.values(state.objects),
        refs: stats.blocks, dedup_bytes: stats.dedupBytes, object_count: stats.objectCount,
        event_count: state.events.length, events: state.events,
        max_version: state.events.length ? state.events[state.events.length - 1].version : 0,
        fingerprint: stateFingerprint({ objects: state.objects, refs: state.refs, sizes: state.sizes }),
      };
    }
    return { service: 'old-db', seq: this.seq, buckets, ts: nowIso() };
  }

  // -- routing CAS ----------------------------------------------------------

  async casRouting(bucket, expectStates, patch) {
    const current = this.getRouting(bucket);
    if (expectStates && expectStates.length && !expectStates.includes(current.state)) {
      const err = httpError(409, 'ROUTING_CONFLICT',
        `routing state ${current.state} not in ${expectStates.join(',')}`);
      err.current = current;
      throw err;
    }
    const next = {
      ...current,
      ...patch,
      bucket,
      updated_at: nowIso(),
      migration: patch.migration !== undefined ? patch.migration : current.migration,
    };
    this.routing.set(bucket, next);
    await this.journal.append({ t: 'routing', bucket, routing: next });
    return next;
  }

  /** High-frequency progress updates: update memory now, coalesce disk fsync. */
  updateRoutingProgress(bucket, migrationPatch) {
    const current = this.getRouting(bucket);
    const migration = { ...(current.migration || {}), ...migrationPatch, updated_at: nowIso() };
    const next = { ...current, migration, updated_at: nowIso() };
    this.routing.set(bucket, next);
    if (this._routingFlush.has(bucket)) return;
    const timer = setTimeout(async () => {
      this._routingFlush.delete(bucket);
      try {
        await this.journal.append({ t: 'routing', bucket, routing: this.routing.get(bucket) });
      } catch (err) {
        log.error('routing progress persist failed', { bucket, err: err.message });
      }
    }, 400);
    if (typeof timer.unref === 'function') timer.unref();
    this._routingFlush.set(bucket, timer);
  }

  async flushRouting(bucket) {
    const timer = this._routingFlush.get(bucket);
    if (timer) {
      clearTimeout(timer);
      this._routingFlush.delete(bucket);
    }
    await this.journal.append({ t: 'routing', bucket, routing: this.getRouting(bucket) });
  }

  // -- writes ---------------------------------------------------------------

  async applyWrite(bucket, norm, opts = {}) {
    if (opts.fast || runtime.optMode === 'optimized') return this.applyWriteFast(bucket, norm);
    return this.applyWriteBaseline(bucket, norm);
  }

  /** Baseline write path: one fsync per write, MQ push awaited inside the lock. */
  async applyWriteBaseline(bucket, norm) {
    return this.withLock(bucket, async () => {
      this.inflight.set(bucket, (this.inflight.get(bucket) || 0) + 1);
      const started = performance.now();
      try {
        const state = this.bucket(bucket, true);

        // Idempotent replay of the exact same request number.
        const prior = state.idem[norm.requestId];
        if (prior) {
          return { httpStatus: prior.status === 'applied' ? 200 : 409, body: { ok: prior.status === 'applied', replayed: true, ...prior } };
        }

        if (norm.op === 'delete' && !state.objects[norm.path]) {
          const outcome = {
            status: 'rejected', code: 'OBJECT_NOT_FOUND',
            message: `object not found: ${norm.path}`, at: nowIso(),
          };
          state.idem[norm.requestId] = outcome;
          const t0 = performance.now();
          await this.journal.append({ t: 'write', bucket, request_id: norm.requestId, outcome });
          runtime.hist.persist.observe(performance.now() - t0);
          return { httpStatus: 409, body: { ok: false, ...outcome, request_id: norm.requestId } };
        }

        const tAlloc0 = performance.now();
        const version = this.seq + 1;
        this.seq = version;
        const allocMs = performance.now() - tAlloc0;
        runtime.hist.alloc.observe(allocMs);
        const ev = {
          version, bucket, request_id: norm.requestId, op: norm.op,
          path: norm.path,
          ...(norm.op === 'put' ? { digest: norm.digest, bytes: norm.bytes } : {}),
          at: nowIso(),
        };
        applyEvent(state, ev);
        const outcome = { status: 'applied', version, ev, at: nowIso() };
        state.idem[norm.requestId] = outcome;
        const tPersist0 = performance.now();
        await this.journal.append({ t: 'write', bucket, request_id: norm.requestId, outcome });
        const persistMs = performance.now() - tPersist0;
        runtime.hist.persist.observe(persistMs);

        // Notification is best-effort with durable resync safety net.
        const tMq0 = performance.now();
        const delivered = await publishEventToMq(ev);
        const mqMs = performance.now() - tMq0;
        runtime.hist.mqPush.observe(mqMs);
        return {
          httpStatus: 200,
          body: {
            ok: true, status: 'applied', version, request_id: norm.requestId, event: ev, mq_published: delivered,
            optimization: 'baseline',
            timing: { alloc_ms: Number(allocMs.toFixed(3)), persist_ms: Number(persistMs.toFixed(3)), mq_ms: Number(mqMs.toFixed(3)), total_ms: Number((performance.now() - started).toFixed(3)) },
          },
        };
      } finally {
        const n = (this.inflight.get(bucket) || 1) - 1;
        if (n <= 0) this.inflight.delete(bucket);
        else this.inflight.set(bucket, n);
      }
    });
  }

  /**
   * Optimized write path:
   *  - O(1) ordered reducer (no per-event re-sort / duplicate scan on a long
   *    history);
   *  - the bucket state lock only guards the in-memory state transition and
   *    log enqueue; the durability promise is awaited OUTSIDE the lock, so a
   *    64-way burst coalesces in the DurableLog group commit (one writev +
   *    fsync per window) while every response still waits for its fsync;
   *  - MQ push is dispatched asynchronously after the durable commit is
   *    enqueued (MQ is version-deduped and has flusher/boot resync safety).
   * Rejection semantics are unchanged: missing delete -> 409, no version,
   * no MQ notification, and the rejection is persisted by request id.
   */
  async applyWriteFast(bucket, norm) {
    this.inflight.set(bucket, (this.inflight.get(bucket) || 0) + 1);
    const started = performance.now();
    try {
      const phase = await this.withLock(bucket, () => {
        const state = this.bucket(bucket, true);

        const prior = state.idem[norm.requestId];
        if (prior) {
          return {
            kind: 'replay',
            httpStatus: prior.status === 'applied' ? 200 : 409,
            body: { ok: prior.status === 'applied', replayed: true, ...prior },
          };
        }

        if (norm.op === 'delete' && !state.objects[norm.path]) {
          const outcome = {
            status: 'rejected', code: 'OBJECT_NOT_FOUND',
            message: `object not found: ${norm.path}`, at: nowIso(),
          };
          state.idem[norm.requestId] = outcome;
          const commit = this.journal.append({ t: 'write', bucket, request_id: norm.requestId, outcome });
          return { kind: 'reject', outcome, requestId: norm.requestId, commit };
        }

        const tAlloc0 = performance.now();
        const version = this.seq + 1;
        this.seq = version;
        const allocMs = performance.now() - tAlloc0;
        runtime.hist.alloc.observe(allocMs);

        const ev = {
          version, bucket, request_id: norm.requestId, op: norm.op,
          path: norm.path,
          ...(norm.op === 'put' ? { digest: norm.digest, bytes: norm.bytes } : {}),
          at: nowIso(),
        };
        applyEventOrdered(state, ev);
        const outcome = { status: 'applied', version, ev, at: nowIso() };
        state.idem[norm.requestId] = outcome;
        const commit = this.journal.append({ t: 'write', bucket, request_id: norm.requestId, outcome });

        // Async queue push; timed for observability, never blocks the ack.
        const mqStart = performance.now();
        publishEventToMq(ev)
          .then(() => runtime.hist.mqPush.observe(performance.now() - mqStart))
          .catch(() => runtime.hist.mqPush.observe(performance.now() - mqStart));

        return { kind: 'applied', version, ev, commit, allocMs };
      });

      if (phase.kind === 'replay') return { httpStatus: phase.httpStatus, body: phase.body };

      if (phase.kind === 'reject') {
        const t0 = performance.now();
        await phase.commit; // rejection result is durable before the 409
        runtime.hist.persist.observe(performance.now() - t0);
        return {
          httpStatus: 409,
          body: {
            ok: false, ...phase.outcome, request_id: phase.requestId, optimization: 'fast',
            timing: { alloc_ms: 0, persist_ms: Number((performance.now() - t0).toFixed(3)), mq_ms: 0, total_ms: Number((performance.now() - started).toFixed(3)) },
          },
        };
      }

      // Effective write: wait for the group commit fsync BEFORE returning.
      const tPersist0 = performance.now();
      await phase.commit;
      const persistMs = performance.now() - tPersist0;
      runtime.hist.persist.observe(persistMs);
      return {
        httpStatus: 200,
        body: {
          ok: true, status: 'applied', version: phase.version,
          request_id: norm.requestId, event: phase.ev, mq_published: 'async',
          optimization: 'fast',
          timing: {
            alloc_ms: Number(phase.allocMs.toFixed(3)),
            persist_ms: Number(persistMs.toFixed(3)),
            mq_ms: null,
            total_ms: Number((performance.now() - started).toFixed(3)),
          },
        },
      };
    } finally {
      const n = (this.inflight.get(bucket) || 1) - 1;
      if (n <= 0) this.inflight.delete(bucket);
      else this.inflight.set(bucket, n);
    }
  }

  async purgeBucket(bucket) {
    return this.withLock(bucket, async () => {
      this.buckets.delete(bucket);
      await this.journal.append({ t: 'purge', bucket, at: nowIso() });
      log.info('bucket records purged from old-db', { bucket });
      return { purged: true, bucket };
    });
  }
}

// ---------------------------------------------------------------------------
// MQ delivery + resync
// ---------------------------------------------------------------------------

const pendingMq = [];

async function publishEventToMq(ev, tries = 5) {
  for (let i = 0; i < tries; i += 1) {
    try {
      const r = await httpJson(`${MQ_URL}/publish`, { method: 'POST', body: ev, timeoutMs: 5000 });
      if (r.ok) return true;
    } catch {
      /* retry */
    }
    await sleep(120 * (i + 1));
  }
  pendingMq.push(ev);
  return false;
}

/** Bulk durable publish used by benchmark history seeding (MQ dedups by version). */
async function bulkPublishToMq(messages) {
  try {
    return await httpJson(`${MQ_URL}/bulk-publish`, {
      method: 'POST', body: { messages }, timeoutMs: 60000,
    });
  } catch (err) {
    log.error('bulk MQ publish failed', { err: err.message, count: messages.length });
    return { ok: false, error: err.message };
  }
}

async function mqFlusher(db) {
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
  // Push the complete local event history; MQ deduplicates by version.
  for (let attempt = 0; attempt < 30; attempt += 1) {
    try {
      const h = await httpJson(`${MQ_URL}/health`, { timeoutMs: 2000 });
      if (h.ok) break;
    } catch { /* wait */ }
    await sleep(1000);
  }
  const all = [];
  for (const [bucket, state] of db.buckets) {
    for (const ev of state.events) all.push(ev);
  }
  all.sort((a, b) => a.version - b.version);
  let sent = 0;
  for (const ev of all) {
    try {
      const r = await httpJson(`${MQ_URL}/publish`, { method: 'POST', body: ev, timeoutMs: 5000 });
      if (r.ok) sent += 1;
    } catch { /* flusher handles */ }
  }
  log.info('boot MQ sync complete', { events: all.length, accepted: sent });
}

// ---------------------------------------------------------------------------
// HTTP server
// ---------------------------------------------------------------------------

const db = new OldDb(DATA_DIR);

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  instrumentRequest(req, res);

  if (req.method === 'OPTIONS') return sendJson(res, 204, {});

  try {
    if (await handleInternalControl(req, res, p)) return;

    if (p === '/health' && req.method === 'GET') {
      return sendJson(res, 200, {
        ok: true, service: 'old-db', role: 'old-db', pid: process.pid,
        opt_mode: runtime.optMode, ts: nowIso(), seq: db.seq, seeded: db.seeded,
        inflight: [...db.inflight.entries()].reduce((n, [, c]) => n + c, 0),
      });
    }

    if (p === '/internal/meta' && req.method === 'GET') {
      return sendJson(res, 200, { seq: db.seq, seeded: db.seeded, buckets: SEED_BUCKETS, opt_mode: runtime.optMode, pid: process.pid });
    }

    if (p === '/internal/seq/alloc' && req.method === 'POST') {
      const body = await readJson(req);
      if (!body.key) throw httpError(400, 'MISSING_KEY', 'key required');
      const r = await timeStage(runtime.hist.alloc, () => db.allocVersion(String(body.key)));
      return sendJson(res, 200, { ...r, pid: process.pid });
    }

    if (p === '/internal/seq/alloc-bulk' && req.method === 'POST') {
      const body = await readJson(req);
      if (!body.key) throw httpError(400, 'MISSING_KEY', 'key required');
      const count = Math.min(Number(body.count) || 1, 200000);
      const r = await timeStage(runtime.hist.alloc, () => db.allocVersionBulk(String(body.key), count));
      return sendJson(res, 200, { ...r, pid: process.pid });
    }

    if (p === '/internal/bench/seed' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024);
      const bucket = String(body.bucket || 'bench-old').trim();
      const count = Math.min(Math.max(Number(body.count) || 4000, 1), 20000);
      const r = await db.seedBench(bucket, count);
      return sendJson(res, 200, { ...r, pid: process.pid, opt_mode: runtime.optMode });
    }

    if (p === '/internal/reconcile/bundle' && req.method === 'GET') {
      return sendJson(res, 200, db.reconcileBundle());
    }

    if (p === '/internal/routing' && req.method === 'GET') {
      const out = {};
      for (const b of new Set([...SEED_BUCKETS, ...db.routing.keys()])) out[b] = db.getRouting(b);
      return sendJson(res, 200, { routing: out });
    }

    let m = p.match(/^\/internal\/routing\/([^/]+)$/);
    if (m && req.method === 'GET') {
      return sendJson(res, 200, db.getRouting(decodeURIComponent(m[1])));
    }
    if (m && req.method === 'POST') {
      const bucket = decodeURIComponent(m[1]);
      const body = await readJson(req);
      if (body.action === 'cas') {
        const next = await db.casRouting(bucket, body.expect || [], body.patch || {});
        return sendJson(res, 200, { ok: true, routing: next });
      }
      if (body.action === 'progress') {
        db.updateRoutingProgress(bucket, body.migration || {});
        return sendJson(res, 200, { ok: true, routing: db.getRouting(bucket) });
      }
      if (body.action === 'flush') {
        await db.flushRouting(bucket);
        return sendJson(res, 200, { ok: true, routing: db.getRouting(bucket) });
      }
      // Direct put (used only by trusted orchestration).
      const next = await db.casRouting(bucket, null, body.routing || body.patch || {});
      return sendJson(res, 200, { ok: true, routing: next });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/apply$/);
    if (m && req.method === 'POST') {
      const bucket = decodeURIComponent(m[1]);
      const body = await readJson(req);
      const norm = normalizeWrite({ ...body, bucket });
      const result = await db.applyWrite(bucket, norm, { fast: runtime.optMode === 'optimized' });
      return sendJson(res, result.httpStatus, result.body);
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/objects$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const state = db.bucket(bucket);
      if (!state) return sendJson(res, 404, { ok: false, code: 'BUCKET_ABSENT', bucket });
      return sendJson(res, 200, {
        bucket, present: true, object_count: Object.keys(state.objects).length,
        objects: bucketObjects(state),
      });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/blocks$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const state = db.bucket(bucket);
      if (!state) return sendJson(res, 404, { ok: false, code: 'BUCKET_ABSENT', bucket });
      const stats = bucketStats(state);
      return sendJson(res, 200, {
        bucket, present: true, object_count: stats.objectCount,
        dedup_bytes: stats.dedupBytes, refs: stats.blocks, blocks: stats.blocks,
      });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/summary$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const state = db.bucket(bucket);
      if (!state) return sendJson(res, 404, { ok: false, code: 'BUCKET_ABSENT', bucket });
      const stats = bucketStats(state);
      return sendJson(res, 200, {
        bucket, present: true,
        objects: Object.values(state.objects),
        refs: stats.blocks, dedup_bytes: stats.dedupBytes,
        object_count: stats.objectCount, block_count: stats.blockCount,
        event_count: state.events.length,
        max_version: state.events.length ? state.events[state.events.length - 1].version : 0,
        fingerprint: stateFingerprint({ objects: state.objects, refs: state.refs, sizes: state.sizes }),
        routing: db.getRouting(bucket),
      });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/state$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const state = db.bucket(bucket);
      if (!state) return sendJson(res, 404, { ok: false, code: 'BUCKET_ABSENT', bucket });
      const stats = bucketStats(state);
      return sendJson(res, 200, {
        bucket, present: true,
        objects: Object.values(state.objects),
        refs: stats.blocks,
        dedup_bytes: stats.dedupBytes,
        object_count: stats.objectCount,
        event_count: state.events.length,
        events: state.events,
        max_version: state.events.length ? state.events[state.events.length - 1].version : 0,
        fingerprint: core.stateFingerprint({ objects: state.objects, refs: state.refs, sizes: state.sizes }),
        routing: db.getRouting(bucket),
      });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/events$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const state = db.bucket(bucket);
      const after = Number(url.searchParams.get('after') || 0);
      const limit = Math.min(Number(url.searchParams.get('limit') || 5000), 20000);
      if (!state) return sendJson(res, 200, { bucket, events: [], next_version: after, total: 0 });
      const events = state.events.filter((e) => e.version > after).slice(0, limit);
      const nextVersion = events.length ? events[events.length - 1].version : after;
      return sendJson(res, 200, { bucket, events, next_version: nextVersion, total: state.events.length });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/inflight$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      return sendJson(res, 200, { bucket, inflight: db.inflight.get(bucket) || 0 });
    }

    m = p.match(/^\/internal\/buckets\/([^/]+)\/purge$/);
    if (m && req.method === 'POST') {
      const bucket = decodeURIComponent(m[1]);
      const r = await db.purgeBucket(bucket);
      return sendJson(res, 200, r);
    }

    if (p === '/internal/all-events' && req.method === 'GET') {
      const out = {};
      for (const [bucket, state] of db.buckets) out[bucket] = state.events;
      return sendJson(res, 200, { seq: db.seq, buckets: out });
    }

    if (p === '/internal/overview' && req.method === 'GET') {
      const buckets = {};
      for (const b of new Set([...SEED_BUCKETS, ...db.routing.keys(), ...db.buckets.keys()])) {
        const state = db.bucket(b);
        buckets[b] = {
          routing: db.getRouting(b),
          stats: state ? bucketStats(state) : null,
          eventCount: state ? state.events.length : 0,
          present: !!state,
        };
      }
      return sendJson(res, 200, { service: 'old-db', seq: db.seq, buckets, ts: nowIso() });
    }

    return sendJson(res, 404, { ok: false, code: 'NOT_FOUND', path: p });
  } catch (err) {
    const status = err.status || 500;
    if (status >= 500) log.error('handler error', { path: p, err: err.stack || err.message });
    return sendJson(res, status, { ok: false, code: err.code || 'INTERNAL', message: err.message });
  }
});

server.listen(PORT, HOST, () => {
  log.info('old-db listening', { host: HOST, port: PORT, dataDir: DATA_DIR, mq: MQ_URL });
  bootMqSync(db).catch((e) => log.error('boot mq sync failed', { err: e.message }));
  mqFlusher(db);
});

function shutdown() {
  log.info('shutting down');
  db.journal.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
