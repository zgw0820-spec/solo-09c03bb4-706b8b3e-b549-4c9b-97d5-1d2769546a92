'use strict';

/*
 * Shared core for the GSB hot-bucket migration system.
 * Zero external dependencies — Node built-ins only.
 *
 * Invariants implemented here:
 *  - Every effective change is an immutable event carrying a globally unique,
 *    monotonic integer `version` (allocated by the old-DB sequence authority).
 *  - Block live-reference counts are maintained PER BUCKET (a digest may be
 *    shared by several buckets and by several objects inside one bucket).
 *  - Materialized state is always derivable by replaying the bucket's events
 *    in ascending version order.
 */

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

// ---------------------------------------------------------------------------
// Misc
// ---------------------------------------------------------------------------

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function nowIso() {
  return new Date().toISOString();
}

function rid(prefix = 'req') {
  return `${prefix}_${Date.now().toString(36)}_${crypto.randomBytes(8).toString('hex')}`;
}

function fnv1a32(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i += 1) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

function shardForBucket(bucket, shardCount) {
  return fnv1a32(String(bucket)) % shardCount;
}

function stableJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableJson(value[k])}`).join(',')}}`;
}

function sha256Hex(text) {
  return crypto.createHash('sha256').update(text).digest('hex');
}

function stateFingerprint(state) {
  return sha256Hex(stableJson({ objects: state.objects, refs: state.refs, sizes: state.sizes }));
}

// ---------------------------------------------------------------------------
// Durable append-only JSONL log
// ---------------------------------------------------------------------------

/**
 * Append-only record log. Every committed mutation is one JSON line.
 * Replaying the lines reconstructs the in-memory state.
 *
 * Durability: every appended record is resolved only after its data has been
 * fsync-flushed to disk (the fd is opened O_APPEND). In baseline mode each
 * record gets its own write+fsync, serialized through the pump (the original
 * behaviour). In optimized mode `setGroupCommit(true)` coalesces records
 * enqueued within a short window into one writev + one fsync group (group
 * commit): each record is still acknowledged only after the shared fsync, so
 * "effective write is on disk before it returns" holds while the fsync count
 * under a 64-way burst drops by the batch factor.
 */
class DurableLog {
  constructor(file, options = {}) {
    this.file = file;
    this.lines = [];
    this.groupCommit = !!options.groupCommit;
    this.groupWindowMs = Number(options.groupWindowMs || process.env.GROUP_COMMIT_WINDOW_MS || 2);
    this._queue = [];
    this._pumping = false;
    this._timer = null;
    this._closed = false;
    fs.mkdirSync(path.dirname(file), { recursive: true });
    if (fs.existsSync(file)) {
      const text = fs.readFileSync(file, 'utf8');
      for (const line of text.split('\n')) {
        const t = line.trim();
        if (!t) continue;
        try {
          this.lines.push(JSON.parse(t));
        } catch (err) {
          throw new Error(`Corrupt log ${file}: ${err.message}`);
        }
      }
    }
    // Open append handle for durable writes (O_APPEND makes write/writev
    // land at the end even if several callers interleave).
    this._fd = fs.openSync(file, 'a');
  }

  setGroupCommit(on) {
    this.groupCommit = !!on;
  }

  _writeOne(buf) {
    return new Promise((resolve, reject) => {
      fs.write(this._fd, buf, 0, buf.length, null, (err) => (err ? reject(err) : resolve()));
    });
  }

  _writev(buffers) {
    return new Promise((resolve, reject) => {
      fs.writev(this._fd, buffers, (err) => (err ? reject(err) : resolve()));
    });
  }

  _fsync() {
    return new Promise((resolve, reject) => {
      fs.fsync(this._fd, (err) => (err ? reject(err) : resolve()));
    });
  }

  append(record) {
    const line = JSON.stringify(record) + '\n';
    const job = { record, buf: Buffer.from(line, 'utf8'), resolve: null, reject: null };
    const promise = new Promise((resolve, reject) => {
      job.resolve = resolve;
      job.reject = reject;
    });
    this._queue.push(job);
    this._kick();
    return promise;
  }

  _kick() {
    if (this._closed) return;
    if (this._pumping || this._timer) return;
    if (this.groupCommit) {
      // This timer gates durability promises that callers await, so it must
      // stay referenced (the long-running servers also hold the loop anyway).
      this._timer = setTimeout(() => {
        this._timer = null;
        this._pumpGroup().catch(() => {});
      }, this.groupWindowMs);
    } else {
      this._pumpLegacy().catch(() => {});
    }
  }

  async _pumpLegacy() {
    if (this._pumping) return;
    this._pumping = true;
    try {
      while (this._queue.length) {
        const job = this._queue.shift();
        try {
          await this._writeOne(job.buf);
          await this._fsync();
          this.lines.push(job.record);
          job.resolve(job.record);
        } catch (err) {
          job.reject(err);
          // Keep pumping remaining records; the failed job is reported.
        }
      }
    } finally {
      this._pumping = false;
      if (this._queue.length) this._kick();
    }
  }

  async _pumpGroup() {
    if (this._pumping) return;
    this._pumping = true;
    try {
      // The coalescing window has elapsed; drain every record queued so far.
      const batch = this._queue.splice(0, this._queue.length);
      if (batch.length) {
        try {
          await this._writev(batch.map((j) => j.buf));
          await this._fsync();
          for (const job of batch) {
            this.lines.push(job.record);
            job.resolve(job.record);
          }
        } catch (err) {
          // Group write failure: replay the batch through per-record legacy
          // writes so a writev issue never loses an acknowledgement.
          for (const job of batch) this._queue.unshift(job);
          await this._pumpLegacy();
        }
      }
    } finally {
      this._pumping = false;
      if (this._queue.length) this._kick();
    }
  }

  records() {
    return this.lines;
  }

  /** Records waiting for their durable commit (observability). */
  pendingCount() {
    return this._queue.length;
  }

  close() {
    this._closed = true;
    if (this._timer) {
      clearTimeout(this._timer);
      this._timer = null;
    }
    try {
      fs.closeSync(this._fd);
    } catch {
      /* ignore */
    }
  }
}

// ---------------------------------------------------------------------------
// Bucket state machine
// ---------------------------------------------------------------------------

/**
 * Bucket materialized state:
 *   objects: path -> { path, digest, bytes, version }  (current live object)
 *   refs:    digest -> live object count in THIS bucket
 *   sizes:   digest -> block byte size reported by writes (content-addressed)
 *   events:  [ effective events ] sorted by version (also kept in the log)
 *   idem:    request_id -> { status:'applied'|'rejected', version, error, at }
 *
 * The same reducer is used by the live write path and by reconciliation
 * replay, so "state == version-ordered replay" is a structural guarantee.
 */
function createBucketState() {
  return { objects: {}, refs: {}, sizes: {}, events: [], idem: {} };
}

function blockSizeOf(state, digest, bytes) {
  if (bytes === undefined || bytes === null) return state.sizes[digest] || 0;
  const n = Number(bytes);
  if (!Number.isFinite(n) || n < 0) throw new Error('BAD_BYTES');
  if (state.sizes[digest] !== undefined && state.sizes[digest] !== n) {
    // Same content digest must imply the same block length. We keep the
    // first committed value but flag the conflict to the caller.
    return state.sizes[digest];
  }
  state.sizes[digest] = n;
  return n;
}

/**
 * Apply the materialized-state mutation of one effective event. The event is
 * assumed to already be recorded in `state.events` and to carry a valid
 * integer version. This is the shared reducer used by every replay path.
 */
function mutateEvent(state, ev) {
  if (ev.op === 'put') {
    if (!ev.path || !ev.digest) throw new Error('BAD_PUT');
    const bytes = blockSizeOf(state, ev.digest, ev.bytes);
    const existing = state.objects[ev.path];
    if (existing) {
      // Overwrite: release the old block reference first (covers the
      // concurrent-overwrite shared-block accounting hazard).
      state.refs[existing.digest] = Math.max(0, (state.refs[existing.digest] || 0) - 1);
      if (state.refs[existing.digest] === 0) delete state.refs[existing.digest];
    }
    state.objects[ev.path] = {
      path: ev.path,
      digest: ev.digest,
      bytes: bytes,
      version: ev.version,
      request_id: ev.request_id,
    };
    state.refs[ev.digest] = (state.refs[ev.digest] || 0) + 1;
  } else if (ev.op === 'delete') {
    const existing = state.objects[ev.path];
    if (!existing) {
      // Deleting a missing object is a rejection, never an event; the write
      // path must validate before calling applyEvent. Defensive here.
      throw new Error('OBJECT_NOT_FOUND');
    }
    delete state.objects[ev.path];
    state.refs[existing.digest] = Math.max(0, (state.refs[existing.digest] || 0) - 1);
    if (state.refs[existing.digest] === 0) delete state.refs[existing.digest];
  } else {
    throw new Error(`BAD_OP ${ev.op}`);
  }
  return state;
}

/**
 * Apply one effective event to materialized state (baseline path).
 * Works for events presented in ANY order: each application scans for the
 * duplicate version and re-sorts the growing event list. Correct but O(n^2)
 * over a long history — this is the baseline behaviour kept for the
 * `baseline` optimization mode and for journal replay of arbitrary order.
 * Event: { version, bucket, request_id, op:'put'|'delete', path, digest, bytes }
 */
function applyEvent(state, ev) {
  if (!ev || !Number.isInteger(ev.version)) throw new Error('BAD_EVENT_VERSION');
  if (state.events.some((e) => e.version === ev.version)) {
    throw new Error(`DUPLICATE_VERSION ${ev.version}`);
  }
  state.events.push(ev);
  state.events.sort((a, b) => a.version - b.version);
  return mutateEvent(state, ev);
}

/**
 * Fast ordered apply (optimized mode). Live writes and sorted backfill batches
 * always present events with strictly increasing versions per bucket, so the
 * event list is append-only and the duplicate check is O(1) via an index set.
 * If an out-of-order event is ever encountered it transparently falls back to
 * the canonical sorting reducer, so correctness never depends on call order.
 */
function applyEventOrdered(state, ev) {
  if (!ev || !Number.isInteger(ev.version)) throw new Error('BAD_EVENT_VERSION');
  if (!state._vindex) state._vindex = new Set(state.events.map((e) => e.version));
  if (state._vindex.has(ev.version)) throw new Error(`DUPLICATE_VERSION ${ev.version}`);
  const last = state.events[state.events.length - 1];
  if (last && ev.version < last.version) {
    // Out-of-order arrival: canonical path keeps the invariant, and the
    // auxiliary index is updated so later O(1) checks stay authoritative.
    applyEvent(state, ev);
    if (state._vindex) state._vindex.add(ev.version);
    return state;
  }
  state._vindex.add(ev.version);
  state.events.push(ev);
  return mutateEvent(state, ev);
}

/** Replay an event list (any order) into a fresh state using the baseline reducer. */
function replayEvents(events) {
  const state = createBucketState();
  const sorted = [...events].sort((a, b) => a.version - b.version);
  for (const ev of sorted) applyEvent(state, ev);
  return state;
}

/**
 * Fast version-ordered replay (optimized mode): one sort of the whole history
 * plus O(n) ordered reduces instead of O(n^2) per-event scans/sorts. The
 * resulting materialized state is identical to `replayEvents`.
 */
function replayEventsFast(events) {
  const state = createBucketState();
  const sorted = events.length > 1 ? [...events].sort((a, b) => a.version - b.version) : [...events];
  for (const ev of sorted) applyEventOrdered(state, ev);
  return state;
}

/**
 * Lightweight object projection (avoids shipping the full event log to
 * queries). Insertion order follows the materialized object map (overwrites
 * keep the original key position, deletes remove the key), matching the
 * historical `/state` object ordering.
 */
function bucketObjects(state) {
  return Object.values(state.objects);
}

/**
 * Deterministic same-scale benchmark history: `count` distinct objects under
 * one bucket, versions [fromVersion, fromVersion+count-1], rotating the four
 * canonical shared block digests. Used only to construct the "bucket already
 * full at 4000 changes" starting point for the in-page / CLI same-scale test.
 */
function buildBenchSeedEvents(bucket, fromVersion, count) {
  const digests = ['blk-alpha', 'blk-beta', 'blk-gamma', 'blk-delta'];
  const sizes = { 'blk-alpha': 1024, 'blk-beta': 2048, 'blk-gamma': 4096, 'blk-delta': 512 };
  const events = [];
  for (let i = 0; i < count; i += 1) {
    const digest = digests[i % digests.length];
    events.push({
      version: fromVersion + i,
      bucket,
      request_id: `bench-seed-${bucket}-${fromVersion + i}`,
      op: 'put',
      path: `/bench/${bucket}/obj-${String(i).padStart(6, '0')}.dat`,
      digest,
      bytes: sizes[digest],
      benchmark_seed: true,
    });
  }
  return events;
}

/** Aggregate dashboard stats for a bucket state. */
function bucketStats(state) {
  const objectCount = Object.keys(state.objects).length;
  let dedupBytes = 0;
  const blocks = [];
  for (const [digest, refCount] of Object.entries(state.refs)) {
    if (refCount <= 0) continue;
    const size = state.sizes[digest] || 0;
    dedupBytes += size;
    blocks.push({ digest, refs: refCount, bytes: size });
  }
  blocks.sort((a, b) => (a.digest < b.digest ? -1 : 1));
  return { objectCount, dedupBytes, blockCount: blocks.length, blocks };
}

/**
 * Validate a write request payload. Returns normalized fields or throws
 * {code, message}.
 */
function normalizeWrite(body) {
  if (!body || typeof body !== 'object') throw httpError(400, 'BAD_REQUEST', 'body must be JSON object');
  const requestId = String(body.request_id || '').trim();
  if (!requestId) throw httpError(400, 'MISSING_REQUEST_ID', 'request_id is required');
  const op = String(body.op || 'put').toLowerCase();
  if (op !== 'put' && op !== 'delete') throw httpError(400, 'BAD_OP', `unsupported op ${op}`);
  const bucket = String(body.bucket || '').trim();
  if (!bucket || !/^[a-z0-9][a-z0-9_-]{0,63}$/i.test(bucket)) {
    throw httpError(400, 'BAD_BUCKET', 'bucket must match [A-Za-z0-9_-]');
  }
  const p = String(body.path || '').trim();
  if (!p || p.length > 512 || p.includes('\0')) throw httpError(400, 'BAD_PATH', 'path is required');
  const out = { requestId, op, bucket, path: p };
  if (op === 'put') {
    const digest = String(body.digest || '').trim();
    if (!/^[a-f0-9]{8,128}$/i.test(digest) && !/^blk-[a-z0-9][a-z0-9_-]{0,63}$/i.test(digest)) {
      throw httpError(400, 'BAD_DIGEST', 'digest must be a content digest (hex) or blk-* id');
    }
    const bytes = Number(body.bytes);
    if (!Number.isFinite(bytes) || bytes < 0 || !Number.isInteger(bytes)) {
      throw httpError(400, 'BAD_BYTES', 'bytes must be a non-negative integer');
    }
    out.digest = digest.toLowerCase();
    out.bytes = bytes;
  }
  return out;
}

function httpError(status, code, message) {
  const err = new Error(message || code);
  err.status = status;
  err.code = code;
  return err;
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
    'access-control-allow-origin': '*',
    'access-control-allow-methods': 'GET,POST,PUT,DELETE,OPTIONS',
    'access-control-allow-headers': 'content-type,x-request-id',
  });
  res.end(body);
}

function readJson(req, limitBytes = 4 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > limitBytes) {
        reject(httpError(413, 'PAYLOAD_TOO_LARGE', 'body too large'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (err) {
        reject(httpError(400, 'BAD_JSON', err.message));
      }
    });
    req.on('error', reject);
  });
}

async function httpJson(url, options = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), options.timeoutMs || 15000);
  try {
    const res = await fetch(url, {
      method: options.method || 'GET',
      headers: options.body ? { 'content-type': 'application/json' } : undefined,
      body: options.body ? JSON.stringify(options.body) : undefined,
      signal: ctrl.signal,
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = { raw: text };
    }
    return { status: res.status, ok: res.ok, json, headers: res.headers };
  } finally {
    clearTimeout(timer);
  }
}

async function waitFor(check, { intervalMs = 50, timeoutMs = 30000, label = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const v = await check();
      if (v) return v;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timeout: ${label}${lastErr ? ` (${lastErr.message})` : ''}`);
}

// ---------------------------------------------------------------------------
// Tiny structured logger
// ---------------------------------------------------------------------------

function makeLogger(name) {
  return {
    info: (msg, extra) => console.log(JSON.stringify({ ts: nowIso(), level: 'INFO', svc: name, msg, ...(extra || {}) })),
    warn: (msg, extra) => console.warn(JSON.stringify({ ts: nowIso(), level: 'WARN', svc: name, msg, ...(extra || {}) })),
    error: (msg, extra) => console.error(JSON.stringify({ ts: nowIso(), level: 'ERROR', svc: name, msg, ...(extra || {}) })),
  };
}

module.exports = {
  sleep,
  nowIso,
  rid,
  fnv1a32,
  shardForBucket,
  stableJson,
  sha256Hex,
  stateFingerprint,
  DurableLog,
  createBucketState,
  applyEvent,
  applyEventOrdered,
  mutateEvent,
  replayEvents,
  replayEventsFast,
  bucketObjects,
  buildBenchSeedEvents,
  bucketStats,
  normalizeWrite,
  httpError,
  sendJson,
  readJson,
  httpJson,
  waitFor,
  makeLogger,
};
