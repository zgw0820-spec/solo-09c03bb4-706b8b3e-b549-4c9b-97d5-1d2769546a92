'use strict';

/*
 * gateway: 目录网关 (two independent instances, GW_ID=a|b).
 *
 * Public surface (used by the web console and the stress client):
 *   GET  /                         web console
 *   GET  /health                   liveness
 *   GET  /api/overview             every bucket: location / progress / counts /
 *                                  dedup bytes / failures / reconcile delta
 *   GET  /api/buckets/:b           full bucket detail
 *   GET  /api/buckets/:b/objects   live objects
 *   GET  /api/buckets/:b/blocks    same-bucket block reference table
 *   GET  /api/buckets/:b/events    version-ordered event log
 *   POST /api/buckets/:b/write     {request_id, op, path, digest, bytes}
 *   PUT  /api/buckets/:b/objects   put (request_id in body/header)
 *   DELETE /api/buckets/:b/objects delete (?path=... or body)
 *   POST /api/buckets/:b/migrate   start online backfill  {fault?}
 *   POST /api/buckets/:b/cutover    switch to new shard DB
 *   POST /api/buckets/:b/rollback  roll back before switch
 *   GET  /api/buckets/:b/reconcile version-order replay + MQ consistency
 *   GET  /api/reconcile            global cross-DB version uniqueness check
 *   GET  /api/mq/messages|stats    queue inspection
 *   GET  /api/metrics              gateway counters
 *   GET  /api/stress-report        latest stress report
 *   POST /api/internal/stress-report
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');
const core = require('../lib/core');
const {
  runtime, instrumentRequest, handleInternalControl, startModeSync,
} = require('../lib/runtime');
const benchmark = require('./benchmark');

const {
  sleep, nowIso, rid, sendJson, readJson, httpJson, waitFor,
  normalizeWrite, httpError, makeLogger, replayEvents, replayEventsFast,
  bucketStats, shardForBucket,
} = core;

const SHARD_COUNT = Number(process.env.SHARD_COUNT || 4);
const dbShardOf = (bucket) => shardForBucket(bucket, SHARD_COUNT);

const GW_ID = process.env.GATEWAY_ID || process.env.GW_ID || 'a';
const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.HOST || '0.0.0.0';
const OLD_URL = (process.env.OLDDB_URL || 'http://old-db:9101').replace(/\/$/, '');
const NEW_URL = (process.env.NEWDB_URL || 'http://new-db:9102').replace(/\/$/, '');
const MQ_URL = (process.env.MQ_URL || 'http://mq:9200').replace(/\/$/, '');
const WEB_DIR = process.env.WEB_DIR || path.join(__dirname, '..', '..', 'web');
const REPORT_FILE = process.env.REPORT_FILE || '/reports/stress-report.json';
const PEER_URL = (process.env.PEER_URL || '').replace(/\/$/, '');
const SELF_URL = process.env.SELF_URL || `http://127.0.0.1:${PORT}`;

runtime.role = `gateway-${GW_ID}`;
runtime.serviceName = process.env.SERVICE_NAME || `gsb-gateway-${GW_ID}`;

const log = makeLogger(`gateway-${GW_ID}`);

// The gateway learns about mode changes made through the peer gateway via the
// old-db authority poller; the local console controller sets it directly.
startModeSync(OLD_URL);

// ---------------------------------------------------------------------------
// Local counters
// ---------------------------------------------------------------------------

const metrics = {
  gateway: GW_ID,
  started_at: nowIso(),
  requests: 0,
  applied: 0,
  rejected: 0,
  dedup: 0,
  errors: 0,
  byBucket: new Map(),
};

function bucketMetrics(bucket) {
  if (!metrics.byBucket.has(bucket)) {
    metrics.byBucket.set(bucket, { requests: 0, applied: 0, rejected: 0, dedup: 0, errors: 0 });
  }
  return metrics.byBucket.get(bucket);
}

function countWrite(bucket, kind) {
  metrics.requests += 1;
  const bm = bucketMetrics(bucket);
  bm.requests += 1;
  if (kind === 'applied') { metrics.applied += 1; bm.applied += 1; }
  else if (kind === 'rejected') { metrics.rejected += 1; bm.rejected += 1; }
  else if (kind === 'dedup') { metrics.dedup += 1; bm.dedup += 1; }
  else if (kind === 'error') { metrics.errors += 1; bm.errors += 1; }
}

const reconcileCache = new Map(); // bucket -> report
let latestReport = null;
let reportFileReadOnly = false;
try {
  if (fs.existsSync(REPORT_FILE)) latestReport = JSON.parse(fs.readFileSync(REPORT_FILE, 'utf8'));
} catch { /* ignore */ }

// ---------------------------------------------------------------------------
// Upstream helpers
// ---------------------------------------------------------------------------

const enc = encodeURIComponent;

async function oldCall(p, opts) {
  const r = await httpJson(`${OLD_URL}${p}`, opts);
  if (!r.ok && r.status >= 500) {
    throw httpError(502, 'OLDDB_ERROR', `old-db ${p} -> ${r.status}`);
  }
  return r;
}
async function newCall(p, opts) {
  const r = await httpJson(`${NEW_URL}${p}`, opts);
  if (!r.ok && r.status >= 500) {
    throw httpError(502, 'NEWDB_ERROR', `new-db ${p} -> ${r.status}`);
  }
  return r;
}
async function mqCall(p, opts) {
  const r = await httpJson(`${MQ_URL}${p}`, opts);
  if (!r.ok) throw httpError(502, 'MQ_ERROR', `mq ${p} -> ${r.status}`);
  return r;
}

async function getRouting(bucket) {
  const r = await oldCall(`/internal/routing/${enc(bucket)}`);
  if (!r.ok || !r.json) throw httpError(502, 'ROUTING_UNAVAILABLE', 'cannot read routing');
  return r.json;
}

/**
 * Tiny TTL routing cache used by READ/QUERY paths in optimized mode. The write
 * path and migration orchestration always read fresh routing (the cutover
 * barrier depends on it). TTL is short (80ms) and local migration actions
 * invalidate explicitly, so a switch is visible within one TTL at worst.
 */
const routingCache = new Map();
const ROUTING_CACHE_TTL_MS = Number(process.env.ROUTING_CACHE_TTL_MS || 80);
async function getRoutingCached(bucket) {
  if (runtime.optMode !== 'optimized') return getRouting(bucket);
  const now = Date.now();
  const hit = routingCache.get(bucket);
  if (hit && now - hit.at < ROUTING_CACHE_TTL_MS) return hit.rt;
  const rt = await getRouting(bucket);
  routingCache.set(bucket, { rt, at: now });
  return rt;
}
function invalidateRoutingCache(bucket) {
  if (bucket) routingCache.delete(bucket);
  else routingCache.clear();
}

/**
 * Cutover barrier: while a bucket is `cutting`, writes wait for the routing
 * decision instead of failing. The cutover protocol flips to new (or back to
 * old on abort) within a second or two.
 */
async function resolveRoutingForWrite(bucket) {
  let rt = await getRouting(bucket);
  if (rt.state === 'cutting') {
    rt = await waitFor(
      async () => {
        const cur = await getRouting(bucket);
        return cur.state === 'cutting' ? null : cur;
      },
      { intervalMs: 25, timeoutMs: 20000, label: `cutover barrier ${bucket}` }
    );
  }
  return rt;
}

function targetForRouting(rt) {
  return rt.location === 'new' && rt.state === 'serving-new' ? NEW_URL : OLD_URL;
}

// ---------------------------------------------------------------------------
// Five-process topology / observability + online optimization switch
// ---------------------------------------------------------------------------

const switchHistory = [];
const benchJobs = new Map();

async function fetchInfo(base, role, name, { self = false } = {}) {
  if (self) return {
    role, name, url: SELF_URL, alive: true,
    pid: process.pid, hostname: runtime.hostname, opt_mode: runtime.optMode,
    inflight: runtime.inflight, uptime_s: runtime.uptimeS(), info: runtime.info(),
  };
  try {
    const r = await httpJson(`${base}/internal/info`, { timeoutMs: 2500 });
    if (!r.ok || !r.json) throw new Error(`info ${r.status}`);
    return {
      role, name, url: base, alive: true,
      pid: r.json.pid, hostname: r.json.hostname, opt_mode: r.json.opt_mode,
      inflight: r.json.inflight, uptime_s: r.json.uptime_s, info: r.json,
    };
  } catch (err) {
    return { role, name, url: base, alive: false, error: err.message, pid: null, hostname: null, opt_mode: null, info: null };
  }
}

/** Collect PID / in-flight / stage & route latency for all five processes. */
async function collectTopology() {
  const peerId = GW_ID === 'a' ? 'b' : 'a';
  const processes = await Promise.all([
    fetchInfo(`http://127.0.0.1:${PORT}`, `gateway-${GW_ID}`, `gsb-gateway-${GW_ID}`, { self: true }),
    PEER_URL ? fetchInfo(PEER_URL, `gateway-${peerId}`, `gsb-gateway-${peerId}`)
      : Promise.resolve({ role: `gateway-${peerId}`, name: `gsb-gateway-${peerId}`, url: PEER_URL || null, alive: false, error: 'PEER_URL not configured', pid: null, opt_mode: null, info: null }),
    fetchInfo(OLD_URL, 'old-db', 'gsb-old-db'),
    fetchInfo(NEW_URL, 'new-db', 'gsb-new-db'),
    fetchInfo(MQ_URL, 'mq', 'gsb-mq'),
  ]);
  return {
    ts: nowIso(),
    gateway: GW_ID,
    mode: runtime.optMode,
    thresholds: benchmark.THRESHOLDS,
    processes,
    switch_history: switchHistory.slice(-20),
  };
}

async function waitAllModes(mode, timeoutMs = 6000) {
  const deadline = Date.now() + timeoutMs;
  let topo = null;
  while (Date.now() < deadline) {
    topo = await collectTopology();
    if (topo.processes.every((p) => p.alive && p.opt_mode === mode)) return topo;
    await sleep(120);
  }
  return topo;
}

/**
 * Flip the whole cluster between `baseline` (default) and `optimized` at
 * runtime. No process is started/stopped, so every PID is preserved and
 * in-flight requests keep running on the same event loop. The old-db is the
 * mode authority (POST); the switch is fan-out to the other four processes
 * and each process additionally polls the authority for convergence.
 */
async function setClusterMode(mode, source = 'console') {
  if (!['baseline', 'optimized'].includes(mode)) throw httpError(400, 'BAD_MODE', 'mode must be baseline|optimized');
  const from = runtime.optMode;
  const pidSnapshot = (await collectTopology()).processes.map((p) => ({ role: p.role, pid: p.pid }));

  // Authority first (persists nothing to disk; mode is runtime-only by design).
  const results = {};
  const calls = [
    ['old-db', OLD_URL, `${OLD_URL}/internal/opt/mode`],
    ['new-db', NEW_URL, `${NEW_URL}/internal/opt/mode`],
    ['mq', MQ_URL, `${MQ_URL}/internal/opt/mode`],
  ];
  if (PEER_URL) calls.push([`gateway-${GW_ID === 'a' ? 'b' : 'a'}`, PEER_URL, `${PEER_URL}/internal/opt/mode`]);
  await Promise.all(calls.map(async ([name, , url]) => {
    try {
      const r = await httpJson(url, { method: 'POST', body: { mode, source }, timeoutMs: 4000 });
      results[name] = { ok: r.ok, status: r.status };
    } catch (e) {
      results[name] = { ok: false, error: e.message };
    }
  }));
  runtime.setMode(mode, source); // this gateway
  invalidateRoutingCache(); // mode change alters which read path/cache policy applies
  const topo = await waitAllModes(mode);
  const pidAfter = topo.processes.map((p) => ({ role: p.role, pid: p.pid }));
  const pidStable = pidSnapshot.length === pidAfter.length &&
    pidSnapshot.every((b) => pidAfter.find((a) => a.role === b.role && a.pid === b.pid));
  const entry = { at: nowIso(), from, to: mode, source, pids: pidAfter, pid_stable: pidStable, fanout: results };
  switchHistory.push(entry);
  if (switchHistory.length > 50) switchHistory.shift();
  log.info('cluster optimization mode switched', { from, to: mode, source, pidStable, fanout: results });
  return { ok: true, mode, from, changed: from !== mode, pid_stable: pidStable, fanout: results, processes: topo.processes };
}

const benchmarkCtx = {
  urls: { old: OLD_URL, new: NEW_URL, mq: MQ_URL, self: SELF_URL, peer: PEER_URL },
  setMode: (mode) => setClusterMode(mode, 'benchmark-compare'),
  topology: collectTopology,
};

function startBenchJob(kind, params) {
  const id = rid('benchjob');
  const job = {
    id, kind, status: 'running',
    progress: { phase: 'init', message: '任务已排队' },
    params, started_at: nowIso(), finished_at: null, result: null, error: null,
  };
  benchJobs.set(id, job);
  const onProgress = (p) => { job.progress = { ...job.progress, ...p, at: nowIso() }; };
  const promise = kind === 'compare'
    ? benchmark.runCompare(params || {}, benchmarkCtx, onProgress)
    : benchmark.runBenchmark(params || {}, benchmarkCtx, onProgress);
  promise.then((result) => {
    job.status = 'done'; job.result = result; job.finished_at = nowIso();
    job.progress = { ...job.progress, phase: 'done', message: '实测完成' };
  }).catch((err) => {
    job.status = 'error'; job.error = err.stack || err.message; job.finished_at = nowIso();
    job.progress = { ...job.progress, phase: 'error', message: err.message };
    log.error('benchmark job failed', { id, err: err.message });
  });
  return id;
}

// ---------------------------------------------------------------------------
// Write path
// ---------------------------------------------------------------------------

async function handleWrite(req, res, bucket, body, method) {
  let norm;
  try {
    const u = new URL(req.url, 'http://localhost');
    const merged = { ...(body || {}) };
    if (u.searchParams.get('request_id') && !merged.request_id) merged.request_id = u.searchParams.get('request_id');
    if (method === 'DELETE') {
      if (!merged.path && u.searchParams.get('path')) merged.path = u.searchParams.get('path');
      if (!merged.request_id && req.headers['x-request-id']) merged.request_id = req.headers['x-request-id'];
      merged.op = 'delete';
    } else if (method === 'PUT' || (body && body.op === undefined)) {
      merged.op = body && body.op ? body.op : 'put';
    }
    if (!merged.request_id && req.headers['x-request-id']) merged.request_id = req.headers['x-request-id'];
    norm = normalizeWrite({ ...merged, bucket });
  } catch (err) {
    countWrite(bucket, 'rejected');
    return sendJson(res, err.status || 400, { ok: false, code: err.code || 'BAD_REQUEST', message: err.message });
  }

  let rt;
  try {
    rt = await resolveRoutingForWrite(bucket);
  } catch (err) {
    countWrite(bucket, 'error');
    log.error('routing resolve failed', { bucket, err: err.message });
    return sendJson(res, 503, { ok: false, code: 'ROUTING_BUSY', message: err.message });
  }

  const base = targetForRouting(rt);
  const where = base === NEW_URL ? 'new-db' : 'old-db';
  try {
    const r = await httpJson(`${base}/internal/buckets/${enc(bucket)}/apply`, {
      method: 'POST',
      body: {
        request_id: norm.requestId, op: norm.op, path: norm.path,
        ...(norm.op === 'put' ? { digest: norm.digest, bytes: norm.bytes } : {}),
      },
      timeoutMs: 20000,
    });
    const j = r.json || {};
    if (r.status === 200 && j.ok) {
      countWrite(bucket, j.replayed ? 'dedup' : 'applied');
      return sendJson(res, 200, { ...j, gateway: GW_ID, location: rt.location, served_by: where });
    }
    if (r.status === 409 && (j.code === 'OBJECT_NOT_FOUND' || j.status === 'rejected')) {
      countWrite(bucket, 'rejected');
      return sendJson(res, 409, { ...j, gateway: GW_ID, location: rt.location, served_by: where });
    }
    countWrite(bucket, 'error');
    log.error('upstream apply unexpected', { bucket, status: r.status, j });
    return sendJson(res, 502, { ok: false, code: j.code || 'APPLY_FAILED', message: j.message || 'apply failed', gateway: GW_ID });
  } catch (err) {
    countWrite(bucket, 'error');
    log.error('write upstream error', { bucket, req: norm.requestId, err: err.message });
    return sendJson(res, 502, {
      ok: false, code: 'UPSTREAM_UNAVAILABLE', message: err.message,
      request_id: norm.requestId, gateway: GW_ID, location: rt.location,
    });
  }
}

// ---------------------------------------------------------------------------
// Migration engine (runs inside the gateway that received `migrate`)
// ---------------------------------------------------------------------------

const activeRuns = new Map(); // bucket -> runId

async function fetchAllIdem(bucket) {
  try {
    const base = (await getRouting(bucket)).location === 'new' ? NEW_URL : OLD_URL;
    const r = await httpJson(`${base}/internal/buckets/${enc(bucket)}/idem`);
    return r.ok && r.json ? Object.values(r.json.idem || {}) : [];
  } catch {
    return [];
  }
}

async function progress(bucket, patch) {
  await oldCall(`/internal/routing/${enc(bucket)}`, {
    method: 'POST', body: { action: 'progress', migration: patch },
  }).catch(() => {});
}

async function putRouting(bucket, patch) {
  const r = await oldCall(`/internal/routing/${enc(bucket)}`, {
    method: 'POST', body: { action: 'put', patch },
  });
  invalidateRoutingCache(bucket);
  return r.json;
}

async function failMigration(bucket, runId, err) {
  const rt = await getRouting(bucket).catch(() => null);
  if (!rt || rt.migration?.run_id !== runId) return;
  const migration = {
    ...(rt.migration || {}),
    phase: 'failed',
    caught_up: false,
    error: String(err && err.message ? err.message : err),
    finished_at: nowIso(),
    updated_at: nowIso(),
  };
  await putRouting(bucket, { state: 'serving-old', location: 'old', migration }).catch((e) =>
    log.error('failMigration routing update failed', { bucket, err: e.message }));
  await oldCall(`/internal/routing/${enc(bucket)}`, { method: 'POST', body: { action: 'flush' } }).catch(() => {});
  activeRuns.delete(bucket);
  log.warn('migration failed; old-db continues serving', { bucket, runId, error: migration.error });
}

async function runBackfill(bucket, runId, fault) {
  let cursor = 0;
  let copied = 0;
  let faultFired = false;
  try {
    // Clean target shard before copying.
    await newCall(`/internal/buckets/${enc(bucket)}/reset`, { method: 'POST' }).catch(() => {});
    let idemSent = false;
    for (;;) {
      const rt = await getRouting(bucket);
      if (rt.state !== 'migrating' || rt.migration?.run_id !== runId) {
        log.info('backfill loop stopping (routing changed)', { bucket, state: rt.state });
        return;
      }
      const er = await oldCall(`/internal/buckets/${enc(bucket)}/events?after=${cursor}&limit=500`);
      const events = er.json.events || [];
      const total = er.json.total || 0;

      if (events.length) {
        const idem = idemSent ? [] : await fetchAllIdem(bucket);
        idemSent = true;
        const ing = await newCall(`/internal/shards/${enc(bucket)}/ingest`, {
          method: 'POST', body: { events, idem }, timeoutMs: 30000,
        });
        if (!ing.ok) throw httpError(502, 'INGEST_FAILED', `new-db ingest ${ing.status}`);
        cursor = events[events.length - 1].version;
        copied += events.length;
        const pct = total > 0 ? Math.min(0.999, copied / Math.max(total, copied)) : 0;
        // Do not send `phase` here: start set 'backfill' and the cutover CAS
        // may have moved phase to 'cutting'; only the idle branch sets 'ready'.
        await progress(bucket, {
          copied, total, copied_version: cursor,
          progress: Number(pct.toFixed(4)), caught_up: false, updated_at: nowIso(),
        });

        // Deterministic mid-backfill fault for the failure/recovery scenario.
        if (fault === 'backfill-half' && !faultFired && copied >= 6) {
          faultFired = true;
          throw new Error('INJECTED_BACKFILL_FAILURE');
        }
      } else {
        const pct = 1;
        if (!rt.migration?.caught_up) {
          await progress(bucket, {
            phase: 'ready', copied, total, copied_version: cursor,
            progress: pct, caught_up: true, updated_at: nowIso(),
          });
        }
        await sleep(90);
      }
      await sleep(35);
    }
  } catch (err) {
    await failMigration(bucket, runId, err);
  }
}

async function startMigration(bucket, fault) {
  const current = await getRouting(bucket);
  if (current.state === 'migrating') {
    return { ok: true, alreadyActive: true, routing: current };
  }
  if (current.state === 'cutting') throw httpError(409, 'CUTTING_IN_PROGRESS', 'bucket is switching');
  if (current.state === 'serving-new') throw httpError(409, 'ALREADY_ON_NEW', 'bucket already served by new shard DB');

  const runId = rid('mig');
  const prev = current.migration || {};
  const migration = {
    run_id: runId,
    owner: GW_ID,
    phase: 'backfill',
    fault: fault || null,
    copied: 0, total: 0, copied_version: 0,
    progress: 0, caught_up: false,
    attempts: (prev.attempts || 0) + 1,
    started_at: nowIso(), updated_at: nowIso(), finished_at: null, error: null,
  };
  let rt;
  try {
    rt = await putRouting(bucket, { state: 'migrating', location: 'old', migration });
  } catch (err) {
    if (err.status === 409 && err.current) return { ok: true, alreadyActive: true, routing: err.current };
    throw err;
  }
  activeRuns.set(bucket, runId);
  log.info('migration started', { bucket, runId, fault: fault || null, owner: GW_ID });
  // Background loop — the HTTP call returns immediately.
  runBackfill(bucket, runId, fault).catch((e) => log.error('backfill crashed', { bucket, err: e.message }));
  return { ok: true, routing: rt, run_id: runId };
}

async function rollbackMigration(bucket) {
  const rt = await getRouting(bucket);
  if (rt.state === 'serving-new') {
    throw httpError(409, 'ALREADY_CUT_OVER', 'cannot roll back after cutover; bucket is owned by new-db');
  }
  if (rt.state === 'cutting') throw httpError(409, 'CUTTING_IN_PROGRESS', 'wait for switch to finish');

  const migration = {
    ...(rt.migration || {}),
    phase: 'rolled-back',
    caught_up: false,
    error: null,
    finished_at: nowIso(),
    updated_at: nowIso(),
    rolled_back_at: nowIso(),
  };
  const next = await putRouting(bucket, { state: 'serving-old', location: 'old', migration });
  await oldCall(`/internal/routing/${enc(bucket)}`, { method: 'POST', body: { action: 'flush' } }).catch(() => {});
  activeRuns.delete(bucket);
  // Discard partial / copied shard data; old-db state was never modified by
  // the migration (writes keep landing on old throughout).
  const reset = await newCall(`/internal/buckets/${enc(bucket)}/reset`, { method: 'POST' }).catch((e) => ({ ok: false, error: e.message }));
  log.info('rollback complete; old-db resumes serving', { bucket, reset });
  return { ok: true, routing: next, new_shard_reset: !!reset.ok };
}

async function cutover(bucket) {
  let rt = await getRouting(bucket);
  if (rt.state === 'serving-new') return { ok: true, already: true, routing: rt };
  if (rt.state === 'serving-old') {
    throw httpError(409, 'MIGRATION_NOT_STARTED', 'start migration before cutover');
  }
  if (rt.state === 'cutting') {
    rt = await waitFor(async () => {
      const cur = await getRouting(bucket);
      return cur.state === 'cutting' ? null : cur;
    }, { intervalMs: 30, timeoutMs: 30000, label: `cutover ${bucket}` });
    if (rt.state === 'serving-new') return { ok: true, already: true, routing: rt };
    throw httpError(409, 'CUTOVER_ABORTED', `cutover ended in state ${rt.state}`);
  }

  // migrating -> cutting barrier (CAS so only one cutter proceeds).
  const cutMigration = { ...(rt.migration || {}), phase: 'cutting', updated_at: nowIso() };
  let cut;
  try {
    const r = await oldCall(`/internal/routing/${enc(bucket)}`, {
      method: 'POST',
      body: { action: 'cas', expect: ['migrating'], patch: { state: 'cutting', location: 'old', migration: cutMigration } },
    });
    cut = r.json;
  } catch (err) {
    if (err.status === 409) {
      const cur = await getRouting(bucket);
      if (cur.state === 'cutting') {
        const done = await waitFor(async () => {
          const c = await getRouting(bucket);
          return c.state === 'cutting' ? null : c;
        }, { intervalMs: 30, timeoutMs: 30000, label: `peer cutover ${bucket}` });
        return { ok: true, peer: true, routing: done };
      }
      throw httpError(409, 'ROUTING_CONFLICT', `cannot cut over from ${cur.state}`);
    }
    throw err;
  }

  try {
    // 1) Drain in-flight old-db writes for this bucket.
    await waitFor(async () => {
      const r = await oldCall(`/internal/buckets/${enc(bucket)}/inflight`);
      return (r.json.inflight || 0) === 0;
    }, { intervalMs: 10, timeoutMs: 8000, label: `inflight drain ${bucket}` });

    // 2) Final full catch-up: ship the complete ordered history + idempotency
    //    records to the shard DB (ingest is version-idempotent).
    const [evRes, idemRes] = await Promise.all([
      oldCall(`/internal/buckets/${enc(bucket)}/events?after=0&limit=20000`),
      oldCall(`/internal/buckets/${enc(bucket)}/idem`).catch(() => null),
    ]);
    const events = evRes.json.events || [];
    const idem = idemRes && idemRes.json ? Object.values(idemRes.json.idem || {}) : [];
    const ing = await newCall(`/internal/shards/${enc(bucket)}/ingest`, {
      method: 'POST', body: { events, idem }, timeoutMs: 30000,
    });
    if (!ing.ok) throw httpError(502, 'FINAL_INGEST_FAILED', `final ingest ${ing.status}`);

    // 3) Verify materialized fingerprints match before flipping.
    const [oldState, newState] = await Promise.all([
      oldCall(`/internal/buckets/${enc(bucket)}/state`),
      newCall(`/internal/buckets/${enc(bucket)}/state`),
    ]);
    const o = oldState.json; const n = newState.json;
    if (!o.present || !n.present || o.fingerprint !== n.fingerprint ||
        o.object_count !== n.object_count || o.dedup_bytes !== n.dedup_bytes) {
      throw new Error(`fingerprint mismatch old=${o.fingerprint} new=${n.fingerprint}`);
    }

    // 4) Flip routing to new. Any gateway write waiting on the barrier now
    //    resolves to the new shard DB.
    const doneMigration = {
      ...(cut.routing.migration || {}),
      phase: 'done', caught_up: true, progress: 1,
      copied: events.length, total: events.length,
      copied_version: events.length ? events[events.length - 1].version : 0,
      cutover_at: nowIso(), finished_at: nowIso(), updated_at: nowIso(),
      fingerprint: n.fingerprint, old_purged: false,
    };
    const flipped = await putRouting(bucket, { state: 'serving-new', location: 'new', migration: doneMigration });
    await oldCall(`/internal/routing/${enc(bucket)}`, { method: 'POST', body: { action: 'flush' } }).catch(() => {});

    // 5) Clear the bucket's old records from the original DB. The global
    //    version sequence and the routing catalog remain in old-db.
    let purgeError = null;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      try {
        await oldCall(`/internal/buckets/${enc(bucket)}/purge`, { method: 'POST' });
        break;
      } catch (e) {
        purgeError = e.message;
        await sleep(200 * (attempt + 1));
      }
    }
    const finalMigration = { ...flipped.migration, old_purged: !purgeError, purge_error: purgeError };
    const finalRt = await putRouting(bucket, { migration: finalMigration });
    await oldCall(`/internal/routing/${enc(bucket)}`, { method: 'POST', body: { action: 'flush' } }).catch(() => {});

    activeRuns.delete(bucket);
    log.info('cutover complete', { bucket, versions: events.length, fingerprint: n.fingerprint, purgeError });
    return { ok: true, routing: finalRt, ingest: ing.json, fingerprint: n.fingerprint, old_purged: !purgeError };
  } catch (err) {
    // Abort the barrier back to migrating so writes keep flowing to old.
    log.error('cutover failed; reverting barrier', { bucket, err: err.message });
    const cur = await getRouting(bucket).catch(() => null);
    if (cur && cur.state === 'cutting') {
      const m = { ...(cur.migration || {}), phase: 'backfill', error: err.message, updated_at: nowIso() };
      await putRouting(bucket, { state: 'migrating', location: 'old', migration: m }).catch(() => {});
    }
    throw err;
  }
}

// ---------------------------------------------------------------------------
// Reconciliation
// ---------------------------------------------------------------------------

function diffStates(expected, actual) {
  const diffs = [];
  const expObjs = expected.objects;
  const actObjs = {};
  for (const o of actual.objects || []) actObjs[o.path] = o;

  for (const [p, eo] of Object.entries(expObjs)) {
    const ao = actObjs[p];
    if (!ao) {
      diffs.push({ kind: 'object_missing', path: p, expected: eo.digest });
    } else if (ao.digest !== eo.digest || Number(ao.bytes) !== Number(eo.bytes)) {
      diffs.push({ kind: 'object_mismatch', path: p, expected: { digest: eo.digest, bytes: eo.bytes }, actual: { digest: ao.digest, bytes: ao.bytes } });
    }
  }
  for (const p of Object.keys(actObjs)) {
    if (!expObjs[p]) diffs.push({ kind: 'object_extra', path: p, actual: actObjs[p].digest });
  }

  const actRefs = {};
  for (const r of actual.refs || []) actRefs[r.digest] = r;
  for (const [digest, count] of Object.entries(expected.refs)) {
    const ar = actRefs[digest];
    if (!ar || ar.refs !== count) {
      diffs.push({ kind: 'ref_mismatch', digest, expected: count, actual: ar ? ar.refs : 0 });
    }
  }
  for (const digest of Object.keys(actRefs)) {
    if (expected.refs[digest] === undefined) {
      diffs.push({ kind: 'ref_extra', digest, actual: actRefs[digest].refs });
    }
  }
  const expStats = bucketStats(expected);
  if (expStats.dedupBytes !== Number(actual.dedup_bytes || 0)) {
    diffs.push({ kind: 'dedup_bytes_mismatch', expected: expStats.dedupBytes, actual: actual.dedup_bytes });
  }
  if (expStats.objectCount !== Number(actual.object_count || 0)) {
    diffs.push({ kind: 'object_count_mismatch', expected: expStats.objectCount, actual: actual.object_count });
  }
  return diffs;
}

async function fetchMqBucketVersions(bucket) {
  const r = await mqCall(`/messages?bucket=${enc(bucket)}&limit=20000`).catch((e) => ({ json: { messages: [], error: e.message } }));
  const messages = r.json?.messages || [];
  return { messages, versions: messages.map((m) => m.version).sort((a, b) => a - b) };
}

/**
 * Reconcile one bucket from a single atomic DB state snapshot (which embeds the
 * full event log) plus the MQ. Under concurrent load a committed write can be
 * observable in the DB an instant before its awaited MQ publish lands, so the
 * MQ comparison polls for convergence for a short window before declaring a
 * real difference.
 */
async function reconcileBucket(bucket, { mqWaitMs = 3000 } = {}) {
  const tStart = process.hrtime.bigint();
  const trace = [];
  const mark = (step) => trace.push(`${step}=${(Number(process.hrtime.bigint() - tStart) / 1e6).toFixed(0)}ms`);
  const mode = runtime.optMode;
  const rt = await getRouting(bucket);
  mark('routing');
  const onNew = rt.location === 'new' && rt.state === 'serving-new';
  const base = onNew ? NEW_URL : OLD_URL;

  const tFetch0 = process.hrtime.bigint();
  const stRes = await httpJson(`${base}/internal/buckets/${enc(bucket)}/state`);
  const fetchStateMs = Number(process.hrtime.bigint() - tFetch0) / 1e6;
  mark('state-fetch');
  const actual = stRes.json || {};
  const events = actual.events || [];
  const tReplay0 = process.hrtime.bigint();
  // Optimized mode uses the O(n) ordered replay; baseline keeps the original
  // per-event sort/scan reducer so the before/after spike is reproducible.
  const expected = mode === 'optimized' ? replayEventsFast(events) : replayEvents(events);
  const replayMs = Number(process.hrtime.bigint() - tReplay0) / 1e6;
  mark('replay');
  const differences = diffStates(expected, actual);
  mark('diff');

  const eventVersions = events.map((e) => e.version).sort((a, b) => a - b);
  const eventSet = new Set(eventVersions);
  // Horizon of this atomic DB snapshot: the bucket's own latest version.
  // Reads of DB and MQ are separate requests, so under live load the queue may
  // already contain versions NEWER than this snapshot — those are not diffs.
  const snapshotMax = Number(actual.max_version || (eventVersions.length ? eventVersions[eventVersions.length - 1] : 0));

  // Poll the queue until it covers every snapshot event version (publish is
  // awaited on the write path and failed publishes are retried by flushers).
  //
  // Performance note: the historical baseline expression rebuilt `new Set(mq.versions)`
  // INSIDE the eventVersions.filter predicate, which is O(n^2) Set construction
  // (millions of adds at a 4k+ history) and synchronously blocks the gateway
  // event loop for seconds — the exact reconcile spike that starves /health and
  // object/block queries. Optimized mode hoists one Set per poll (O(n));
  // baseline mode keeps the original expression so the before/after spike is
  // reproducible.
  const tMqPhase0 = process.hrtime.bigint();
  let mq = await fetchMqBucketVersions(bucket);
  let mqPolls = 0;
  const mqFirstCount = mq.versions.length;
  let mqMissingFirst = 0;
  const coverageMissing = (mqVersionsList) => {
    if (mode === 'optimized') {
      const mqVersionSet = new Set(mqVersionsList);
      return eventVersions.filter((v) => !mqVersionSet.has(v));
    }
    // Baseline-compatible: original per-predicate Set reconstruction.
    return eventVersions.filter((v) => !new Set(mqVersionsList).has(v));
  };
  const deadline = Date.now() + mqWaitMs;
  while (Date.now() < deadline) {
    const missing = coverageMissing(mq.versions);
    if (mqPolls === 0) mqMissingFirst = missing.length;
    if (missing.length === 0) break;
    mqPolls += 1;
    await sleep(250);
    mq = await fetchMqBucketVersions(bucket);
  }
  const mqPhaseMs = Number(process.hrtime.bigint() - tMqPhase0) / 1e6;
  mark('mq-phase');

  const mqVersions = mq.versions;
  const mqSet = new Set(mqVersions);
  const missingQueue = eventVersions.filter((v) => !mqSet.has(v));
  // Only queue messages at or below the snapshot horizon can be anomalies;
  // newer ones simply arrived between the two reads.
  const extraQueue = mqVersions.filter((v) => !eventSet.has(v) && v <= snapshotMax);
  const mqFuture = mqVersions.filter((v) => !eventSet.has(v) && v > snapshotMax).length;
  if (missingQueue.length) differences.push({ kind: 'mq_missing', versions: missingQueue });
  if (extraQueue.length) differences.push({ kind: 'mq_extra', versions: extraQueue });

  // The MQ bucket subsequence must itself be strictly version-ordered (the
  // queue list is globally sorted before the bucket filter).
  for (let i = 1; i < mqVersions.length; i += 1) {
    if (mqVersions[i] <= mqVersions[i - 1]) {
      differences.push({ kind: 'mq_order_mismatch' });
      break;
    }
  }

  // Version monotonicity inside the event log.
  for (let i = 1; i < events.length; i += 1) {
    if (events[i].version <= events[i - 1].version) {
      differences.push({ kind: 'version_not_monotonic', at: i });
      break;
    }
  }

  const totalMs = Number(process.hrtime.bigint() - tStart) / 1e6;
  runtime.hist.reconcile.observe(totalMs);
  const report = {
    bucket,
    at: nowIso(),
    gateway: GW_ID,
    mode,
    location: rt.location,
    state: rt.state,
    ok: differences.length === 0,
    diffCount: differences.length,
    differences,
    timing: {
      total_ms: Number(totalMs.toFixed(2)),
      fetch_state_ms: Number(fetchStateMs.toFixed(2)),
      replay_ms: Number(replayMs.toFixed(2)),
      mq_phase_ms: Number(mqPhaseMs.toFixed(2)),
      mq_polls: mqPolls,
      mq_first_count: mqFirstCount,
      mq_missing_first: mqMissingFirst,
      trace,
      replay_engine: mode === 'optimized' ? 'ordered-fast' : 'sort-per-event-baseline',
      mq_check_engine: mode === 'optimized' ? 'set-hoisted-on' : 'set-per-filter-baseline',
      mq_wait_budget_ms: mqWaitMs,
    },
    checks: {
      events: events.length,
      objects_expected: Object.keys(expected.objects).length,
      objects_actual: actual.object_count || 0,
      dedup_bytes_expected: bucketStats(expected).dedupBytes,
      dedup_bytes_actual: actual.dedup_bytes || 0,
      blocks: Object.keys(expected.refs).length,
      mq_messages: mq.messages.length,
      mq_missing: missingQueue,
      mq_extra: extraQueue,
      mq_future_beyond_snapshot: mqFuture,
      snapshot_max_version: snapshotMax,
      fingerprint: actual.fingerprint || null,
    },
  };
  reconcileCache.set(bucket, report);
  return report;
}

/**
 * Global cross-DB reconciliation. Aggregation reads several upstreams; under
 * live load a freshly allocated version can be visible in the sequence authority
 * before its event lands in the shard DB, so the whole check is retried until
 * it settles or the budget is exhausted.
 */
async function globalReconcile({ attempts = 4 } = {}) {
  const tStart = process.hrtime.bigint();
  let last = null;
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    last = await globalReconcileOnce();
    if (last.ok) {
      runtime.hist.globalReconcile.observe(Number(process.hrtime.bigint() - tStart) / 1e6);
      last.mode = runtime.optMode;
      return last;
    }
    if (attempt < attempts) await sleep(800);
  }
  runtime.hist.globalReconcile.observe(Number(process.hrtime.bigint() - tStart) / 1e6);
  if (last) last.mode = runtime.optMode;
  return last;
}

async function globalReconcileOnce() {
  const [oldAll, newAll, meta, mqDedup] = await Promise.all([
    oldCall('/internal/all-events'),
    newCall('/internal/all-events'),
    oldCall('/internal/meta'),
    mqCall('/dedup'),
  ]);
  const oldBuckets = oldAll.json?.buckets || {};
  const newBuckets = newAll.json?.buckets || {};
  const perBucket = {};
  const seen = new Map(); // version -> [{db,bucket,ev}]
  const crossDup = [];
  const replicatedCopies = [];

  const eventKey = (ev) => core.stableJson({
    version: ev.version, bucket: ev.bucket, request_id: ev.request_id,
    op: ev.op, path: ev.path, digest: ev.digest || null, bytes: ev.bytes ?? null,
  });

  const collect = (dbName, buckets) => {
    for (const [b, evs] of Object.entries(buckets)) {
      perBucket[b] = perBucket[b] || {};
      perBucket[b][dbName] = evs.length;
      for (const ev of evs) {
        if (!seen.has(ev.version)) seen.set(ev.version, []);
        seen.get(ev.version).push({ db: dbName, bucket: b, ev, key: eventKey(ev) });
      }
    }
  };
  collect('old-db', oldBuckets);
  collect('new-db', newBuckets);

  for (const [v, copies] of seen) {
    const inOld = copies.filter((c) => c.db === 'old-db');
    const inNew = copies.filter((c) => c.db === 'new-db');
    if (inOld.length && inNew.length) {
      // During online migration the same ordered history is copied into the
      // shard DB: identical same-bucket copies are expected replication.
      const sameBucket = inOld.every((o) => inNew.some((n) => n.bucket === o.bucket && n.key === o.key));
      const identical = copies.every((c) => c.key === copies[0].key);
      if (sameBucket && identical) {
        replicatedCopies.push({ version: v, bucket: inOld[0].bucket });
      } else {
        crossDup.push({ version: v, copies: copies.map((c) => ({ db: c.db, bucket: c.bucket, path: c.ev.path })) });
      }
    }
  }
  const sorted = [...seen.keys()].sort((a, b) => a - b);
  const observedMax = sorted.length ? sorted[sorted.length - 1] : 0;
  const seq = meta.json?.seq || 0;
  // Contiguity is checked over the observed event horizon. `seq` may be a few
  // versions ahead because an alloc can be observed before its event lands.
  const gaps = [];
  for (let v = 1; v <= observedMax; v += 1) if (!seen.has(v)) gaps.push(v);
  const inFlightAllocs = Math.max(0, seq - observedMax);
  const mqUnique = mqDedup.json?.uniqueVersions || 0;
  const mqMax = mqDedup.json?.maxVersion || 0;

  const bucketReports = [];
  const allBuckets = new Set([...Object.keys(oldBuckets), ...Object.keys(newBuckets)]);
  for (const b of allBuckets) {
    try { bucketReports.push(await reconcileBucket(b)); }
    catch (e) { bucketReports.push({ bucket: b, ok: false, diffCount: 1, differences: [{ kind: 'reconcile_error', message: e.message }] }); }
  }

  const diffCount = crossDup.length + gaps.length + bucketReports.reduce((n, r) => n + (r.diffCount || 0), 0);
  return {
    at: nowIso(),
    ok: diffCount === 0,
    diffCount,
    seq,
    observedMaxVersion: observedMax,
    inFlightAllocs,
    totalEventVersions: sorted.length,
    minVersion: sorted[0] || 0,
    maxVersion: observedMax,
    crossDbDuplicates: crossDup,
    replicatedCopies: replicatedCopies.length,
    versionGaps: gaps.slice(0, 100),
    gapCount: gaps.length,
    mqUniqueVersions: mqUnique,
    mqMaxVersion: mqMax,
    perBucket,
    buckets: bucketReports,
  };
}

// ---------------------------------------------------------------------------
// Overview / detail aggregation
// ---------------------------------------------------------------------------

async function overview() {
  const [oldOv, shards, mqHealth, peerMetricsRes] = await Promise.all([
    oldCall('/internal/overview'),
    newCall('/internal/shards').catch(() => ({ json: { shards: [] } })),
    mqCall('/health').catch(() => ({ json: { ok: false } })),
    PEER_URL ? httpJson(`${PEER_URL}/api/metrics`, { timeoutMs: 2000 }).catch(() => null) : Promise.resolve(null),
  ]);
  const peerMetrics = peerMetricsRes && peerMetricsRes.ok ? peerMetricsRes.json : null;

  // Cluster-wide per-bucket counters = this gateway + its peer gateway.
  const clusterBucketMetrics = new Map();
  const mergeBm = (source, map) => {
    for (const [b, local] of Object.entries(map || {})) {
      const cur = clusterBucketMetrics.get(b) || { requests: 0, applied: 0, rejected: 0, dedup: 0, errors: 0 };
      for (const k of Object.keys(cur)) cur[k] += Number(local[k] || 0);
      clusterBucketMetrics.set(b, cur);
    }
  };
  mergeBm(GW_ID, Object.fromEntries(metrics.byBucket));
  if (peerMetrics?.byBucket) mergeBm(peerMetrics.gateway || 'peer', peerMetrics.byBucket);
  const clusterTotals = {
    requests: metrics.requests + (peerMetrics?.requests || 0),
    applied: metrics.applied + (peerMetrics?.applied || 0),
    rejected: metrics.rejected + (peerMetrics?.rejected || 0),
    dedup: metrics.dedup + (peerMetrics?.dedup || 0),
    errors: metrics.errors + (peerMetrics?.errors || 0),
  };

  const oldBuckets = oldOv.json?.buckets || {};
  const shardMap = new Map();
  for (const sh of shards.json?.shards || []) {
    for (const bk of sh.buckets || []) shardMap.set(bk.bucket, { shard: sh.shard, ...bk });
  }
  const buckets = [];
  for (const [b, info] of Object.entries(oldBuckets)) {
    const rt = info.routing;
    const onNew = rt.location === 'new' && rt.state === 'serving-new';
    let stats = info.stats;
    let statePresent = info.present;
    let shardInfo = shardMap.get(b) || null;
    let oldCleared = false;
    let fingerprint = null;
    if (onNew) {
      // Lightweight projection (no full event log) so the 2s overview poll does
      // not serialize/parse a multi-thousand-event history.
      const ns = await newCall(`/internal/buckets/${enc(b)}/blocks`).catch(() => null);
      if (ns && ns.ok && ns.json) {
        stats = {
          objectCount: ns.json.object_count,
          dedupBytes: ns.json.dedup_bytes,
          blockCount: (ns.json.refs || ns.json.blocks || []).length,
        };
        statePresent = true;
      }
      const os = await oldCall(`/internal/buckets/${enc(b)}/state`).catch((e) => e);
      oldCleared = !(os && os.ok && os.json && os.json.present);
      if (shardInfo) fingerprint = shardInfo.fingerprint || fingerprint;
    } else if (shardInfo && rt.state === 'migrating') {
      // Copy in progress; show target shard stats as secondary.
    }
    const bm = clusterBucketMetrics.get(b) || { requests: 0, applied: 0, rejected: 0, dedup: 0, errors: 0 };
    const rec = reconcileCache.get(b);
    buckets.push({
      bucket: b,
      location: rt.location,
      state: rt.state,
      migration: rt.migration || null,
      progress: rt.migration ? rt.migration.progress || 0 : (rt.state === 'serving-new' ? 1 : 0),
      objects: stats ? stats.objectCount : 0,
      dedup_bytes: stats ? stats.dedupBytes : 0,
      blocks: stats ? stats.blockCount : 0,
      old_present: statePresent && !onNew,
      old_cleared: onNew ? oldCleared : false,
      shard: onNew ? (shardInfo?.shard ?? null) : (rt.state === 'migrating' ? shardInfo?.shard ?? null : null),
      gateway_metrics: bm,
      failures: bm.errors + bm.rejected,
      reconcile: rec ? { ok: rec.ok, diffCount: rec.diffCount, at: rec.at } : null,
      fingerprint,
    });
  }
  buckets.sort((a, b) => a.bucket.localeCompare(b.bucket));
  return {
    gateway: GW_ID,
    gateway_pid: process.pid,
    optimization: runtime.optMode,
    peer: peerMetrics ? peerMetrics.gateway : null,
    ts: nowIso(),
    uptime_s: Math.round((Date.now() - new Date(metrics.started_at).getTime()) / 1000),
    metrics: clusterTotals,
    metrics_local: {
      requests: metrics.requests, applied: metrics.applied, rejected: metrics.rejected,
      dedup: metrics.dedup, errors: metrics.errors,
    },
    upstreams: {
      old_db: { url: OLD_URL, ok: !!oldOv.ok, seq: oldOv.json?.seq || 0 },
      new_db: { url: NEW_URL, ok: !!shards.ok, shardCount: shards.json?.shardCount || 4 },
      mq: { url: MQ_URL, ok: !!mqHealth.json?.ok, stored: mqHealth.json?.stored || 0 },
    },
    shards: shards.json?.shards || [],
    buckets,
    stress_report: latestReport ? {
      passed: latestReport.passed,
      status: latestReport.status,
      finished_at: latestReport.finishedAt || latestReport.finished_at,
      summary: latestReport.summary || null,
    } : null,
  };
}

// ---------------------------------------------------------------------------
// Static web console
// ---------------------------------------------------------------------------

function serveWeb(req, res) {
  const file = path.join(WEB_DIR, 'index.html');
  fs.readFile(file, (err, data) => {
    if (err) return sendJson(res, 500, { ok: false, message: 'web console missing' });
    res.writeHead(200, {
      'content-type': 'text/html; charset=utf-8',
      'content-length': data.length,
      'cache-control': 'no-store',
    });
    res.end(data);
  });
}

// ---------------------------------------------------------------------------
// HTTP server
// ---------------------------------------------------------------------------

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  instrumentRequest(req, res);

  if (req.method === 'OPTIONS') return sendJson(res, 204, {});

  try {
    if (await handleInternalControl(req, res, p)) return;

    if (p === '/' || p === '/index.html') return serveWeb(req, res);

    if (p === '/health' && req.method === 'GET') {
      // Local-only liveness: never fans out to upstreams, so it stays fast
      // even while a heavy reconcile runs in another (mode-aware) path.
      return sendJson(res, 200, {
        ok: true, service: 'gateway', gateway: GW_ID, pid: process.pid,
        opt_mode: runtime.optMode, inflight: runtime.inflight,
        uptime_s: runtime.uptimeS(), ts: nowIso(),
      });
    }

    // ---- Five-process observability + online optimization switch ----------
    if (p === '/api/processes' && req.method === 'GET') {
      return sendJson(res, 200, await collectTopology());
    }

    if (p === '/api/optimization' && req.method === 'GET') {
      const topo = await collectTopology();
      return sendJson(res, 200, {
        mode: runtime.optMode,
        default_mode: 'baseline',
        thresholds: benchmark.THRESHOLDS,
        history: switchHistory.slice(-20),
        processes: topo.processes,
      });
    }

    if (p === '/api/optimization/mode' && req.method === 'POST') {
      const body = await readJson(req).catch(() => ({}));
      const r = await setClusterMode(body.mode, body.source || 'console');
      return sendJson(res, 200, r);
    }

    // ---- In-page same-scale benchmark (async jobs + sync endpoints) ------
    if (p === '/api/benchmark/start' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024).catch(() => ({}));
      const id = startBenchJob('run', body);
      return sendJson(res, 202, { ok: true, job_id: id });
    }

    if (p === '/api/benchmark/compare/start' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024).catch(() => ({}));
      const id = startBenchJob('compare', body);
      return sendJson(res, 202, { ok: true, job_id: id });
    }

    let jm = p.match(/^\/api\/benchmark\/jobs\/([^/]+)$/);
    if (jm && req.method === 'GET') {
      const job = benchJobs.get(decodeURIComponent(jm[1]));
      if (!job) return sendJson(res, 404, { ok: false, code: 'JOB_NOT_FOUND' });
      return sendJson(res, 200, job);
    }

    if (p === '/api/benchmark/jobs' && req.method === 'GET') {
      return sendJson(res, 200, { jobs: [...benchJobs.values()].slice(-20).map((j) => ({
        id: j.id, kind: j.kind, status: j.status, progress: j.progress,
        started_at: j.started_at, finished_at: j.finished_at, error: j.error,
      })) });
    }

    if (p === '/api/benchmark/run' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024).catch(() => ({}));
      const report = await benchmark.runBenchmark(body, benchmarkCtx, (prog) => log.info('benchmark progress', prog));
      return sendJson(res, 200, report);
    }

    if (p === '/api/benchmark/compare' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024).catch(() => ({}));
      const report = await benchmark.runCompare(body, benchmarkCtx, (prog) => log.info('compare progress', prog));
      return sendJson(res, 200, report);
    }

    if (p === '/api/health' && req.method === 'GET') {
      const [o, n, m] = await Promise.allSettled([
        httpJson(`${OLD_URL}/health`, { timeoutMs: 3000 }),
        httpJson(`${NEW_URL}/health`, { timeoutMs: 3000 }),
        httpJson(`${MQ_URL}/health`, { timeoutMs: 3000 }),
      ]);
      return sendJson(res, 200, {
        ok: true, gateway: GW_ID, ts: nowIso(),
        upstreams: {
          old_db: o.status === 'fulfilled' && o.value.ok,
          new_db: n.status === 'fulfilled' && n.value.ok,
          mq: m.status === 'fulfilled' && m.value.ok,
        },
      });
    }

    if (p === '/api/overview' && req.method === 'GET') {
      return sendJson(res, 200, await overview());
    }

    if (p === '/api/metrics' && req.method === 'GET') {
      return sendJson(res, 200, {
        gateway: GW_ID, started_at: metrics.started_at,
        ...metrics, byBucket: Object.fromEntries(metrics.byBucket),
      });
    }

    if (p === '/api/stress-report' && req.method === 'GET') {
      if (!latestReport && fs.existsSync(REPORT_FILE)) {
        try { latestReport = JSON.parse(fs.readFileSync(REPORT_FILE, 'utf8')); } catch { /* ignore */ }
      }
      return sendJson(res, 200, latestReport || { ok: false, message: 'no stress report yet' });
    }

    if (p === '/api/internal/stress-report' && req.method === 'POST') {
      const body = await readJson(req, 16 * 1024 * 1024);
      latestReport = body;
      if (!reportFileReadOnly) {
        try {
          fs.mkdirSync(path.dirname(REPORT_FILE), { recursive: true });
          const tmp = `${REPORT_FILE}.tmp-${process.pid}`;
          fs.writeFileSync(tmp, JSON.stringify(body, null, 2));
          fs.renameSync(tmp, REPORT_FILE);
        } catch (e) {
          if (e.code === 'EROFS' || e.code === 'EACCES') {
            reportFileReadOnly = true;
          } else {
            log.warn('cannot persist stress report', { err: e.message });
          }
        }
      }
      return sendJson(res, 200, { ok: true });
    }

    if (p === '/api/reconcile' && req.method === 'GET') {
      return sendJson(res, 200, await globalReconcile());
    }

    if (p === '/api/mq/messages' && req.method === 'GET') {
      const q = url.searchParams.toString();
      const r = await mqCall(`/messages${q ? `?${q}` : ''}`);
      return sendJson(res, 200, r.json);
    }
    if (p === '/api/mq/stats' && req.method === 'GET') {
      const r = await mqCall('/dedup');
      return sendJson(res, 200, r.json);
    }

    // Bucket-scoped routes.
    let m = p.match(/^\/api\/buckets\/([^/]+)\/(write|objects|events|objects-data|blocks|reconcile|migrate|cutover|rollback)$/);
    if (m) {
      const bucket = decodeURIComponent(m[1]);
      const action = m[2];

      if (action === 'write' && (req.method === 'POST')) {
        const body = await readJson(req);
        return await handleWrite(req, res, bucket, body, 'POST');
      }
      if (action === 'objects' && req.method === 'PUT') {
        const body = await readJson(req);
        return await handleWrite(req, res, bucket, body, 'PUT');
      }
      if (action === 'objects' && req.method === 'POST') {
        const body = await readJson(req);
        return await handleWrite(req, res, bucket, body, 'PUT');
      }
      if (action === 'objects' && req.method === 'DELETE') {
        const body = req.headers['content-length'] ? await readJson(req).catch(() => ({})) : {};
        return await handleWrite(req, res, bucket, body, 'DELETE');
      }
      if (action === 'events' && req.method === 'GET') {
        const rt = await getRoutingCached(bucket);
        const base = rt.location === 'new' && rt.state === 'serving-new' ? NEW_URL : OLD_URL;
        const q = url.searchParams.toString();
        const r = await httpJson(`${base}/internal/buckets/${enc(bucket)}/events${q ? `?${q}` : ''}`);
        return sendJson(res, r.status, r.json || { ok: false });
      }
      if (action === 'blocks' && req.method === 'GET') {
        const rt = await getRoutingCached(bucket);
        const base = rt.location === 'new' && rt.state === 'serving-new' ? NEW_URL : OLD_URL;
        const r = await httpJson(`${base}/internal/buckets/${enc(bucket)}/blocks`);
        const blocks = r.json?.refs || r.json?.blocks || [];
        return sendJson(res, r.status, {
          bucket, blocks, dedup_bytes: r.json?.dedup_bytes || 0,
          object_count: r.json?.object_count || 0, gateway: GW_ID,
          opt_mode: runtime.optMode,
        });
      }
      if (action === 'reconcile' && req.method === 'GET') {
        return sendJson(res, 200, await reconcileBucket(bucket));
      }
      if (action === 'migrate' && req.method === 'POST') {
        const body = await readJson(req).catch(() => ({}));
        const r = await startMigration(bucket, body.fault || null);
        return sendJson(res, 202, r);
      }
      if (action === 'cutover' && req.method === 'POST') {
        const r = await cutover(bucket);
        return sendJson(res, 200, r);
      }
      if (action === 'rollback' && req.method === 'POST') {
        const r = await rollbackMigration(bucket);
        return sendJson(res, 200, r);
      }
    }

    // Bucket detail / objects list.
    m = p.match(/^\/api\/buckets\/([^/]+)$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const rt = await getRoutingCached(bucket);
      const onNew = rt.location === 'new' && rt.state === 'serving-new';
      const base = onNew ? NEW_URL : OLD_URL;
      const [st, ev] = await Promise.all([
        httpJson(`${base}/internal/buckets/${enc(bucket)}/summary`).catch((e) => ({ json: { error: e.message }, status: 502 })),
        httpJson(`${base}/internal/buckets/${enc(bucket)}/events?after=0&limit=50`).catch(() => ({ json: { events: [] } })),
      ]);
      return sendJson(res, 200, {
        bucket, gateway: GW_ID, routing: rt,
        state: st.json,
        recent_events: (ev.json?.events || []).slice(-50).reverse(),
        metrics: metrics.byBucket.get(bucket) || null,
        reconcile: reconcileCache.get(bucket) || null,
      });
    }

    m = p.match(/^\/api\/buckets\/([^/]+)\/objects$/);
    if (m && req.method === 'GET') {
      const bucket = decodeURIComponent(m[1]);
      const rt = await getRoutingCached(bucket);
      const base = rt.location === 'new' && rt.state === 'serving-new' ? NEW_URL : OLD_URL;
      const r = await httpJson(`${base}/internal/buckets/${enc(bucket)}/objects`);
      const objects = r.json?.objects || [];
      // `state` stays a compact projection (no event log) for backward
      // compatibility with clients that read the wrapper.
      return sendJson(res, r.status, {
        bucket, objects,
        object_count: r.json?.object_count ?? objects.length,
        gateway: GW_ID, opt_mode: runtime.optMode,
        state: { bucket, object_count: r.json?.object_count ?? objects.length, present: r.json?.present },
      });
    }

    // Generic write with bucket in body.
    if (p === '/api/write' && req.method === 'POST') {
      const body = await readJson(req);
      if (!body.bucket) throw httpError(400, 'BAD_BUCKET', 'bucket required in body');
      return await handleWrite(req, res, String(body.bucket), body, 'POST');
    }

    return sendJson(res, 404, { ok: false, code: 'NOT_FOUND', path: p });
  } catch (err) {
    const status = err.status || 500;
    if (status >= 500) log.error('gateway handler error', { path: p, err: err.stack || err.message });
    else log.info('request rejected', { path: p, status, code: err.code, message: err.message });
    return sendJson(res, status, { ok: false, code: err.code || 'INTERNAL', message: err.message, gateway: GW_ID });
  }
});

server.listen(PORT, HOST, () => {
  log.info('gateway listening', { id: GW_ID, host: HOST, port: PORT, old: OLD_URL, new: NEW_URL, mq: MQ_URL, web: WEB_DIR });
});

function shutdown() {
  log.info('shutting down');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
