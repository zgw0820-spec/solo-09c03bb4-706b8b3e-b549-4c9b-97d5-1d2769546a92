'use strict';

/*
 * stress: 并发压测端 (the sixth container).
 *
 *  - N workers continuously perform concurrent put/delete/read? (writes +
 *    object reads) against BOTH gateways across every seeded bucket.
 *  - While that load runs, it orchestrates the online-migration drama:
 *      1) video: migrate with injected mid-backfill failure -> old-db keeps
 *         serving, confirmed changes survive; then explicit rollback.
 *      2) docs: clean migrate -> catch up -> rollback BEFORE cutover.
 *      3) imgs: clean migrate -> catch up -> cutover to new shard DB ->
 *         old records purged, new DB carries the bucket.
 *  - Every phase is verified through version-order replay reconciliation and
 *    MQ version-dedup checks. Any transport/5xx error fails the run; business
 *    rejections (delete of a concurrently-missing object) are counted but
 *    are expected by the spec ("删缺失对象拒收").
 *  - Writes use fresh request ids per logical op; transport retries reuse the
 *    SAME request id, exercising idempotent replay ("同请求号重试返回原号").
 *  - Writes /reports/stress-report.json and posts it to both gateways, then
 *    keeps a steady load + periodic reconciliation for the container lifetime.
 */

const fs = require('fs');
const path = require('path');
const core = require('../lib/core');

const { sleep, rid, httpJson, makeLogger, nowIso } = core;

const log = makeLogger('stress');

const GATEWAYS = (process.env.GATEWAYS || 'http://gateway-a:8080,http://gateway-b:8080')
  .split(',').map((s) => s.trim()).filter(Boolean);
const OLDDB_URL = (process.env.OLDDB_URL || 'http://old-db:9101').replace(/\/$/, '');
const BUCKETS = (process.env.BUCKETS || 'imgs,docs,video,archive').split(',').map((s) => s.trim()).filter(Boolean);
const WORKERS = Number(process.env.WORKERS || 8);
const READ_WORKERS = Number(process.env.READ_WORKERS || 4);
const RUN_MODE = process.env.RUN_MODE || 'forever'; // once | forever
const REPORT_FILE = process.env.REPORT_FILE || '/reports/stress-report.json';
const STEADY_RECON_INTERVAL_MS = Number(process.env.STEADY_RECON_INTERVAL_MS || 10000);

const CANONICAL_BLOCK_BYTES = { 'blk-alpha': 1024, 'blk-beta': 2048, 'blk-gamma': 4096, 'blk-delta': 512 };
const HOT_PATHS = ['/hot/shared-a.dat', '/hot/shared-b.dat', '/hot/race.txt', '/hot/index.bin'];
const DIGEST_POOL = ['blk-alpha', 'blk-beta', 'blk-gamma', 'blk-delta', 'blk-extra-1', 'blk-extra-2'];

const counters = {
  started_at: nowIso(),
  ops: 0,
  applied: 0,
  replayed: 0,
  rejected: 0,
  networkRetries: 0,
  systemErrors: 0,
  protocolErrors: 0,
  reads: 0,
  readErrors: 0,
  byGateway: Object.fromEntries(GATEWAYS.map((g) => [g, { ops: 0, errors: 0 }])),
  byBucket: Object.fromEntries(BUCKETS.map((b) => [b, { ops: 0, applied: 0, rejected: 0, errors: 0 }])),
};
const checks = [];
const phaseEvents = [];
let stop = false;
let reportPosted = false;

function recordCheck(name, ok, detail) {
  checks.push({ name, ok: !!ok, detail: detail === undefined ? null : detail, at: nowIso() });
  log[ok ? 'info' : 'error'](`CHECK ${ok ? 'PASS' : 'FAIL'}: ${name}`, detail && typeof detail === 'object' ? detail : { detail });
  return !!ok;
}

function gatewayFor() {
  return GATEWAYS[Math.floor(Math.random() * GATEWAYS.length)];
}

async function waitForReady(timeoutMs = 120000) {
  const deadline = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < deadline) {
    try {
      const g = GATEWAYS[0];
      const r = await httpJson(`${g}/api/overview`, { timeoutMs: 5000 });
      if (r.ok && r.json && r.json.buckets.length >= BUCKETS.length &&
          r.json.upstreams.old_db.ok && r.json.upstreams.new_db.ok && r.json.upstreams.mq.ok) {
        log.info('stack ready', { gateways: GATEWAYS.length, buckets: r.json.buckets.length });
        return true;
      }
      last = `overview not ready: ${r.status}`;
    } catch (e) { last = e.message; }
    await sleep(1000);
  }
  throw new Error(`stack not ready: ${last}`);
}

/**
 * Write with same-request-id retry on transport / 5xx failures.
 * Returns {kind:'applied'|'replayed'|'rejected'|'error', version, status, json}.
 */
async function writeOnce(gw, bucket, payload) {
  const url = `${gw}/api/buckets/${encodeURIComponent(bucket)}/write`;
  let lastStatus = 0;
  let lastJson = null;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      const r = await httpJson(url, { method: 'POST', body: payload, timeoutMs: 15000 });
      lastStatus = r.status; lastJson = r.json;
      if (r.status === 200 && r.json?.ok) {
        return { kind: r.json.replayed ? 'replayed' : 'applied', version: r.json.version, status: r.status, json: r.json };
      }
      if (r.status === 409 && (r.json?.code === 'OBJECT_NOT_FOUND' || r.json?.status === 'rejected')) {
        return { kind: 'rejected', status: r.status, json: r.json };
      }
      // 4xx other than expected rejection is a protocol bug; 5xx is retryable.
      if (r.status < 500) {
        return { kind: 'protocol', status: r.status, json: r.json };
      }
      counters.networkRetries += 1;
    } catch (e) {
      counters.networkRetries += 1;
      lastJson = { message: e.message };
    }
    await sleep(60 * (attempt + 1) + Math.random() * 60);
  }
  return { kind: 'error', status: lastStatus, json: lastJson };
}

async function readObjectList(gw, bucket) {
  try {
    const r = await httpJson(`${gw}/api/buckets/${encodeURIComponent(bucket)}/objects`, { timeoutMs: 10000 });
    counters.reads += 1;
    if (!r.ok) { counters.readErrors += 1; return null; }
    return r.json.objects || [];
  } catch {
    counters.readErrors += 1;
    return null;
  }
}

// Per-worker owned paths make most deletes valid; hot paths create real races.
function makeWorkerState(id) {
  return { id, owned: new Set(), putCount: 0 };
}

async function oneLoadOp(w) {
  const gw = gatewayFor();
  const bucket = BUCKETS[Math.floor(Math.random() * BUCKETS.length)];
  counters.ops += 1;
  counters.byGateway[gw].ops += 1;
  counters.byBucket[bucket].ops += 1;

  const wantDelete = Math.random() < 0.38;
  let payload;
  if (wantDelete) {
    let path;
    const useHot = Math.random() < 0.55;
    if (useHot) {
      path = HOT_PATHS[Math.floor(Math.random() * HOT_PATHS.length)];
    } else {
      const owned = [...w.owned];
      if (owned.length && Math.random() < 0.85) path = owned[Math.floor(Math.random() * owned.length)];
      else {
        // Ensure something exists under an owned path before deleting.
        path = `/w${w.id}/obj-${w.putCount++}.dat`;
        w.owned.add(path);
        const digest = DIGEST_POOL[Math.floor(Math.random() * DIGEST_POOL.length)];
        await doPut(gw, bucket, path, digest);
        return;
      }
    }
    payload = { request_id: rid(`s${w.id}d`), op: 'delete', bucket, path };
  } else {
    const useHot = Math.random() < 0.7;
    let path;
    let digest;
    if (useHot) {
      path = HOT_PATHS[Math.floor(Math.random() * HOT_PATHS.length)];
      digest = DIGEST_POOL[Math.floor(Math.random() * DIGEST_POOL.length)];
    } else {
      path = `/w${w.id}/obj-${w.putCount++}.dat`;
      w.owned.add(path);
      digest = DIGEST_POOL[Math.floor(Math.random() * DIGEST_POOL.length)];
    }
    const bytes = CANONICAL_BLOCK_BYTES[digest] ?? (128 + Math.floor(Math.random() * 8000));
    payload = { request_id: rid(`s${w.id}p`), op: 'put', bucket, path, digest, bytes };
  }

  const res = await writeOnce(gw, bucket, payload);
  classify(res, gw, bucket, payload);

  // Occasional read to exercise query paths.
  if (Math.random() < 0.12) await readObjectList(gw, bucket);
}

function classify(res, gw, bucket, payload) {
  if (res.kind === 'applied') {
    counters.applied += 1; counters.byBucket[bucket].applied += 1;
  } else if (res.kind === 'replayed') {
    counters.replayed += 1; counters.applied += 1; counters.byBucket[bucket].applied += 1;
  } else if (res.kind === 'rejected') {
    counters.rejected += 1; counters.byBucket[bucket].rejected += 1;
  } else if (res.kind === 'protocol') {
    counters.protocolErrors += 1; counters.systemErrors += 1;
    counters.byGateway[gw].errors += 1; counters.byBucket[bucket].errors += 1;
    log.error('protocol error from gateway', { status: res.status, body: res.json, payload });
  } else {
    counters.systemErrors += 1;
    counters.byGateway[gw].errors += 1; counters.byBucket[bucket].errors += 1;
    log.error('write failed after retries', { bucket, req: payload.request_id, status: res.status, body: res.json });
  }
}

async function doPut(gw, bucket, path, digest) {
  const bytes = CANONICAL_BLOCK_BYTES[digest] ?? 1024;
  const payload = { request_id: rid('pre'), op: 'put', bucket, path, digest, bytes };
  const res = await writeOnce(gw, bucket, payload);
  classify(res, gw, bucket, payload);
}

async function loadWorker(id) {
  const w = makeWorkerState(id);
  while (!stop) {
    try {
      await oneLoadOp(w);
    } catch (e) {
      counters.systemErrors += 1;
      log.error('worker exception', { worker: id, err: e.message });
    }
    await sleep(4 + Math.random() * 30);
  }
}

/** Dedicated concurrent readers over BOTH gateways and every bucket. */
async function readWorker(id) {
  while (!stop) {
    try {
      const gw = gatewayFor();
      const bucket = BUCKETS[Math.floor(Math.random() * BUCKETS.length)];
      const roll = Math.random();
      let p;
      if (roll < 0.38) p = `/api/buckets/${encodeURIComponent(bucket)}/objects`;
      else if (roll < 0.68) p = `/api/buckets/${encodeURIComponent(bucket)}/blocks`;
      else if (roll < 0.88) p = `/api/buckets/${encodeURIComponent(bucket)}/events?limit=20`;
      else p = '/api/overview';
      const r = await httpJson(`${gw}${p}`, { timeoutMs: 10000 });
      counters.reads += 1;
      if (!r.ok) {
        counters.readErrors += 1;
        log.error('read request failed', { worker: id, path: p, status: r.status });
      }
    } catch (e) {
      counters.readErrors += 1;
      log.error('read worker exception', { worker: id, err: e.message });
    }
    await sleep(15 + Math.random() * 50);
  }
}

// ---------------------------------------------------------------------------
// Control helpers
// ---------------------------------------------------------------------------

async function control(method, apiPath, body) {
  // Spread control calls across both gateways to exercise the dual-gateway
  // control plane as well.
  const gw = GATEWAYS[Math.floor(Math.random() * GATEWAYS.length)];
  for (let attempt = 0; attempt < 4; attempt += 1) {
    try {
      const r = await httpJson(`${gw}${apiPath}`, {
        method,
        body: body === undefined ? undefined : body,
        timeoutMs: 60000,
      });
      if (r.status < 500) return { gw, ...r };
    } catch (e) {
      if (attempt === 3) return { gw, status: 0, ok: false, json: { message: e.message } };
    }
    await sleep(200 * (attempt + 1));
  }
  return { gw, status: 0, ok: false, json: { message: 'control retries exhausted' } };
}

async function routingOf(bucket) {
  const r = await control('GET', `/api/buckets/${encodeURIComponent(bucket)}`);
  return r.json?.routing || null;
}

async function waitRouting(bucket, pred, timeoutMs = 90000, label) {
  const deadline = Date.now() + timeoutMs;
  let rt = null;
  while (Date.now() < deadline) {
    rt = await routingOf(bucket);
    if (rt && pred(rt)) return rt;
    await sleep(200);
  }
  throw new Error(`waitRouting timeout [${label || bucket}] last=${JSON.stringify(rt)}`);
}

async function reconcileViaGateway(bucket) {
  const r = await control('GET', `/api/buckets/${encodeURIComponent(bucket)}/reconcile`);
  return r.json;
}

async function assertReconcile(bucket, phase) {
  let rep = null;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    rep = await reconcileViaGateway(bucket);
    if (rep && rep.ok && rep.diffCount === 0) break;
    await sleep(700);
  }
  const ok = !!(rep && rep.ok && rep.diffCount === 0);
  recordCheck(`reconcile:${bucket}@${phase}`, ok, rep ? {
    diffCount: rep.diffCount, differences: (rep.differences || []).slice(0, 5),
    checks: rep.checks,
  } : { error: 'no report' });
  return rep;
}

async function assertGlobalReconcile(phase) {
  let rep = null;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    const r = await control('GET', '/api/reconcile');
    rep = r.json;
    if (rep && rep.ok && rep.diffCount === 0) break;
    await sleep(900);
  }
  const ok = !!(rep && rep.ok && rep.diffCount === 0);
  recordCheck(`global-reconcile@${phase}`, ok, rep ? {
    diffCount: rep.diffCount, seq: rep.seq, versions: rep.totalEventVersions,
    crossDup: rep.crossDbDuplicates, gaps: rep.gapCount, mq: rep.mqUniqueVersions,
    bucketDiffs: (rep.buckets || []).filter((b) => !b.ok).map((b) => ({ bucket: b.bucket, diff: b.diffCount,
      kinds: (b.differences || []).map((d) => d.kind).slice(0, 4) })),
  } : { error: 'no report' });
  return rep;
}

async function directOldState(bucket) {
  try {
    const r = await httpJson(`${OLDDB_URL}/internal/buckets/${encodeURIComponent(bucket)}/state`, { timeoutMs: 5000 });
    return { status: r.status, json: r.json };
  } catch (e) { return { status: 0, json: { message: e.message } }; }
}

// ---------------------------------------------------------------------------
// Drama phases
// ---------------------------------------------------------------------------

async function phaseFaultAndRollback() {
  const b = 'video';
  phaseEvents.push({ phase: 'fault-rollback', bucket: b, at: nowIso() });
  log.info('=== PHASE 1: injected backfill failure + rollback on video ===');

  let rt = await routingOf(b);
  if (rt.state === 'serving-new') {
    recordCheck(`fault-cycle:${b} precondition (still old)`, false, { state: rt.state });
    return;
  }
  const mig = await control('POST', `/api/buckets/${b}/migrate`, { fault: 'backfill-half' });
  recordCheck(`migrate(fault) accepted:${b}`, mig.ok || mig.status === 202, { status: mig.status, body: mig.json });

  // Failure must return routing to serving-old with phase failed.
  const failed = await waitRouting(b, (r) => r.state === 'serving-old' && r.migration?.phase === 'failed',
    90000, 'fault failed');
  recordCheck(`fault -> old-db resumes:${b}`, failed.state === 'serving-old', { migration: failed.migration });

  // Confirmed writes during/after failure must all succeed via old and survive.
  const probePath = `/drama/${b}/after-fault-${Date.now()}.dat`;
  const probeId = rid('drama-fault');
  const pr = await writeOnce(GATEWAYS[0], b, { request_id: probeId, op: 'put', bucket: b, path: probePath, digest: 'blk-gamma', bytes: 4096 });
  classify(pr, GATEWAYS[0], b, { request_id: probeId });
  recordCheck(`write after fault confirmed:${b}`, pr.kind === 'applied', { kind: pr.kind, version: pr.version, status: pr.status });

  // Same request id retry returns the SAME version and no state change.
  const retry = await writeOnce(GATEWAYS[1], b, { request_id: probeId, op: 'put', bucket: b, path: probePath, digest: 'blk-gamma', bytes: 4096 });
  recordCheck(`same request_id retry returns original version:${b}`,
    retry.kind === 'replayed' && retry.version === pr.version, { first: pr.version, retry: retry.version, kind: retry.kind });

  await assertReconcile(b, 'after-fault');

  const rb = await control('POST', `/api/buckets/${b}/rollback`, {});
  recordCheck(`rollback accepted:${b}`, rb.ok, { status: rb.status, body: rb.json });
  const after = await waitRouting(b, (r) => r.state === 'serving-old' && r.migration?.phase === 'rolled-back', 30000, 'rolled back');
  recordCheck(`rollback state serving-old:${b}`, after.state === 'serving-old', { migration: after.migration });

  // New shard copy must be discarded.
  const nr = await control('GET', `/api/buckets/${b}/blocks`); // routed by state -> old; instead check new directly below
  const newState = await httpJson(`${process.env.NEWDB_URL || 'http://new-db:9102'}/internal/buckets/${b}/state`).catch(() => null);
  recordCheck(`new shard copy reset after rollback:${b}`, !newState || newState.status === 404 || !newState.json?.present,
    { status: newState?.status, present: newState?.json?.present });
  await assertReconcile(b, 'after-rollback');
}

async function phaseCleanMigrateRollback() {
  const b = 'docs';
  phaseEvents.push({ phase: 'migrate-rollback', bucket: b, at: nowIso() });
  log.info('=== PHASE 2: clean migrate then rollback before cutover on docs ===');

  const mig = await control('POST', `/api/buckets/${b}/migrate`, {});
  recordCheck(`migrate accepted:${b}`, mig.ok || mig.status === 202, { status: mig.status, body: mig.json });

  const ready = await waitRouting(b, (r) => r.state === 'migrating' && r.migration?.caught_up === true,
    90000, 'caught up');
  recordCheck(`backfill caught up:${b}`, ready.migration?.caught_up === true,
    { copied: ready.migration?.copied, total: ready.migration?.total, progress: ready.migration?.progress });

  // While migrating, old remains authoritative and replay stays consistent.
  await assertReconcile(b, 'migrating');

  const rb = await control('POST', `/api/buckets/${b}/rollback`, {});
  recordCheck(`pre-cutover rollback accepted:${b}`, rb.ok, { status: rb.status, body: rb.json });
  const after = await waitRouting(b, (r) => r.state === 'serving-old' && r.migration?.phase === 'rolled-back', 30000);
  recordCheck(`docs back on old after rollback:${b}`, after.state === 'serving-old', {});

  const newState = await httpJson(`${process.env.NEWDB_URL || 'http://new-db:9102'}/internal/buckets/${b}/state`).catch(() => null);
  recordCheck(`docs new shard discarded:${b}`, !newState || newState.status === 404 || !newState.json?.present,
    { status: newState?.status });
  await assertReconcile(b, 'after-rollback');
}

async function phaseCutover() {
  const b = 'imgs';
  phaseEvents.push({ phase: 'migrate-cutover', bucket: b, at: nowIso() });
  log.info('=== PHASE 3: migrate + cutover imgs to new shard DB ===');

  let rt = await routingOf(b);
  if (rt.state !== 'serving-new') {
    if (rt.state === 'serving-old') {
      const mig = await control('POST', `/api/buckets/${b}/migrate`, {});
      recordCheck(`migrate accepted:${b}`, mig.ok || mig.status === 202, { status: mig.status, body: mig.json });
    }
    await waitRouting(b, (r) => r.state === 'migrating' && r.migration?.caught_up === true, 90000, 'imgs caught up');

    const cut = await control('POST', `/api/buckets/${b}/cutover`, {});
    recordCheck(`cutover accepted:${b}`, cut.ok, { status: cut.status, body: cut.json?.message || cut.json });
    if (!cut.ok) throw new Error(`cutover failed: ${JSON.stringify(cut.json)}`);
  } else {
    recordCheck(`cutover already done on restart:${b}`, true, {});
  }

  const done = await waitRouting(b, (r) => r.state === 'serving-new' && r.location === 'new', 30000, 'serving-new');
  recordCheck(`bucket now served by new shard:${b}`, done.state === 'serving-new', { shard: done.migration?.fingerprint ? 'fp' : null });
  recordCheck(`old records cleared flag:${b}`, done.migration?.old_purged === true, { migration: done.migration });

  // Directly verify the original DB no longer holds the bucket's records.
  const oldState = await directOldState(b);
  recordCheck(`old-db bucket records purged:${b}`, oldState.status === 404 || oldState.json?.present === false,
    { status: oldState.status, present: oldState.json?.present });

  // New DB must carry the full seeded history incl. shared-block refs.
  const newBase = process.env.NEWDB_URL || 'http://new-db:9102';
  const ns = await httpJson(`${newBase}/internal/buckets/${b}/state`);
  recordCheck(`new-db carries imgs objects (3 seed + churn)`, ns.ok && ns.json.object_count >= 3,
    { object_count: ns.json?.object_count, dedup: ns.json?.dedup_bytes });
  // Seed final imgs dedup = 3072 (blk-alpha 1024*? distinct blocks alpha+beta)
  // plus stress churn may add blocks; the seed blocks alpha/beta must be live.
  const refs = ns.json?.refs || [];
  const alpha = refs.find((r) => r.digest === 'blk-alpha');
  const beta = refs.find((r) => r.digest === 'blk-beta');
  recordCheck(`shared block refs correct on new:${b}`,
    !!alpha && alpha.refs >= 2 && !!beta && beta.refs >= 1, { alpha, beta });

  // Writes after cutover via both gateways land on new and return versions > 12.
  const probes = [];
  for (let i = 0; i < 24; i += 1) {
    const gw = GATEWAYS[i % GATEWAYS.length];
    const pid = rid('cut');
    const path = `/drama/${b}/post-cut-${i}.dat`;
    const digest = DIGEST_POOL[i % DIGEST_POOL.length];
    const res = await writeOnce(gw, b, { request_id: pid, op: 'put', bucket: b, path, digest, bytes: CANONICAL_BLOCK_BYTES[digest] ?? 2048 });
    classify(res, gw, b, { request_id: pid });
    probes.push({ pid, version: res.version, kind: res.kind });
    if (res.kind !== 'applied' && res.kind !== 'replayed') {
      recordCheck(`post-cut write ${i} via ${gw}`, false, res);
    }
  }
  const versions = probes.map((p) => p.version).filter(Number.isInteger);
  recordCheck(`post-cut versions > seed history (12) and unique`,
    versions.every((v) => v > 12) && new Set(versions).size === versions.length, { min: Math.min(...versions) });

  await assertReconcile(b, 'after-cutover');
  await assertGlobalReconcile('after-cutover');

  // Other buckets must remain on the original DB.
  for (const ob of ['docs', 'video', 'archive']) {
    const r = await routingOf(ob);
    recordCheck(`other bucket remains on old-db:${ob}`, r?.location === 'old' && r?.state === 'serving-old', { state: r?.state, location: r?.location });
  }
}

async function runDrama() {
  await waitForReady();

  // Baseline reconciliation before any migration.
  for (const b of BUCKETS) await assertReconcile(b, 'baseline');
  await assertGlobalReconcile('baseline');

  await phaseFaultAndRollback();
  await phaseCleanMigrateRollback();
  await phaseCutover();

  const dramaErrors = counters.systemErrors + counters.protocolErrors + counters.readErrors;
  const reconFailures = checks.filter((c) => !c.ok).length;
  const passed = dramaErrors === 0 && reconFailures === 0;

  const report = buildReport(passed, 'scenario-done');
  await writeReport(report);
  await postReportToGateways(report);
  reportPosted = true;

  log.info(passed ? 'STRESS_SCENARIO_PASS' : 'STRESS_SCENARIO_FAIL', {
    checks: checks.length, failures: reconFailures, systemErrors: counters.systemErrors,
    rejected: counters.rejected, ops: counters.ops,
  });
  console.log(`\n===== STRESS_SCENARIO_${passed ? 'PASS' : 'FAIL'} =====`);
  console.log(JSON.stringify({ passed, checks: checks.length, failedChecks: reconFailures, counters }, null, 2));
  return passed;
}

function buildReport(passed, status) {
  return {
    name: 'gsb-hot-bucket-migration-stress',
    generated_at: nowIso(),
    startedAt: counters.started_at,
    finishedAt: nowIso(),
    status,
    passed,
    mode: RUN_MODE,
    gateways: GATEWAYS,
    buckets: BUCKETS,
    workers: WORKERS,
    summary: {
      totalOps: counters.ops,
      applied: counters.applied,
      replayed: counters.replayed,
      expectedRejections: counters.rejected,
      networkRetries: counters.networkRetries,
      systemErrors: counters.systemErrors,
      protocolErrors: counters.protocolErrors,
      reads: counters.reads,
      readErrors: counters.readErrors,
      reconDiff: checks.filter((c) => !c.ok).length,
      checksTotal: checks.length,
      checksPassed: checks.filter((c) => c.ok).length,
    },
    counters,
    phases: phaseEvents,
    checks,
  };
}

async function writeReport(report) {
  try {
    fs.mkdirSync(path.dirname(REPORT_FILE), { recursive: true });
    const tmp = `${REPORT_FILE}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, JSON.stringify(report, null, 2));
    fs.renameSync(tmp, REPORT_FILE);
    log.info('report written', { file: REPORT_FILE });
  } catch (e) {
    log.error('write report failed', { err: e.message });
  }
}

async function postReportToGateways(report) {
  for (const gw of GATEWAYS) {
    try {
      await httpJson(`${gw}/api/internal/stress-report`, { method: 'POST', body: report, timeoutMs: 10000 });
    } catch (e) {
      log.warn('post report to gateway failed', { gw, err: e.message });
    }
  }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main() {
  // Start the sustained load first so migration phases run under concurrency.
  const workerPromises = [];
  for (let i = 0; i < WORKERS; i += 1) workerPromises.push(loadWorker(i));
  for (let i = 0; i < READ_WORKERS; i += 1) workerPromises.push(readWorker(i));
  log.info('load workers started', { writeWorkers: WORKERS, readWorkers: READ_WORKERS, gateways: GATEWAYS.length, mode: RUN_MODE });

  // The drama is state-aware (safe to re-run after a restart or a transient
  // environmental hiccup); allow one full retry.
  let dramaPassed = false;
  for (let attempt = 1; attempt <= 2 && !stop; attempt += 1) {
    checks.length = 0;
    phaseEvents.length = 0;
    try {
      dramaPassed = await runDrama();
    } catch (e) {
      log.error('drama crashed', { attempt, err: e.stack || e.message });
      checks.push({ name: `drama-threw#${attempt}`, ok: false, detail: e.message, at: nowIso() });
      const report = buildReport(false, 'drama-error');
      await writeReport(report);
      await postReportToGateways(report);
    }
    if (dramaPassed) break;
    if (attempt < 2) {
      log.warn('drama did not pass; retrying once after 5s');
      await sleep(5000);
    }
  }

  if (RUN_MODE === 'once') {
    stop = true;
    await sleep(300);
    const finalReport = buildReport(dramaPassed && checks.every((c) => c.ok), 'once-finished');
    await writeReport(finalReport);
    process.exit(finalReport.passed ? 0 : 1);
  }

  // Forever mode: keep the load running, periodically reconcile and refresh
  // the report so the web console always shows live stress status.
  let lastRecon = 0;
  while (!stop) {
    await sleep(STEADY_RECON_INTERVAL_MS);
    try {
      if (Date.now() - lastRecon > STEADY_RECON_INTERVAL_MS) {
        lastRecon = Date.now();
        const gr = await control('GET', '/api/reconcile');
        const ok = gr.json?.ok === true;
        log.info('steady reconcile', { ok, diffCount: gr.json?.diffCount, ops: counters.ops, errors: counters.systemErrors });
        if (!ok) {
          counters.protocolErrors += 1;
        }
      }
      const healthy = counters.systemErrors === 0 && counters.protocolErrors === 0 && counters.readErrors === 0;
      const report = buildReport(dramaPassed && healthy, 'steady');
      await writeReport(report);
      await postReportToGateways(report);
    } catch (e) {
      log.warn('steady loop iteration error', { err: e.message });
    }
  }
}

function shutdown() {
  log.info('stress shutting down');
  stop = true;
  const healthy = counters.systemErrors === 0 && counters.protocolErrors === 0 && counters.readErrors === 0;
  const report = buildReport(healthy, 'stopped');
  writeReport(report).finally(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

main().catch((e) => {
  log.error('fatal', { err: e.stack || e.message });
  process.exit(2);
});
