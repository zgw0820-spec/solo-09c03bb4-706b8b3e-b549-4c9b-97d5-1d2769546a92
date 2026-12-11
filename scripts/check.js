#!/usr/bin/env node
'use strict';
/*
 * Independent end-to-end contract checker for a running stack.
 * Usage: node scripts/check.js [gatewayBaseUrl]
 * Default: http://127.0.0.1:8081
 * Exits 0 only if every assertion passes.
 */
const BASE = process.argv[2] || process.env.CHECK_BASE || 'http://127.0.0.1:8081';
const GW2 = process.env.CHECK_GW2 || BASE.replace('8081', '8082');

let failures = 0;
function assert(name, cond, detail) {
  if (cond) { console.log(`  PASS  ${name}`); }
  else { failures += 1; console.error(`  FAIL  ${name}`, detail ?? ''); }
}
async function req(method, p, body, base = BASE) {
  const r = await fetch(base + p, {
    method,
    headers: body ? { 'content-type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  let json = null;
  try { json = await r.json(); } catch {}
  return { status: r.status, ok: r.ok, json };
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, label, ms = 60000) {
  const t0 = Date.now();
  let last;
  while (Date.now() - t0 < ms) {
    try { const v = await fn(); if (v) return v; } catch (e) { last = e; }
    await sleep(300);
  }
  throw new Error(`timeout waiting for ${label}: ${last?.message || ''}`);
}

async function main() {
  console.log(`checking ${BASE} (peer ${GW2})`);

  await waitFor(async () => (await req('GET', '/health')).ok, 'gateway health');

  const ov = await req('GET', '/api/overview');
  assert('overview 200', ov.ok, ov.status);
  const byName = Object.fromEntries(ov.json.buckets.map((b) => [b.bucket, b]));
  assert('four seeded buckets present', ['imgs', 'docs', 'video', 'archive'].every((b) => byName[b]),
    ov.json.buckets.map((b) => b.bucket));
  const imgs = byName.imgs;
  assert('seed imgs object count = 3', imgs.objects === 3, imgs);
  assert('seed imgs dedup bytes = 3072 (alpha 1024 + beta 2048)', imgs.dedup_bytes === 3072, imgs.dedup_bytes);
  const docs = byName.docs;
  assert('seed docs dedup bytes = 2560 (beta 2048 + delta 512)', docs.dedup_bytes === 2560, docs.dedup_bytes);
  assert('all seeded buckets start on old-db', ['imgs', 'docs', 'video', 'archive'].every((b) => byName[b].location === 'old'));
  assert('upstreams healthy', ov.json.upstreams.old_db.ok && ov.json.upstreams.new_db.ok && ov.json.upstreams.mq.ok,
    ov.json.upstreams);

  // Write + same-request retry through the PEER gateway.
  const bid = `check-${Date.now().toString(36)}`;
  const rid1 = `check-req-${Date.now()}`;
  const w1 = await req('POST', `/api/buckets/${bid}/write`, {
    request_id: rid1, op: 'put', path: '/a/x.bin', digest: 'blk-check-shared', bytes: 777,
  });
  assert('first put assigned a version > 12', w1.ok && Number.isInteger(w1.json.version) && w1.json.version > 12, w1.json);
  const v1 = w1.json.version;
  const w2 = await req('POST', `/api/buckets/${bid}/write`, {
    request_id: rid1, op: 'put', path: '/a/x.bin', digest: 'blk-check-shared', bytes: 777,
  }, GW2);
  assert('same request id via peer returns same version + replay flag',
    w2.ok && w2.json.version === v1 && w2.json.replayed === true, w2.json);

  // Shared block within bucket: second object same digest -> refs 2, dedup 777.
  await req('POST', `/api/buckets/${bid}/write`, {
    request_id: `check-${Date.now()}-2`, op: 'put', path: '/a/y.bin', digest: 'blk-check-shared', bytes: 777,
  });
  const st = await req('GET', `/api/buckets/${bid}/blocks`);
  const blk = st.json.blocks.find((b) => b.digest === 'blk-check-shared');
  assert('same-bucket shared block refcount = 2', blk && blk.refs === 2, st.json.blocks);
  assert('dedup bytes counts block once = 777', st.json.dedup_bytes === 777, st.json);

  // Delete missing is rejected, no version.
  const beforeSeq = (await req('GET', '/api/overview')).json.upstreams.old_db.seq;
  const dm = await req('POST', `/api/buckets/${bid}/write`, {
    request_id: `check-del-missing-${Date.now()}`, op: 'delete', path: '/no/such/path',
  });
  assert('delete missing -> 409 OBJECT_NOT_FOUND', dm.status === 409 && dm.json.code === 'OBJECT_NOT_FOUND', dm.status);
  const afterSeq = (await req('GET', '/api/overview')).json.upstreams.old_db.seq;
  assert('rejection allocates no version', afterSeq === beforeSeq, { beforeSeq, afterSeq });

  // Delete one shared object -> ref drops to 1, dedup still 777.
  const d1 = await req('POST', `/api/buckets/${bid}/write`, {
    request_id: `check-del-${Date.now()}`, op: 'delete', path: '/a/y.bin',
  });
  assert('delete existing ok', d1.ok && Number.isInteger(d1.json.version), d1.json);
  const st2 = await req('GET', `/api/buckets/${bid}/blocks`);
  const blk2 = st2.json.blocks.find((b) => b.digest === 'blk-check-shared');
  assert('refcount decrements to 1 after delete', blk2 && blk2.refs === 1, st2.json.blocks);

  // Reconcile the check bucket (old side).
  const rc = await req('GET', `/api/buckets/${bid}/reconcile`);
  assert('replay reconcile clean on old', rc.json.ok && rc.json.diffCount === 0, rc.json.differences);

  // Migration + rollback cycle on a second check bucket.
  const rb = `check-rb-${Date.now().toString(36)}`;
  await req('POST', `/api/buckets/${rb}/write`, { request_id: `rb-1-${Date.now()}`, op: 'put', path: '/p.bin', digest: 'blk-rb', bytes: 100 });
  const mig = await req('POST', `/api/buckets/${rb}/migrate`, {});
  assert('migrate starts 202', mig.status === 202, mig.status);
  await waitFor(async () => {
    const d = await req('GET', `/api/buckets/${rb}`);
    return d.json.routing.migration?.caught_up === true;
  }, 'rollback bucket catch-up');
  const rbo = await req('POST', `/api/buckets/${rb}/rollback`, {});
  assert('rollback ok', rbo.ok, rbo.json);
  await waitFor(async () => {
    const d = await req('GET', `/api/buckets/${rb}`);
    return d.json.routing.state === 'serving-old';
  }, 'rollback state');
  const rcRb = await req('GET', `/api/buckets/${rb}/reconcile`);
  assert('rollback bucket reconcile clean', rcRb.json.ok, rcRb.json.differences);

  // Full cutover on the first check bucket.
  const mig2 = await req('POST', `/api/buckets/${bid}/migrate`, {});
  assert('migrate check bucket starts', mig2.status === 202, mig2.status);
  await waitFor(async () => {
    const d = await req('GET', `/api/buckets/${bid}`);
    return d.json.routing.migration?.caught_up === true;
  }, 'check bucket catch-up');
  const cut = await req('POST', `/api/buckets/${bid}/cutover`, {});
  assert('cutover ok and old purged', cut.ok && cut.json.old_purged === true, cut.json);
  await waitFor(async () => {
    const o = await req('GET', '/api/overview');
    const b = o.json.buckets.find((x) => x.bucket === bid);
    return b && b.location === 'new' && b.old_cleared === true;
  }, 'overview shows new + cleared');
  const post = await req('POST', `/api/buckets/${bid}/write`, {
    request_id: `check-postcut-${Date.now()}`, op: 'put', path: '/after.bin', digest: 'blk-after', bytes: 42,
  }, GW2);
  assert('post-cut write via peer gateway ok with fresh global version',
    post.ok && post.json.version > v1 && post.json.location === 'new', post.json);
  const rcCut = await req('GET', `/api/buckets/${bid}/reconcile`);
  assert('cutover bucket replay + MQ reconcile clean', rcCut.json.ok && rcCut.json.diffCount === 0, rcCut.json.differences);

  const gr = await req('GET', '/api/reconcile');
  assert('global reconcile clean (unique contiguous versions, MQ parity)', gr.json.ok && gr.json.diffCount === 0,
    { diffCount: gr.json.diffCount, cross: gr.json.crossDbDuplicates, gaps: gr.json.gapCount,
      badBuckets: (gr.json.buckets || []).filter((b) => !b.ok).map((b) => b.bucket) });

  const mq = await req('GET', '/api/mq/stats');
  assert('MQ dedup report available', mq.ok && mq.json.uniqueVersions > 0, mq.json);

  // ---- Ops observability: five processes with PID / latency histograms ----
  const procs = await req('GET', '/api/processes');
  assert('topology lists exactly five processes', procs.ok && Array.isArray(procs.json.processes) && procs.json.processes.length === 5,
    procs.json?.processes?.map((p) => p.role));
  const expectedRoles = ['gateway-a', 'gateway-b', 'old-db', 'new-db', 'mq'];
  assert('five roles present (dual GW + old/new DB + MQ)',
    expectedRoles.every((r) => procs.json.processes.some((p) => p.role === r)),
    procs.json.processes.map((p) => p.role));
  assert('all five processes alive with PID + host identity + histograms',
    procs.json.processes.every((p) => p.alive && Number.isInteger(p.pid) && p.pid > 0 && p.hostname &&
      p.info?.hist?.persist && p.info?.hist?.health && p.info?.hist?.alloc),
    procs.json.processes.map((p) => ({ role: p.role, alive: p.alive, pid: p.pid, host: p.hostname })));
  const optGet = await req('GET', '/api/optimization');
  assert('optimization status endpoint reports a mode and thresholds',
    optGet.ok && ['baseline', 'optimized'].includes(optGet.json.mode) && optGet.json.thresholds?.writeReductionPct === 65,
    { mode: optGet.json.mode, thresholds: optGet.json.thresholds });

  // Online switch back to baseline (default): no restart, PIDs stable, convergence.
  const beforePids = Object.fromEntries(procs.json.processes.map((p) => [p.role, `${p.pid}@${p.hostname}`]));
  const reset = await req('POST', '/api/optimization/mode', { mode: 'baseline' });
  assert('switch to baseline accepted with PID stability',
    reset.ok && reset.json.mode === 'baseline' && reset.json.pid_stable === true, reset.json);
  await waitFor(async () => {
    const p = await req('GET', '/api/processes');
    return p.json.processes.every((x) => x.opt_mode === 'baseline');
  }, 'all five processes converge to baseline', 15000);
  const after = await req('GET', '/api/processes');
  const afterPids = Object.fromEntries(after.json.processes.map((p) => [p.role, `${p.pid}@${p.hostname}`]));
  assert('five PIDs unchanged after mode switch', JSON.stringify(beforePids) === JSON.stringify(afterPids), { beforePids, afterPids });

  console.log(failures === 0 ? '\nCHECK_ALL_PASS' : `\nCHECK_FAILED: ${failures} assertion(s)`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => { console.error('check crashed:', e); process.exit(2); });
