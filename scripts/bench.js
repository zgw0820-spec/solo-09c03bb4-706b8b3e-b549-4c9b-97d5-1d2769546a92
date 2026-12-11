#!/usr/bin/env node
'use strict';
/*
 * Same-scale latency benchmark CLI for the GSB hot-bucket optimization.
 *
 * Usage:
 *   node scripts/bench.js [gatewayBaseUrl] [--compare] [--history 4000]
 *                          [--concurrency 64] [--rounds 2] [--json report.json]
 *
 * Default base: http://127.0.0.1:8081 (gateway A; gateway B is its peer).
 *
 *   (no --compare)  Run the 4000-history / 64-way mixed-write benchmark in the
 *                    cluster's CURRENT mode and print stage/query/reconcile
 *                    timings.
 *   --compare        Server-side choreography: baseline measurement -> enable
 *                    optimized (no restart, five PIDs stable) -> optimized
 *                    measurement -> restore baseline -> print the 65% / 70% /
 *                    50ms verdicts. Exits 0 only when every verdict passes.
 *
 * The web console exposes the same engine under /api/benchmark/* with a
 * progress job and an in-page panel.
 */

const BASE = process.argv[2] && !process.argv[2].startsWith('--') ? process.argv[2] : (process.env.CHECK_BASE || 'http://127.0.0.1:8081');
const args = process.argv.slice(2).filter((a) => !a.startsWith('http'));
const has = (name) => args.includes(name);
const numArg = (name, def) => {
  const i = args.indexOf(name);
  if (i >= 0 && args[i + 1]) return Number(args[i + 1]);
  return def;
};
const compare = has('--compare');
const history = numArg('--history', 4000);
const concurrency = numArg('--concurrency', 64);
const rounds = numArg('--rounds', 2);
const jsonOut = (() => { const i = args.indexOf('--json'); return i >= 0 ? args[i + 1] : null; })();

async function post(path, body, timeoutMs = 600000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const r = await fetch(BASE + path, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body || {}),
      signal: ctrl.signal,
    });
    const text = await r.text();
    let json = null;
    try { json = JSON.parse(text); } catch { json = { raw: text }; }
    return { status: r.status, ok: r.ok, json };
  } finally {
    clearTimeout(timer);
  }
}

function ms(x) { return x === null || x === undefined ? '–' : `${Number(x).toFixed(1)}ms`; }
function pctLine(st) {
  if (!st || !st.n) return 'no samples';
  return `n=${st.n} p50=${ms(st.p50_ms)} p95=${ms(st.p95_ms)} p99=${ms(st.p99_ms)} max=${ms(st.max_ms)} avg=${ms(st.avg_ms)}`;
}

function printTarget(t) {
  if (!t) return;
  console.log(`\n  ▸ target=${t.target} bucket=${t.bucket} seedObjects=${t.seed?.object_count ?? '?'} (${t.seed?.from}..${t.seed?.to})`);
  t.rounds.forEach((r, i) => {
    console.log(`    dual-GW round ${i + 1}: wall=${ms(r.wall_ms)} ${pctLine(r.latency)}`);
    console.log(`      applied=${r.applied} replayed=${r.replayed} reject-missing=${r.rejected_missing} errors=${r.errors} statuses=${JSON.stringify(r.statuses)}`);
    console.log(`      stage p95  取号=${ms(r.stage_p95.alloc_ms)} 落盘=${ms(r.stage_p95.persist_ms)} 推队列=${ms(r.stage_p95.mq_ms)}`);
  });
  for (const r of t.db_direct_rounds || []) {
    console.log(`    DB-direct 64-way: wall=${ms(r.wall_ms)} ${pctLine(r.latency)} errors=${r.errors} statuses=${JSON.stringify(r.statuses)}`);
  }
  const q = t.query_under_load || {};
  console.log(`    query p95 under write burst: /health ${ms(q.health?.p95_ms)} (max ${ms(q.health?.max_ms)}, err ${q.health?.errors})` +
    ` | objects ${ms(q.objects?.p95_ms)} (max ${ms(q.objects?.max_ms)}, err ${q.objects?.errors})` +
    ` | blocks ${ms(q.blocks?.p95_ms)} (max ${ms(q.blocks?.max_ms)}, err ${q.blocks?.errors})`);
  const rc = t.reconcile || {};
  console.log(`    reconcile: bucket=${ms(rc.bucket_ms)} ok=${rc.bucket_ok} diff=${rc.bucket_diff}` +
    ` | 8-concurrent wall=${ms(rc.concurrent_8_wall_ms)}` +
    (rc.concurrent_8_latency ? ` [${pctLine(rc.concurrent_8_latency)}]` : '') +
    ` | global=${ms(rc.global_ms)} ok=${rc.global_ok} diff=${rc.global_diff}`);
  const c = t.correctness || {};
  if (c.delete_missing) {
    console.log(`    correctness: delete-missing 409=${c.delete_missing.rejected_409} noVersion=${c.delete_missing.no_version_allocated} (seq ${c.delete_missing.seq_before}->${c.delete_missing.seq_after}) noMq=${c.delete_missing.no_mq_notify}`);
  }
  if (c.same_request_retry) {
    console.log(`    correctness: same-id retry sameVersion=${c.same_request_retry.same_version} replayed=${c.same_request_retry.replayed} v=${c.same_request_retry.first_version}`);
  }
}

function printBench(report, label) {
  console.log(`\n================ ${label} (mode=${report.mode}) ================`);
  console.log(`params: history=${report.params.history} concurrency=${report.params.concurrency} rounds=${report.params.rounds} targets=${report.params.targets.join(',')} duration=${report.duration_s}s`);
  for (const t of Object.values(report.targets || {})) printTarget(t);
  if (report.processes) {
    console.log('\n  five processes:');
    for (const p of report.processes) {
      console.log(`    ${p.role.padEnd(12)} pid=${String(p.pid ?? '–').padStart(6)} alive=${p.alive} mode=${p.opt_mode ?? '–'} ${p.url || ''}`);
    }
  }
}

function printVerdict(v) {
  console.log('\n================ 验收判定 (thresholds) ================');
  const row = (name, value, pass) => console.log(`  ${pass ? 'PASS' : 'FAIL'}  ${name}: ${value}`);
  row('64路双网关混写 原库降≥65%', `${v.write_reduction_old_pct}%`, v.write_reduction_old_pct !== null && v.write_reduction_old_pct >= 65);
  row('64路双网关混写 新库降≥65%', `${v.write_reduction_new_pct}%`, v.write_reduction_new_pct !== null && v.write_reduction_new_pct >= 65);
  row('直连DB桶混写 原库降≥65%', `${v.write_db_reduction_old_pct}%`, v.write_db_reduction_old_pct !== null && v.write_db_reduction_old_pct >= 65);
  row('直连DB桶混写 新库降≥65%', `${v.write_db_reduction_new_pct}%`, v.write_db_reduction_new_pct !== null && v.write_db_reduction_new_pct >= 65);
  row('桶级核对耗时降≥70%', `${v.reconcile_bucket_reduction_pct}%`, v.reconcile_pass_70 && v.reconcile_bucket_reduction_pct !== null && v.reconcile_bucket_reduction_pct >= 70);
  row('全局核对耗时降≥70%', `${v.reconcile_global_reduction_pct}%`, v.reconcile_global_reduction_pct !== null && v.reconcile_global_reduction_pct >= 70);
  row('同网关查询 p95 ≤ 50ms', `max p95=${v.query_p95_max_ms_optimized}ms`, v.query_pass_50ms);
  row('切换/撤回五进程 PID 不变', `stable=${v.pid_stable}`, v.pid_stable);
  row('切换期间在途零报错', `canary=${v.canary_total} writes, errors=${v.canary_errors}`, v.canary_zero_errors);
  row('409/同号重试等正确性', `${v.correctness_ok}`, v.correctness_ok);
  row('两模式核对均为 0 差额', `${v.reconcile_clean}`, v.reconcile_clean);
  console.log(`\n  OVERALL: ${v.all_pass ? 'BENCH_VERDICT_PASS' : 'BENCH_VERDICT_FAIL'}`);
}

async function main() {
  console.log(`GSB same-scale benchmark against ${BASE} (history=${history}, concurrency=${concurrency}, compare=${compare})`);
  if (compare) {
    const r = await post('/api/benchmark/compare', { history, concurrency, rounds: numArg('--rounds', 4) });
    if (!r.ok) {
      console.error('compare failed:', r.status, JSON.stringify(r.json, null, 2));
      process.exit(2);
    }
    const rep = r.json;
    printBench(rep.baseline, 'BASELINE');
    printBench(rep.optimized, 'OPTIMIZED');
    console.log('\nPID before:', JSON.stringify(rep.pid_before));
    console.log('PID after :', JSON.stringify(rep.pid_after));
    console.log('canary:', JSON.stringify({ switch: rep.canary?.switch_to_optimized, rollback: rep.canary?.rollback }, null, 2));
    printVerdict(rep.verdict);
    if (jsonOut) {
      const fs = await import('fs');
      fs.writeFileSync(jsonOut, JSON.stringify(rep, null, 2));
      console.log(`\nreport written to ${jsonOut}`);
    }
    process.exit(rep.verdict.all_pass ? 0 : 1);
  }
  const r = await post('/api/benchmark/run', { history, concurrency, rounds });
  if (!r.ok) {
    console.error('benchmark failed:', r.status, JSON.stringify(r.json, null, 2));
    process.exit(2);
  }
  printBench(r.json, 'BENCHMARK');
  if (jsonOut) {
    const fs = await import('fs');
    fs.writeFileSync(jsonOut, JSON.stringify(r.json, null, 2));
    console.log(`\nreport written to ${jsonOut}`);
  }
}

main().catch((e) => { console.error('bench crashed:', e); process.exit(2); });
