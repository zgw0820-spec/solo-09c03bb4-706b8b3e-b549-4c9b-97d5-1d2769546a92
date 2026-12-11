'use strict';

/*
 * Shared runtime observability + online optimization mode for every GSB
 * process (gateway-a, gateway-b, old-db, new-db, mq).
 *
 * The optimization switch is deliberately RUNTIME-ONLY and defaults to
 * `baseline` in every process: flipping it never restarts a process, so all
 * five PIDs stay stable and in-flight requests keep being served. The
 * gateway control plane fans the mode out to every process and each process
 * also polls the old-db authority for convergence.
 *
 * This module also provides the latency histograms / in-flight gauges that
 * back the five-process observability API and the web console.
 */

const os = require('os');
const { nowIso, sendJson, readJson, httpError } = require('./core');

const MODES = ['baseline', 'optimized'];

const BOOT_EPOCH_MS = Date.now() - Math.round(process.uptime() * 1000);

/**
 * Bounded latency histogram. Keeps a ring of the most recent samples so p95
 * tracks the live tail without unbounded memory growth.
 */
class Histogram {
  constructor(capacity = 1024) {
    this.capacity = capacity;
    this.ring = new Array(capacity);
    this.head = 0;
    this.filled = 0;
    this.count = 0;
    this.sum = 0;
    this.min = Infinity;
    this.max = 0;
  }

  observe(ms) {
    const v = Number(ms);
    if (!Number.isFinite(v) || v < 0) return;
    this.ring[this.head] = v;
    this.head = (this.head + 1) % this.capacity;
    if (this.filled < this.capacity) this.filled += 1;
    this.count += 1;
    this.sum += v;
    if (v < this.min) this.min = v;
    if (v > this.max) this.max = v;
  }

  percentile(q) {
    const n = this.filled;
    if (!n) return 0;
    const samples = this.ring.slice(0, n).sort((a, b) => a - b);
    const idx = Math.min(n - 1, Math.max(0, Math.floor(q * n)));
    return samples[idx];
  }

  snapshot() {
    if (!this.count) {
      return { count: 0, avg_ms: 0, p50_ms: 0, p95_ms: 0, p99_ms: 0, max_ms: 0, min_ms: 0 };
    }
    return {
      count: this.count,
      avg_ms: Number((this.sum / this.count).toFixed(3)),
      p50_ms: Number(this.percentile(0.5).toFixed(3)),
      p95_ms: Number(this.percentile(0.95).toFixed(3)),
      p99_ms: Number(this.percentile(0.99).toFixed(3)),
      max_ms: Number(this.max.toFixed(3)),
      min_ms: Number(this.min.toFixed(3)),
    };
  }
}

/** Route-keyed histogram registry for HTTP request latency. */
class RouteRegistry {
  constructor(capacity = 1024) {
    this.capacity = capacity;
    this.routes = new Map();
  }

  observe(key, ms) {
    let h = this.routes.get(key);
    if (!h) {
      h = new Histogram(this.capacity);
      this.routes.set(key, h);
    }
    h.observe(ms);
  }

  snapshot() {
    const out = {};
    for (const [key, h] of this.routes) out[key] = h.snapshot();
    return out;
  }
}

/** Normalize an HTTP path into a stable metrics route key. */
function routeKey(method, pathname) {
  let p = String(pathname || '/');
  // Strip query (callers usually pass pathname already, but be safe).
  p = p.split('?')[0];
  p = p.replace(/^\/api\/buckets\/[^/]+\/write$/, '/api/buckets/:b/write');
  p = p.replace(/^\/api\/buckets\/[^/]+\/objects$/, '/api/buckets/:b/objects');
  p = p.replace(/^\/api\/buckets\/[^/]+\/blocks$/, '/api/buckets/:b/blocks');
  p = p.replace(/^\/api\/buckets\/[^/]+\/events$/, '/api/buckets/:b/events');
  p = p.replace(/^\/api\/buckets\/[^/]+\/reconcile$/, '/api/buckets/:b/reconcile');
  p = p.replace(/^\/api\/buckets\/[^/]+\/migrate$/, '/api/buckets/:b/migrate');
  p = p.replace(/^\/api\/buckets\/[^/]+\/cutover$/, '/api/buckets/:b/cutover');
  p = p.replace(/^\/api\/buckets\/[^/]+\/rollback$/, '/api/buckets/:b/rollback');
  p = p.replace(/^\/api\/buckets\/[^/]+$/, '/api/buckets/:b');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/apply$/, '/internal/buckets/:b/apply');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/state$/, '/internal/buckets/:b/state');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/objects$/, '/internal/buckets/:b/objects');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/blocks$/, '/internal/buckets/:b/blocks');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/events$/, '/internal/buckets/:b/events');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/idem$/, '/internal/buckets/:b/idem');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/reset$/, '/internal/buckets/:b/reset');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/purge$/, '/internal/buckets/:b/purge');
  p = p.replace(/^\/internal\/buckets\/[^/]+\/inflight$/, '/internal/buckets/:b/inflight');
  p = p.replace(/^\/internal\/shards\/[^/]+\/ingest$/, '/internal/shards/:b/ingest');
  p = p.replace(/^\/internal\/routing\/[^/]+$/, '/internal/routing/:b');
  p = p.replace(/^\/api\/benchmark\/jobs\/[^/]+$/, '/api/benchmark/jobs/:id');
  return `${String(method || 'GET').toUpperCase()} ${p}`;
}

const runtime = {
  role: process.env.SERVICE_ROLE || 'process',
  serviceName: process.env.SERVICE_NAME || process.env.GATEWAY_ID || process.env.SERVICE_ROLE || 'process',
  pid: process.pid,
  ppid: process.ppid,
  hostname: os.hostname(),
  platform: `${process.platform}/${process.arch}`,
  node: process.version,
  bootEpochMs: BOOT_EPOCH_MS,
  started_at: new Date(BOOT_EPOCH_MS).toISOString(),
  optMode: 'baseline',
  modeSource: 'boot-default',
  modeHistory: [],
  _modeListeners: new Set(),
  inflight: 0,
  inflightPeak: 0,
  routes: new RouteRegistry(),
  hist: {
    http: new Histogram(2048),
    health: new Histogram(2048),
    // Write pipeline stages (per effective write, sampled where applicable).
    alloc: new Histogram(2048), // 取号 (version allocation / seq)
    persist: new Histogram(2048), // 落盘 (durable commit fsync wait)
    mqPush: new Histogram(2048), // 推队列 (MQ publish)
    reconcile: new Histogram(512), // 核对 (bucket reconcile)
    globalReconcile: new Histogram(256), // 全局核对
    queryObjects: new Histogram(2048), // 对象查询
    queryBlocks: new Histogram(2048), // 块引用查询
    eventLoopLag: new Histogram(1024), // 事件循环调度延迟（同步阻塞信号）
  },

  uptimeS() {
    return Math.round(process.uptime());
  },

  /** Register a callback invoked after the mode actually changes. */
  onModeChange(fn) {
    this._modeListeners.add(fn);
    return () => this._modeListeners.delete(fn);
  },

  setMode(mode, source = 'control') {
    if (!MODES.includes(mode)) throw httpError(400, 'BAD_MODE', `mode must be one of ${MODES.join(',')}`);
    if (this.optMode === mode) return false;
    const from = this.optMode;
    this.optMode = mode;
    this.modeSource = source;
    this.modeHistory.push({ from, to: mode, source, at: nowIso() });
    if (this.modeHistory.length > 50) this.modeHistory.shift();
    for (const fn of this._modeListeners) {
      try { fn(mode, from, source); } catch { /* listener failure must not break switching */ }
    }
    return true;
  },

  incInflight() {
    this.inflight += 1;
    if (this.inflight > this.inflightPeak) this.inflightPeak = this.inflight;
  },

  decInflight() {
    this.inflight = Math.max(0, this.inflight - 1);
  },

  info() {
    return {
      role: this.role,
      service: this.serviceName,
      pid: this.pid,
      ppid: this.ppid,
      hostname: this.hostname,
      platform: this.platform,
      node: this.node,
      started_at: this.started_at,
      uptime_s: this.uptimeS(),
      opt_mode: this.optMode,
      mode_source: this.modeSource,
      inflight: this.inflight,
      inflight_peak: this.inflightPeak,
      hist: Object.fromEntries(Object.entries(this.hist).map(([k, h]) => [k, h.snapshot()])),
      routes: this.routes.snapshot(),
      ts: nowIso(),
    };
  },
};

/**
 * Wrap an HTTP server request with process-wide in-flight accounting and
 * per-route latency histograms. Call once at the top of the server handler;
 * the metrics are recorded on response finish.
 */
function instrumentRequest(req, res) {
  const start = process.hrtime.bigint();
  runtime.incInflight();
  let recorded = false;
  const finish = () => {
    if (recorded) return;
    recorded = true;
    runtime.decInflight();
    const ms = Number(process.hrtime.bigint() - start) / 1e6;
    const key = routeKey(req.method, new URL(req.url, 'http://localhost').pathname);
    runtime.hist.http.observe(ms);
    runtime.routes.observe(key, ms);
    const pathname = new URL(req.url, 'http://localhost').pathname;
    if (pathname === '/health' || pathname === '/api/health') runtime.hist.health.observe(ms);
    if (/\/objects$/.test(pathname)) runtime.hist.queryObjects.observe(ms);
    if (/\/blocks$/.test(pathname)) runtime.hist.queryBlocks.observe(ms);
  };
  res.on('finish', finish);
  res.on('close', finish);
  return { finish, ms: () => Number(process.hrtime.bigint() - start) / 1e6 };
}

/**
 * Handle the shared internal observability / mode-control routes. Returns
 * true when the request was handled (response sent), false otherwise.
 */
async function handleInternalControl(req, res, pathname) {
  if (pathname === '/internal/info' && req.method === 'GET') {
    sendJson(res, 200, runtime.info());
    return true;
  }
  if (pathname === '/internal/opt/mode' && req.method === 'GET') {
    sendJson(res, 200, {
      ok: true, mode: runtime.optMode, pid: runtime.pid,
      service: runtime.serviceName, at: nowIso(),
    });
    return true;
  }
  if (pathname === '/internal/opt/mode' && req.method === 'POST') {
    const body = await readJson(req);
    const changed = runtime.setMode(body.mode, body.source || 'fanout');
    sendJson(res, 200, {
      ok: true, changed, mode: runtime.optMode, pid: runtime.pid,
      service: runtime.serviceName, at: nowIso(),
    });
    return true;
  }
  return false;
}

/**
 * Poll the old-db optimization authority so a mode change made through either
 * gateway (or a fan-out that lost a packet) converges within ~0.5s. Every
 * process boots in baseline; the authority itself never polls.
 */
function startModeSync(authorityUrl, { intervalMs = 500 } = {}) {
  if (!authorityUrl) return null;
  const base = authorityUrl.replace(/\/$/, '');
  let stopped = false;
  const tick = async () => {
    if (stopped) return;
    try {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 2500);
      try {
        const r = await fetch(`${base}/internal/opt/mode`, { signal: ctrl.signal });
        if (r.ok) {
          const j = await r.json();
          if (MODES.includes(j.mode) && j.mode !== runtime.optMode) {
            runtime.setMode(j.mode, 'authority-poll');
          }
        }
      } finally {
        clearTimeout(timer);
      }
    } catch {
      /* authority briefly unreachable; keep polling */
    }
  };
  const timer = setInterval(tick, intervalMs);
  if (typeof timer.unref === 'function') timer.unref();
  tick();
  return {
    stop() { stopped = true; clearInterval(timer); },
    tick,
  };
}

/** Time an async stage into a named histogram. */
async function timeStage(hist, fn) {
  const t0 = process.hrtime.bigint();
  try {
    return await fn();
  } finally {
    hist.observe(Number(process.hrtime.bigint() - t0) / 1e6);
  }
}

// Event-loop lag sampler: a 100ms timer that fires late measures synchronous
// blocking (or process freeze). Exposed via runtime.info().hist.eventLoopLag.
const LAG_INTERVAL_MS = Number(process.env.EVENT_LOOP_LAG_MS || 100);
let lagLast = Date.now();
const lagTimer = setInterval(() => {
  const now = Date.now();
  const lag = now - lagLast - LAG_INTERVAL_MS;
  lagLast = now;
  if (lag > 0) runtime.hist.eventLoopLag.observe(lag);
}, LAG_INTERVAL_MS);
if (typeof lagTimer.unref === 'function' && process.env.RUNTIME_LAG_UNREF === '1') lagTimer.unref();

module.exports = {
  MODES,
  Histogram,
  RouteRegistry,
  routeKey,
  runtime,
  instrumentRequest,
  handleInternalControl,
  startModeSync,
  timeStage,
};
