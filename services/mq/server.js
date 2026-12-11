'use strict';

/*
 * mq: 消息队列 (durable notification queue).
 *
 *  - Append-only durable log (messages.jsonl).
 *  - Every notification is an effective bucket change carrying its global
 *    integer `version`; publishes are deduplicated BY VERSION (a retried
 *    publish of the same version returns the original message, never a dup).
 *  - Messages are served in ascending version order and support replay
 *    (?after= / /replay) plus a live SSE stream (/stream).
 */

const http = require('http');
const { URL } = require('url');
const path = require('path');
const fs = require('fs');
const core = require('../lib/core');
const { runtime, instrumentRequest, handleInternalControl, startModeSync } = require('../lib/runtime');

const { DurableLog, sendJson, readJson, makeLogger, nowIso } = core;

runtime.role = 'mq';
runtime.serviceName = process.env.SERVICE_NAME || 'gsb-mq';

const log = makeLogger('mq');
const PORT = Number(process.env.PORT || 9200);
const HOST = process.env.HOST || '0.0.0.0';
const DATA_DIR = process.env.DATA_DIR || '/data';
const OLDDB_URL = (process.env.OLDDB_URL || '').replace(/\/$/, '');

class MessageQueue {
  constructor(dataDir) {
    fs.mkdirSync(dataDir, { recursive: true });
    this.journal = new DurableLog(path.join(dataDir, 'messages.jsonl'), {
      groupCommit: runtime.optMode === 'optimized',
    });
    this.byVersion = new Map(); // version -> message
    this.subscribers = new Set(); // SSE response objects
    for (const rec of this.journal.records()) {
      if (rec.t === 'message' && rec.message) this.index(rec.message, false);
      else if (rec.t === 'message-bulk' && Array.isArray(rec.messages)) {
        for (const msg of rec.messages) this.index(msg, false);
      }
    }
    runtime.onModeChange((mode) => this.journal.setGroupCommit(mode === 'optimized'));
    log.info('mq replayed', { messages: this.byVersion.size });
  }

  index(msg, broadcast) {
    if (!Number.isInteger(msg.version)) return false;
    if (this.byVersion.has(msg.version)) return false;
    this.byVersion.set(msg.version, msg);
    if (broadcast) this.emit(msg);
    return true;
  }

  async publish(msg) {
    if (!msg || !Number.isInteger(msg.version)) {
      const err = new Error('message.version must be an integer');
      err.status = 400; err.code = 'BAD_MESSAGE';
      throw err;
    }
    const existing = this.byVersion.get(msg.version);
    if (existing) {
      return { duplicate: true, message: existing, stored: this.byVersion.size };
    }
    const record = { t: 'message', received_at: nowIso(), message: msg };
    await this.journal.append(record);
    this.index(msg, true);
    return { duplicate: false, message: msg, stored: this.byVersion.size };
  }

  /**
   * Bulk publish for benchmark history seeding (and fast resync): one durable
   * journal record for the whole batch, versions still deduplicated by the
   * global version key.
   */
  async bulkPublish(messages) {
    const list = Array.isArray(messages) ? messages : [];
    const fresh = [];
    let duplicate = 0;
    for (const msg of list) {
      if (!msg || !Number.isInteger(msg.version)) {
        const err = new Error('message.version must be an integer');
        err.status = 400; err.code = 'BAD_MESSAGE';
        throw err;
      }
      if (this.byVersion.has(msg.version)) { duplicate += 1; continue; }
      fresh.push(msg);
    }
    if (fresh.length) {
      await this.journal.append({ t: 'message-bulk', received_at: nowIso(), messages: fresh });
      for (const msg of fresh) this.index(msg, true);
    }
    return { accepted: fresh.length, duplicate, stored: this.byVersion.size };
  }

  list({ bucket, after = 0, limit = 500 } = {}) {
    let msgs = [...this.byVersion.values()].sort((a, b) => a.version - b.version);
    if (bucket) msgs = msgs.filter((m) => m.bucket === bucket);
    if (after) msgs = msgs.filter((m) => m.version > after);
    const total = msgs.length;
    return { messages: msgs.slice(0, limit), total, latest_version: msgs.length ? msgs[msgs.length - 1].version : after };
  }

  dedupReport() {
    const versions = [...this.byVersion.keys()].sort((a, b) => a - b);
    const perBucket = {};
    for (const m of this.byVersion.values()) {
      perBucket[m.bucket] = perBucket[m.bucket] || { count: 0, versions: [] };
      perBucket[m.bucket].count += 1;
      perBucket[m.bucket].versions.push(m.version);
    }
    for (const b of Object.keys(perBucket)) {
      perBucket[b].versions.sort((a, c) => a - c);
    }
    return { uniqueVersions: versions.length, minVersion: versions[0] || 0, maxVersion: versions[versions.length - 1] || 0, perBucket };
  }

  subscribe(res) {
    this.subscribers.add(res);
    const ping = setInterval(() => {
      try { res.write(': ping\n\n'); } catch { /* closed */ }
    }, 25000);
    if (typeof ping.unref === 'function') ping.unref();
    res.on('close', () => {
      clearInterval(ping);
      this.subscribers.delete(res);
    });
  }

  emit(msg) {
    const payload = `data: ${JSON.stringify({ type: 'notification', message: msg })}\n\n`;
    for (const res of this.subscribers) {
      try { res.write(payload); } catch { this.subscribers.delete(res); }
    }
  }
}

const mq = new MessageQueue(DATA_DIR);
if (OLDDB_URL) startModeSync(OLDDB_URL);

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  instrumentRequest(req, res);
  if (req.method === 'OPTIONS') return sendJson(res, 204, {});

  try {
    if (await handleInternalControl(req, res, p)) return;

    if (p === '/health' && req.method === 'GET') {
      return sendJson(res, 200, {
        ok: true, service: 'mq', role: 'mq', pid: process.pid,
        opt_mode: runtime.optMode, stored: mq.byVersion.size,
        inflight: runtime.inflight, ts: nowIso(),
      });
    }

    if (p === '/publish' && req.method === 'POST') {
      const body = await readJson(req, 8 * 1024 * 1024);
      const t0 = performance.now();
      const r = await mq.publish(body);
      runtime.hist.mqPush.observe(performance.now() - t0);
      return sendJson(res, 200, r);
    }

    if (p === '/bulk-publish' && req.method === 'POST') {
      const body = await readJson(req, 64 * 1024 * 1024);
      const t0 = performance.now();
      const r = await mq.bulkPublish(body.messages || []);
      runtime.hist.mqPush.observe(performance.now() - t0);
      return sendJson(res, 200, r);
    }

    if ((p === '/messages' || p === '/replay') && req.method === 'GET') {
      const bucket = url.searchParams.get('bucket') || undefined;
      const after = Number(url.searchParams.get('after') || 0);
      const limit = Math.min(Number(url.searchParams.get('limit') || 500), 10000);
      return sendJson(res, 200, mq.list({ bucket, after, limit }));
    }

    if (p === '/dedup' && req.method === 'GET') {
      return sendJson(res, 200, mq.dedupReport());
    }

    if (p === '/stream' && req.method === 'GET') {
      res.writeHead(200, {
        'content-type': 'text/event-stream; charset=utf-8',
        'cache-control': 'no-store',
        connection: 'keep-alive',
        'access-control-allow-origin': '*',
      });
      res.write(`retry: 3000\n\n`);
      mq.subscribe(res);
      return; // keep open
    }

    return sendJson(res, 404, { ok: false, code: 'NOT_FOUND', path: p });
  } catch (err) {
    const status = err.status || 500;
    if (status >= 500) log.error('handler error', { path: p, err: err.stack || err.message });
    return sendJson(res, status, { ok: false, code: err.code || 'INTERNAL', message: err.message });
  }
});

server.listen(PORT, HOST, () => {
  log.info('mq listening', { host: HOST, port: PORT, dataDir: DATA_DIR });
});

function shutdown() {
  log.info('shutting down');
  mq.journal.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
