/**
 * internalEvents.js — authenticated HTTP webhook that receives event
 * envelopes from alosaurus-backend-go (POST /internal/events) and fans
 * them out to registered Java client sockets.
 *
 * The Go backend is the system of record for bids and settlement; it
 * holds no client connections. It POSTs an EventEnvelope:
 *
 *   { "version": 1,
 *     "event": "bid.placed" | "auction.settled" | "auction.ended",
 *     "source": "alosaurus-backend-go",
 *     "data":   { ... } }
 *
 * This module resolves the target user ids from `data` and pushes a
 * `{ action:'push', data:{ [event]: data } }` frame to each of their
 * sockets — the same shape the in-process `broadcastToUser` helper
 * emits, so the Java client's push handling stays uniform.
 *
 * Room-level fanout happens only when the event is a KNOWN room
 * event (`auction.settled`, `auction.ended`) with no resolvable
 * winner target, so stray/unknown event names can never reach every
 * client.
 *
 * Auth: the `X-Internal-Secret` header must equal INTERNAL_SECRET
 * (constant-time compare of sha256 digests). If INTERNAL_SECRET is
 * unset the route is closed in this build: the handler requires it
 * and returns 503 so a misconfiguration can never open the endpoint.
 */
'use strict';

const crypto = require('crypto');

const KNOWN_ROOM_EVENTS = new Set([
  'auction.settled',
  'auction.ended',
  'bid_baru',
  'klaim_flash_sale',
  'notifikasi_live',
]);

/* ------------------------------------------------------------------
 * Body / secret helpers
 * ------------------------------------------------------------------ */

const MAX_BODY_BYTES = 1 << 20; // 1 MiB

/** Collects the request body, capping at 1 MiB. Accepts Buffer or
 *  string chunks (string chunks support the fake-req test harness). */
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let bytes = 0;
    let over = false;
    let hasString = false;
    req.on('data', (c) => {
      // Once over budget, ignore further chunks and stop the stream.
      if (over) return;
      const chunkIsStr = typeof c === 'string';
      if (chunkIsStr) hasString = true;
      bytes += chunkIsStr ? Buffer.byteLength(c, 'utf8') : (c.byteLength ?? c.length);
      if (bytes > MAX_BODY_BYTES) {
        over = true;
        // Pause (don't destroy synchronously) so the caller can flush
        // the HTTP 413 response before closing the socket.
        req.pause?.();
        reject(Object.assign(new Error('payload too large'), { statusCode: 413 }));
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (over) return;
      const raw = !hasString
        ? Buffer.concat(chunks)
        : Buffer.concat(chunks.map((c) => typeof c === 'string' ? Buffer.from(c, 'utf8') : c));
      resolve(raw);
    });
    req.on('error', reject);
  });
}

/** Constant-time secret comparison (length-safe via digests). */
function secretOk(headerValue, expected) {
  if (!expected) return false; // route is closed without a configured secret
  if (typeof headerValue !== 'string') return false;
  return crypto.timingSafeEqual(
    crypto.createHash('sha256').update(headerValue).digest(),
    crypto.createHash('sha256').update(expected).digest(),
  );
}

/* ------------------------------------------------------------------
 * Target resolution
 * ------------------------------------------------------------------ */

/**
 * Map one Go envelope to the set of userRegistry keys that should see
 * it. Ids are the Go schema's bidder/winner ids; the Java client is
 * expected to have logged in under the same numeric id (userId).
 * Unknown events resolve to no targets.
 */
function targetsFor(event, data) {
  const t = new Set();
  const add = (v) => {
    if (typeof v === 'number' && Number.isSafeInteger(v) && v > 0) {
      t.add(v);
    } else if (typeof v === 'string' && /^\d+$/.test(v.trim())) {
      const n = Number(v.trim());
      if (Number.isSafeInteger(n) && n > 0) t.add(n);
    }
  };
  switch (event) {
    case 'bid.placed':
      add(data && data.bidder_id);        // the new (tentative) winner
      add(data && data.previous_winner);  // just got outbid
      break;
    case 'auction.settled':
    case 'auction.ended':
      add(data && data.winner_id);
      break;
    case 'notifikasi_live':
      // Targeted notification when target_bidder is set; otherwise room broadcast.
      add(data && data.target_bidder);
      break;
    case 'bid_baru':
    case 'klaim_flash_sale':
      // Room-level live activity events for all authenticated listeners.
      break;
    default:
      break; // unknown event: no targets, no room fanout
  }
  return [...t];
}

/** True when the event should reach every authenticated socket. */
function isRoomEvent(event) {
  return KNOWN_ROOM_EVENTS.has(event);
}

/* ------------------------------------------------------------------
 * Handler factory
 * ------------------------------------------------------------------ */

/**
 * Build an async handler for POST /internal/events.
 * @param {object} deps
 * @param {Map<number, Set<import('ws').WebSocket>>} deps.userRegistry
 * @param {object} deps.log
 * @param {string} deps.internalSecret — required; 503 when missing
 */
function createInternalEvents({ userRegistry, log, internalSecret }) {
  return async function handle(req, res) {
    if (req.method !== 'POST') {
      res.writeHead(405, { 'Content-Type': 'text/plain' }).end('method not allowed');
      return;
    }

    if (!internalSecret) {
      log.warn('internal/events: INTERNAL_SECRET not configured, refusing request');
      res.writeHead(503, { 'Content-Type': 'application/json' })
        .end(JSON.stringify({ error: 'INTERNAL_SECRET not configured' }));
      return;
    }

    if (!secretOk(req.headers['x-internal-secret'], internalSecret)) {
      log.warn('internal/events: rejected (bad/missing secret)');
      res.writeHead(401, { 'Content-Type': 'application/json' })
        .end(JSON.stringify({ error: 'unauthorized' }));
      return;
    }

    let raw;
    try {
      raw = await readBody(req);
    } catch (e) {
      if (e && e.statusCode === 413) {
        res.writeHead(413, { 'Content-Type': 'text/plain', Connection: 'close' })
          .end('payload too large', () => req.destroy?.());
        return;
      }
      res.writeHead(400, { 'Content-Type': 'text/plain' }).end('bad body');
      return;
    }

    let env;
    try {
      env = JSON.parse(raw.toString('utf8'));
    } catch (_) {
      res.writeHead(400, { 'Content-Type': 'application/json' })
        .end(JSON.stringify({ error: 'invalid json' }));
      return;
    }
    if (!env || typeof env.event !== 'string' || !env.event) {
      res.writeHead(422, { 'Content-Type': 'application/json' })
        .end(JSON.stringify({ error: 'event required' }));
      return;
    }

    const event = env.event;
    const data = env.data ?? null;
    const ids = targetsFor(event, data);

    const frame = JSON.stringify({ action: 'push', data: { [event]: data } });
    const pushTo = (uid) => {
      const set = userRegistry.get(uid);
      if (!set) return 0;
      let n = 0;
      for (const ws of set) {
        if (ws.readyState === 1) {
          try { ws.send(frame); n++; } catch (_) {}
        }
      }
      return n;
    };

    let delivered = 0;
    if (ids.length > 0) {
      for (const uid of ids) delivered += pushTo(uid);
    } else if (isRoomEvent(event)) {
      // No winner to target (e.g. ended with no bids): room-level.
      for (const uid of userRegistry.keys()) delivered += pushTo(uid);
    }

    log.info(
      `internal/events: ${event} -> ${ids.length ? ids.join(',') : (isRoomEvent(event) ? 'all' : 'none')} ` +
      `(${delivered} socket${delivered === 1 ? '' : 's'})`,
    );
    res.writeHead(202, { 'Content-Type': 'application/json' })
      .end(JSON.stringify({ accepted: true, delivered }));
  };
}

module.exports = { createInternalEvents, targetsFor, isRoomEvent };
