/**
 * server.js — ALOSARUS entry point.
 *
 *   node --env-file=.env src/server.js
 *
 * Boots:
 *   1. MySQL pool (db.js)
 *   2. WebSocket server on WS_HOST:WS_PORT (ws path = WS_PATH)
 *   3. Client registry + heartbeat (isAlive / pong)
 *   4. Auction engine recovery + 1s timers
 *   5. Graceful shutdown on SIGTERM / SIGINT
 */
'use strict';

if (!process.env.TZ) process.env.TZ = 'Asia/Jakarta';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const { pool, query, close: closeDb } = require('./db');
const { dispatch, parsePosInt } = require('./handlers');
const { createEngine } = require('./auctionEngine');
const { createInternalEvents } = require('./internalEvents');
const { createLoginVerifier } = require('./auth');

/* ----------------------------------------------------------------
 * Config from env
 * ---------------------------------------------------------------- */
const HOST    = process.env.WS_HOST   || '0.0.0.0';
const PORT    = Number(process.env.WS_PORT) || 8080;
const PATH    = process.env.WS_PATH   || '/ws';
const HB_SEC  = Number(process.env.HEARTBEAT_INTERVAL) || 15;
// Shared secret alosaurus-application-tier sends in X-Internal-Secret
// and uses to HMAC-sign login tokens. Both /internal/events and local
// token verification FAIL CLOSED when unset.
const INTERNAL_SECRET = process.env.INTERNAL_SECRET || '';
// Optional base URL of alosaurus-application-tier (e.g. http://127.0.0.1:8081).
// When set, WS login hands token verification directly to GET /api/v1/bidder/me.
const BACKEND_URL     = (process.env.BACKEND_URL || '').trim();
const AUTH_TIMEOUT_MS = Math.max(100, Number(process.env.AUTH_TIMEOUT_MS) || 3000);

const verifyLogin = createLoginVerifier({
  internalSecret: INTERNAL_SECRET,
  backendUrl: BACKEND_URL,
  timeoutMs: AUTH_TIMEOUT_MS,
});

const log = {
  info: (...a) => console.log('[INFO ]', new Date().toISOString(), ...a),
  warn: (...a) => console.warn('[WARN ]', new Date().toISOString(), ...a),
  error: (...a) => console.error('[ERROR]', new Date().toISOString(), ...a),
};

/* ----------------------------------------------------------------
 * Client registry
 *   userRegistry : Map<userId, Set<WebSocket>>  (for targeted pushes)
 *   allSockets   : Set<WebSocket>               (for heartbeat sweep)
 * ---------------------------------------------------------------- */
const userRegistry = new Map();
const allSockets   = new Set();

/**
 * Handshake: accept the connection only if it's on the configured
 * path. The Java client opens
 *   new WebSocketURI(URI.create("ws://host:8080/ws"))
 * so this path check is what makes the endpoint public-safe.
 */
function verifyOrigin(hreq, socket, head, cb) {
  const url = new URL(hreq.url, `http://${hreq.headers.host || 'localhost'}`);
  if (url.pathname === PATH) {
    cb(null, false);            // accept, don't upgrade manually
  } else {
    cb(new Error(`Refusing WS on ${hreq.url}; expected ${PATH}`), true);
  }
}

/**
 * Register a user's socket. `userId` comes from the `login` action
 * the client sends (validated against the users roster before this
 * runs). Until login, the socket is in allSockets only.
 */
function registerUser(userId, ws) {
  const id = Number(userId);
  let set = userRegistry.get(id);
  if (!set) { set = new Set(); userRegistry.set(id, set); }
  set.add(ws);
}
function unregisterUser(userId, ws) {
  const set = userRegistry.get(Number(userId));
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) userRegistry.delete(Number(userId));
}

/* ----------------------------------------------------------------
 * Authenticated actions the engine cares about
 *   { "action": "login", "id": <n>,
 *     "payload": { "token": "<alosaurus-application-tier token>" } }
 * Login is delegated to alosaurus-application-tier:
 *   - When BACKEND_URL is set, calls GET {BACKEND_URL}/api/v1/bidder/me.
 *   - Otherwise, verifies the backend's HMAC-SHA256 token with
 *     INTERNAL_SECRET.
 *   - Fails closed (5030) when neither is configured.
 * If payload.userId is also supplied, it must match the verified token.
 * ---------------------------------------------------------------- */
async function handleLogin(ws, msg) {
  const payload = (msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload))
    ? msg.payload
    : {};
  const token = typeof payload.token === 'string' ? payload.token.trim() : '';
  if (!token) {
    safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4010, message: 'login.token required' } });
    return;
  }

  const auth = await verifyLogin(token);
  if (ws.readyState !== 1) return;
  if (!auth.ok) {
    safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: auth.code, message: auth.message } });
    return;
  }

  const uid = auth.userId;
  if (payload.userId != null) {
    const claimedUid = parsePosInt(payload.userId);
    if (!claimedUid || claimedUid !== uid) {
      safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4003, message: 'token userId mismatch' } });
      return;
    }
  }

  // Presence + active check: bidder must exist and have status_akun = 'Aktif'.
  let rows;
  try {
    [rows] = await query('SELECT id, status_akun FROM bidder WHERE id = ?', [uid]);
  } catch (e) {
    log.error(`login query failed for user ${uid}: ${e.message}`);
    safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 5000, message: 'login failed' } });
    return;
  }
  // The socket may have closed while the query was in flight; don't
  // register a dead socket into userRegistry (the heartbeat sweep
  // would never clean it up because it only walks allSockets).
  if (ws.readyState !== 1) return;
  if (rows.length === 0) {
    safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4040, message: 'user not found' } });
    return;
  }
  if (String(rows[0].status_akun || '').trim().toLowerCase() !== 'aktif') {
    safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4003, message: 'user deactivated' } });
    return;
  }
  // Re-login on the same socket must release the previous identity
  // before claiming a new one, or targeted pushes leak to the old id.
  if (ws._userId && ws._userId !== uid) unregisterUser(ws._userId, ws);
  registerUser(uid, ws);
  ws._userId = uid;
  safeSend(ws, { action: 'ok', id: msg.id ?? null, data: { loggedIn: uid, heartbeatIntervalSec: HB_SEC } });
}

/** ws.send guard: only write to OPEN sockets and swallow send errors. */
function safeSend(ws, obj) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

/* ----------------------------------------------------------------
 * Internal event webhook: alosaurus-backend-go POSTs EventEnvelopes
 * here; we fan them out to registered Java client sockets.
 * ---------------------------------------------------------------- */
const handleInternalEvents = createInternalEvents({
  userRegistry,
  log,
  internalSecret: INTERNAL_SECRET,
});

/* ----------------------------------------------------------------
 * WebSocket server
 * ---------------------------------------------------------------- */
const server = http.createServer((req, res) => {
  // A malformed request target or Host header must not crash the
  // server: treat it as a 400 and move on.
  let url;
  try {
    url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  } catch (_) {
    res.writeHead(400).end('bad request');
    return;
  }
  if (url.pathname === '/health') {
    // Cheap health endpoint: 200 if pool is up.
    pool.query('SELECT 1')
      .then(() => res.writeHead(200).end('ok'))
      .catch(() => res.writeHead(503).end('db unreachable'));
  } else if (url.pathname === '/internal/events') {
    handleInternalEvents(req, res)
      .catch((e) => {
        log.error('internal/events handler error', e.message);
        if (!res.headersSent) res.writeHead(500).end();
        else res.end();
      });
  } else {
    res.writeHead(404).end();
  }
});

const wss = new WebSocketServer({
  server,
  path: PATH,
  maxPayload: 64 * 1024,         // 64 KiB ceiling per frame
  handleProtocols: (protocols, req) => {
    // ws v8 passes a Set<string>; echo the first sub-protocol back.
    if (protocols instanceof Set && protocols.size > 0) {
      return protocols.values().next().value;
    }
    return Array.isArray(protocols) && protocols.length > 0
      ? protocols[0] : false;
  },
});

wss.on('connection', (ws, req) => {
  allSockets.add(ws);
  ws.isAlive = true;

  // Per-socket message handler. Every inbound frame is JSON.
  ws.on('message', async (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
      // JSON.parse('null') / '42' / '"x"' all succeed but are not
      // objects; guard so a malformed frame can't throw outside the
      // try block and take the process down.
      if (msg === null || typeof msg !== 'object' || Array.isArray(msg)) {
        safeSend(ws, { action: 'err', id: null, error: { code: 4220, message: 'invalid JSON' } });
        return;
      }
    } catch (_) {
      safeSend(ws, { action: 'err', id: null, error: { code: 4220, message: 'invalid JSON' } });
      return;
    }
    if (typeof msg.action !== 'string' || !msg.action) {
      safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4221, message: 'missing action' } });
      return;
    }
    // login is special (needs to run before dispatch).
    if (msg.action === 'login') {
      try { await handleLogin(ws, msg); }
      catch (e) {
        log.warn(`login failed: ${e.message}`);
        safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 5000, message: 'login failed' } });
      }
      return;
    }
    // Everything else requires login (ws._userId set).
    if (!ws._userId) {
      safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 4010, message: 'login required' } });
      return;
    }
    const ctx = { userRegistry, engine, log, actorId: ws._userId };
    try { await dispatch(ws, msg, ctx); }
    catch (e) {
      log.error(`dispatch[${msg.action}]: ${e.message}`);
      safeSend(ws, { action: 'err', id: msg.id ?? null, error: { code: 5000, message: 'internal server error' } });
    }
  });

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('close', () => {
    allSockets.delete(ws);
    if (ws._userId) unregisterUser(ws._userId, ws);
    log.info(`ws: client closed (${ws._userId ?? 'unauth'})`);
  });

  ws.on('error', (e) => {
    log.warn('ws socket error', e.message);
  });
});

/* ----------------------------------------------------------------
 * Heartbeat sweep: ping every socket every HB_SEC; close the
 * ones that don't pong within 2×HB_SEC.
 * ---------------------------------------------------------------- */
const hbTimer = setInterval(() => {
  for (const ws of allSockets) {
    if (!ws.isAlive) {
      log.info('ws: terminating dead socket');
      ws.terminate();
      allSockets.delete(ws);
      if (ws._userId) unregisterUser(ws._userId, ws);
      continue;
    }
    ws.isAlive = false;
    if (ws.readyState === WebSocket.OPEN) {
      try { ws.ping(); } catch (_) {}
    }
  }
}, HB_SEC * 1000);
hbTimer.unref();

/* ----------------------------------------------------------------
 * Engine
 * ---------------------------------------------------------------- */
const engine = createEngine({
  userRegistry,
  log,
});

/*
 * The handshake path check is enforced by WebSocketServer's `path:
 * PATH` option above (only upgrades when the request URL's path
 * equals PATH). `verifyOrigin` remains as a hook if a custom origin
 * policy (Host header allow-list, CORS) is later needed.
 */

/* ----------------------------------------------------------------
 * Boot sequence
 * ---------------------------------------------------------------- */
async function start() {
  try {
    await pool.query('SELECT 1');
    log.info('db: pool ready');
  } catch (e) {
    log.error('db: pool unreachable, aborting start', e.message);
    process.exit(1);
  }

  server.listen(PORT, HOST, () => {
    log.info(`ws: listening on ${HOST}:${PORT}${PATH}`);
  });

  server.on('error', (e) => {
    log.error('server error', e.message);
    process.exit(1);
  });

  await engine.recover();
  log.info('boot complete');
}

/* ----------------------------------------------------------------
 * Graceful shutdown
 * ---------------------------------------------------------------- */
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log.info(`shutting down (${signal})`);

  clearInterval(hbTimer);
  engine.stop();

  // Close all live sockets with a code clients understand.
  for (const ws of allSockets) {
    try { ws.close(1001, 'server shutting down'); } catch (_) {}
  }
  server.close();

  await closeDb(5000);
  log.info('bye');
  process.exit(0);
}

process.on('SIGINT',  () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

/* ----------------------------------------------------------------
 * Start
 * ---------------------------------------------------------------- */
start().catch((e) => {
  log.error('fatal start error', e);
  process.exit(1);
});
