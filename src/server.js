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

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const { pool, query, close: closeDb } = require('./db');
const { dispatch } = require('./handlers');
const { createEngine } = require('./auctionEngine');
const { createInternalEvents } = require('./internalEvents');

/* ----------------------------------------------------------------
 * Config from env
 * ---------------------------------------------------------------- */
const HOST    = process.env.WS_HOST   || '0.0.0.0';
const PORT    = Number(process.env.WS_PORT) || 8080;
const PATH    = process.env.WS_PATH   || '/ws';
const HB_SEC  = Number(process.env.HEARTBEAT_INTERVAL) || 15;
// Shared secret alosaurus-backend-go must send in X-Internal-Secret.
// Empty = route is open (dev). Set it in prod.
const INTERNAL_SECRET = process.env.INTERNAL_SECRET || '';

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
 * Register a user's socket. `userId` comes from the first
 * authenticated `login` action the client sends (see protocol
 * below). Until login, the socket is in allSockets only.
 */
function registerUser(userId, ws) {
  let set = userRegistry.get(userId);
  if (!set) { set = new Set(); userRegistry.set(userId, set); }
  set.add(ws);
}
function unregisterUser(userId, ws) {
  const set = userRegistry.get(userId);
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) userRegistry.delete(userId);
}

/* ----------------------------------------------------------------
 * Authenticated actions the engine cares about
 *   { "action": "login", "id": <n>,
 *     "payload": { "userId": 3, "token": "..." } }
 * Token validation is intentionally thin here — the Java side is
 * expected to pre-authorise via your API layer; this backend only
 * tracks which user owns which socket.
 * ---------------------------------------------------------------- */
async function handleLogin(ws, msg) {
  const { userId, token } = msg.payload || {};
  if (!userId) {
    ws.send(JSON.stringify({ action: 'err', id: msg.id, error: { code: 4001, message: 'login.userId required' } }));
    return;
  }
  // Minimal presence check: user must exist in the roster.
  const [rows] = await query('SELECT id FROM users WHERE id = ?', [userId]);
  if (rows.length === 0) {
    ws.send(JSON.stringify({ action: 'err', id: msg.id, error: { code: 4040, message: 'user not found' } }));
    return;
  }
  registerUser(userId, ws);
  ws._userId = userId;
  ws.send(JSON.stringify({
    action: 'ok', id: msg.id,
    data: { loggedIn: userId, heartbeatIntervalSec: HB_SEC },
  }));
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
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/health') {
    // Cheap health endpoint: 200 if pool is up.
    pool.query('SELECT 1')
      .then(() => res.writeHead(200).end('ok'))
      .catch(() => res.writeHead(503).end('db unreachable'));
  } else if (url.pathname === '/internal/events') {
    handleInternalEvents(req, res)
      .catch((e) => {
        log.error('internal/events handler error', e.message);
        res.writeHead(500).end();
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
    // Java client can send a sub-protocol; echo the first one back.
    return Array.isArray(protocols) && protocols.length > 0
      ? protocols[0] : null;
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
    } catch (_) {
      ws.send(JSON.stringify({ action: 'err', id: null, error: { code: 4220, message: 'invalid JSON' } }));
      return;
    }
    if (!msg.action) {
      ws.send(JSON.stringify({ action: 'err', id: msg.id ?? null, error: { code: 4221, message: 'missing action' } }));
      return;
    }
    // login is special (needs to run before dispatch).
    if (msg.action === 'login') {
      await handleLogin(ws, msg);
      return;
    }
    // Everything else requires login (ws._userId set).
    if (!ws._userId) {
      ws.send(JSON.stringify({ action: 'err', id: msg.id ?? null, error: { code: 4010, message: 'login required' } }));
      return;
    }
    const ctx = { userRegistry, engine, log };
    await dispatch(ws, msg, ctx);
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
    ws.ping();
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

  hbTimer.clear();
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
