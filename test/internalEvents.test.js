/**
 * test/internalEvents.test.js — focused tests for src/internalEvents.js.
 * No DB, no WebSocket server: a fake userRegistry + fake sockets.
 *
 *   node --test test/internalEvents.test.js
 */
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { createInternalEvents, targetsFor } = require('../src/internalEvents');

function fakeSocket() {
  const sent = [];
  return {
    readyState: 1, // OPEN
    send: (msg) => sent.push(JSON.parse(msg)),
    _sent: sent,
  };
}

function registry() {
  const m = new Map();
  return {
    m,
    add(uid, ws) {
      let s = m.get(uid);
      if (!s) { s = new Set(); m.set(uid, s); }
      s.add(ws);
    },
  };
}

// Build a fake (req, res) pair. The handler's readBody() does:
//   req.on('data', fn); req.on('end', fn)
// so we deliver the body synchronously in that order.
function fakeRequest({ method = 'POST', secret, bodyStr = '{}' }) {
  const req = {
    method,
    headers: {},
    on(ev, fn) {
      if (ev === 'data') fn(bodyStr);
      if (ev === 'end') fn();
      return req;
    },
  };
  if (secret !== undefined) req.headers['x-internal-secret'] = secret;
  const res = {
    _code: null,
    _body: null,
    writeHead(c, h) { this._code = c; if (h) this._headers = h; return this; },
    end(b) { this._body = b; },
  };
  return { req, res };
}

async function post(handler, { method, secret, body, bodyStr: explicitBodyStr, headers } = {}) {
  const payload = explicitBodyStr !== undefined
    ? explicitBodyStr
    : (body !== undefined ? JSON.stringify(body) : '{}');
  const { req, res } = fakeRequest({ method, secret, bodyStr: payload, headers });
  await handler(req, res);
  return res;
}

test('targetsFor maps bid.placed to bidder + previous winner', () => {
  const ids = targetsFor('bid.placed', { sesi_id: 1, bidder_id: 5, previous_winner: 9, amount: 100 });
  assert.deepStrictEqual(ids.sort((a, b) => a - b), [5, 9]);
});

test('targetsFor maps auction.settled to winner only', () => {
  assert.deepStrictEqual(targetsFor('auction.settled', { sesi_id: 1, winner_id: 7, no_winner: false }), [7]);
});

test('targetsFor falls back to room-level when no winner', () => {
  assert.deepStrictEqual(targetsFor('auction.ended', { sesi_id: 2, winner_id: null, reason: 'dibatalkan-no-winner' }), []);
});

test('unknown event resolves to no targets', () => {
  assert.deepStrictEqual(targetsFor('some.future.event', {}), []);
});

test('rejects bad secret', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, { secret: 'wrong', body: { event: 'bid.placed', data: { bidder_id: 1 } } });
  assert.strictEqual(res._code, 401);
});

test('accepts correct secret and pushes to targeted sockets only', async () => {
  const reg = registry();
  const ws5 = fakeSocket();
  const ws9 = fakeSocket();
  const ws42 = fakeSocket(); // not a target, must NOT receive
  reg.add(5, ws5);
  reg.add(9, ws9);
  reg.add(42, ws42);

  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, {
    secret: 's3cret',
    body: { version: 1, event: 'bid.placed', source: 'alosaurus-backend-go', data: { sesi_id: 1, bidder_id: 5, previous_winner: 9, amount: 250000 } },
  });
  assert.strictEqual(res._code, 202);
  const out = JSON.parse(res._body);
  assert.strictEqual(out.accepted, true);
  assert.strictEqual(out.delivered, 2);

  const frame = ws5._sent[0];
  assert.strictEqual(frame.action, 'push');
  assert.ok(frame.data['bid.placed']);
  assert.strictEqual(frame.data['bid.placed'].bidder_id, 5);
  assert.strictEqual(ws9._sent.length, 1);
  assert.strictEqual(ws42._sent.length, 0);
});

test('room-level event fans out to every authenticated socket', async () => {
  const reg = registry();
  const a = fakeSocket();
  const b = fakeSocket();
  reg.add(1, a);
  reg.add(2, b);

  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, { secret: 's3cret', body: { event: 'auction.ended', data: { sesi_id: 3, winner_id: null, reason: 'dibatalkan-no-winner' } } });
  assert.strictEqual(res._code, 202);
  assert.strictEqual(JSON.parse(res._body).delivered, 2);
  assert.strictEqual(a._sent.length, 1);
  assert.strictEqual(b._sent.length, 1);
});

test('unknown event name never fans out to room', async () => {
  const reg = registry();
  const a = fakeSocket();
  reg.add(1, a);
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, { secret: 's3cret', body: { event: 'some.future.event', data: {} } });
  assert.strictEqual(res._code, 202);
  assert.strictEqual(JSON.parse(res._body).delivered, 0);
  assert.strictEqual(a._sent.length, 0);
});

test('missing INTERNAL_SECRET closes the route (503)', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: '' });
  const res = await post(handler, { body: { event: 'bid.placed', data: { bidder_id: 1 } } });
  assert.strictEqual(res._code, 503);
});

test('non-POST is 405', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, { method: 'GET' });
  assert.strictEqual(res._code, 405);
});

test('non-string x-internal-secret returns 401 (no throw)', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const req = {
    method: 'POST',
    headers: { 'x-internal-secret': ['s3cret'] },
    on(ev, fn) {
      if (ev === 'data') fn('{}');
      if (ev === 'end') fn();
      return req;
    },
  };
  const res = {
    _code: null, _body: null,
    writeHead(c) { this._code = c; return this; },
    end(b) { this._body = b; },
  };
  await handler(req, res);
  assert.strictEqual(res._code, 401);
});

test('mixed Buffer + UTF-8 string chunks over 1 MiB return 413', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const bigUtf8 = 'é'.repeat(600000); // 600k chars, 1.2 MiB in UTF-8
  const req = {
    method: 'POST',
    headers: { 'x-internal-secret': 's3cret' },
    destroy() {},
    on(ev, fn) {
      if (ev === 'data') {
        fn(Buffer.from('{"event":"bid.placed","data":'));
        fn(bigUtf8);
      }
      if (ev === 'end') fn();
      return req;
    },
  };
  const res = {
    _code: null, _body: null,
    writeHead(c) { this._code = c; return this; },
    end(b) { this._body = b; },
  };
  await handler(req, res);
  assert.strictEqual(res._code, 413);
});

test('targetsFor rejects boolean and non-integer ids', () => {
  assert.deepStrictEqual(targetsFor('bid.placed', { bidder_id: true, previous_winner: 1.5 }), []);
  assert.deepStrictEqual(targetsFor('auction.settled', { winner_id: '7' }), [7]);
});

test('throwing socket during fanout does not block other sockets', async () => {
  const reg = registry();
  const bad = { readyState: 1, send() { throw new Error('broken pipe'); } };
  const good = fakeSocket();
  reg.add(5, bad);
  reg.add(9, good);
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const res = await post(handler, {
    secret: 's3cret',
    body: { event: 'bid.placed', data: { bidder_id: 5, previous_winner: 9 } },
  });
  assert.strictEqual(res._code, 202);
  assert.strictEqual(JSON.parse(res._body).delivered, 1);
  assert.strictEqual(good._sent.length, 1);
});

test('invalid JSON returns 400 and missing/empty event returns 422', async () => {
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const badJson = await post(handler, { secret: 's3cret', bodyStr: '{bad' });
  assert.strictEqual(badJson._code, 400);
  const emptyEvt = await post(handler, { secret: 's3cret', body: { event: '' } });
  assert.strictEqual(emptyEvt._code, 422);
  const missingEvt = await post(handler, { secret: 's3cret', body: {} });
  assert.strictEqual(missingEvt._code, 422);
});

test('oversized body over real HTTP returns 413 instead of dropping socket', async () => {
  const http = require('node:http');
  const reg = registry();
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });
  const srv = http.createServer((req, res) => { handler(req, res).catch(() => { res.statusCode = 500; res.end(); }); });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  try {
    const port = srv.address().port;
    const body = 'x'.repeat((1 << 20) + 1024);
    const status = await new Promise((resolve, reject) => {
      const req = http.request({
        hostname: '127.0.0.1', port, path: '/internal/events', method: 'POST',
        headers: { 'x-internal-secret': 's3cret', 'content-length': Buffer.byteLength(body) },
      }, (res) => {
        res.resume();
        res.on('end', () => resolve(res.statusCode));
      });
      req.on('error', reject);
      req.end(body);
    });
    assert.strictEqual(status, 413);
  } finally {
    await new Promise((r) => srv.close(r));
  }
});

test('Modul 5 bid_baru and klaim_flash_sale broadcast to all sockets', async () => {
  const reg = registry();
  const a = fakeSocket();
  const b = fakeSocket();
  reg.add(1, a);
  reg.add(2, b);
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });

  const r1 = await post(handler, { secret: 's3cret', body: { version: 1, event: 'bid_baru', data: { id_riwayat_bid: 10, nominal_bid: 2500000 } } });
  assert.strictEqual(r1._code, 202);
  assert.strictEqual(JSON.parse(r1._body).delivered, 2);
  assert.strictEqual(a._sent[0].data.bid_baru.nominal_bid, 2500000);

  const r2 = await post(handler, { secret: 's3cret', body: { version: 1, event: 'klaim_flash_sale', data: { id_klaim: 3, harga_klaim: 500000 } } });
  assert.strictEqual(r2._code, 202);
  assert.strictEqual(JSON.parse(r2._body).delivered, 2);
  assert.strictEqual(b._sent[1].data.klaim_flash_sale.id_klaim, 3);
});

test('Modul 5 notifikasi_live targets target_bidder or broadcasts when null', async () => {
  const reg = registry();
  const ws1 = fakeSocket();
  const ws2 = fakeSocket();
  reg.add(1, ws1);
  reg.add(2, ws2);
  const handler = createInternalEvents({ userRegistry: reg.m, log: { warn: () => {}, info: () => {} }, internalSecret: 's3cret' });

  const targeted = await post(handler, { secret: 's3cret', body: { version: 1, event: 'notifikasi_live', data: { id_notifikasi: 1, pesan: 'khusus', target_bidder: 2 } } });
  assert.strictEqual(targeted._code, 202);
  assert.strictEqual(JSON.parse(targeted._body).delivered, 1);
  assert.strictEqual(ws1._sent.length, 0);
  assert.strictEqual(ws2._sent.length, 1);

  const broadcast = await post(handler, { secret: 's3cret', body: { version: 1, event: 'notifikasi_live', data: { id_notifikasi: 2, pesan: 'semua', target_bidder: null } } });
  assert.strictEqual(broadcast._code, 202);
  assert.strictEqual(JSON.parse(broadcast._body).delivered, 2);
  assert.strictEqual(ws1._sent.length, 1);
  assert.strictEqual(ws2._sent.length, 2);
});
