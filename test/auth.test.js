/**
 * test/auth.test.js — unit tests for src/auth.js covering both
 * alosaurus-application-tier HMAC-SHA256 tokens and delegated
 * GET /api/v1/bidder/me verification.
 *
 *   node --test test/auth.test.js
 */
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const crypto = require('node:crypto');
const http = require('node:http');
const {
  verifyBackendToken,
  verifyTokenWithBackend,
  createLoginVerifier,
  issueBackendToken,
} = require('../src/auth');

const SECRET = 'shared-internal-secret';

test('verifyBackendToken accepts exact Go backend HMAC-SHA256 format (RFC3339Nano + offset)', () => {
  const nowMs = Date.parse('2026-12-21T14:00:00Z');
  const raw = Buffer.from('{"b":42,"exp":"2026-12-22T21:00:00.123456789+07:00"}', 'utf8');
  const sig = crypto.createHmac('sha256', SECRET).update(raw).digest();
  const tok = `${raw.toString('base64url')}.${sig.toString('base64url')}`;
  const res = verifyBackendToken(tok, SECRET, nowMs);
  assert.strictEqual(res.ok, true);
  assert.strictEqual(res.userId, 42);
});

test('verifyBackendToken rejects wrong secret, tampered payload, and expired token', () => {
  const nowMs = Date.parse('2026-12-21T14:00:00Z');
  const valid = issueBackendToken(7, SECRET, 60_000, nowMs);

  // Wrong secret
  assert.deepStrictEqual(verifyBackendToken(valid, 'wrong-secret', nowMs),
    { ok: false, code: 4010, message: 'invalid or expired token' });

  // Tampered payload keeping old sig
  const [, sigPart] = valid.split('.');
  const fakePayload = Buffer.from(JSON.stringify({ b: 1, exp: '2099-01-01T00:00:00Z' })).toString('base64url');
  assert.strictEqual(verifyBackendToken(`${fakePayload}.${sigPart}`, SECRET, nowMs).ok, false);

  // Expired
  const expired = issueBackendToken(7, SECRET, -1_000, nowMs);
  assert.strictEqual(verifyBackendToken(expired, SECRET, nowMs).ok, false);
});

test('verifyBackendToken rejects malformed tokens and fails closed without secret', () => {
  assert.strictEqual(verifyBackendToken('abc', '', Date.now()).code, 5030);
  for (const bad of ['', null, 123, 'nodot', '.sig', 'pay.', 'a=b.c=d', 'a'.repeat(5000)]) {
    const res = verifyBackendToken(bad, SECRET);
    assert.strictEqual(res.ok, false);
    assert.strictEqual(res.code, 4010);
  }
  // Signed invalid claims
  const badClaims = [
    { b: 0, exp: '2099-01-01T00:00:00Z' },
    { b: '3', exp: '2099-01-01T00:00:00Z' },
    { b: 3.5, exp: '2099-01-01T00:00:00Z' },
    { b: 3 },
    { b: 3, exp: 'not-a-date' },
  ];
  for (const pl of badClaims) {
    const raw = Buffer.from(JSON.stringify(pl));
    const sig = crypto.createHmac('sha256', SECRET).update(raw).digest();
    const tok = `${raw.toString('base64url')}.${sig.toString('base64url')}`;
    assert.strictEqual(verifyBackendToken(tok, SECRET).ok, false);
  }
});

test('verifyTokenWithBackend delegates GET /api/v1/bidder/me with Bearer header', async () => {
  let seenAuth = null;
  let replyStatus = 200;
  let replyBody = JSON.stringify({ id: 9, status_akun: 'Aktif' });

  const srv = http.createServer((req, res) => {
    assert.strictEqual(req.method, 'GET');
    assert.strictEqual(req.url, '/api/v1/bidder/me');
    seenAuth = req.headers.authorization;
    res.writeHead(replyStatus, { 'Content-Type': 'application/json' }).end(replyBody);
  });
  await new Promise((r) => srv.listen(0, '127.0.0.1', r));
  const url = `http://127.0.0.1:${srv.address().port}`;
  try {
    // Valid token
    const ok = await verifyTokenWithBackend('tok-123', `${url}/`, 2000);
    assert.deepStrictEqual(ok, { ok: true, userId: 9 });
    assert.strictEqual(seenAuth, 'Bearer tok-123');

    // Non-active account statuses (matches auction_service.go allowlist)
    replyStatus = 200;
    replyBody = JSON.stringify({ id: 9, status_akun: 'Suspended' });
    assert.strictEqual((await verifyTokenWithBackend('tok-123', url, 2000)).code, 4003);
    replyBody = JSON.stringify({ id: 9, status_akun: 'Diblokir' });
    assert.strictEqual((await verifyTokenWithBackend('tok-123', url, 2000)).code, 4003);

    // Header-unsafe token rejected with 4010 (not 5030 from fetch throwing)
    assert.strictEqual((await verifyTokenWithBackend('bad\r\ntok', url, 2000)).code, 4010);

    // 401 unauthorized
    replyStatus = 401;
    replyBody = '{"code":401,"message":"invalid"}';
    assert.strictEqual((await verifyTokenWithBackend('bad', url, 2000)).code, 4010);

    // 404 not found
    replyStatus = 404;
    replyBody = '{}';
    assert.strictEqual((await verifyTokenWithBackend('tok', url, 2000)).code, 4040);

    // 500 backend error
    replyStatus = 500;
    replyBody = '{}';
    assert.strictEqual((await verifyTokenWithBackend('tok', url, 2000)).code, 5030);

    // Invalid JSON / missing id
    replyStatus = 200;
    replyBody = '{"id":"not-int"}';
    assert.strictEqual((await verifyTokenWithBackend('tok', url, 2000)).code, 5030);

    // Non-http(s) scheme rejected
    assert.strictEqual((await verifyTokenWithBackend('tok', 'ftp://127.0.0.1:21', 2000)).code, 5030);
  } finally {
    await new Promise((r) => srv.close(r));
  }
});

test('createLoginVerifier prefers backendUrl, falls back to internalSecret, fails closed otherwise', async () => {
  const closed = createLoginVerifier({});
  assert.strictEqual((await closed('anything')).code, 5030);

  const local = createLoginVerifier({ internalSecret: SECRET });
  const tok = issueBackendToken(5, SECRET);
  assert.strictEqual((await local(tok)).userId, 5);

  let called = false;
  const delegated = createLoginVerifier({
    internalSecret: SECRET,
    backendUrl: 'http://backend.local',
    fetchImpl: async (url) => {
      called = true;
      assert.strictEqual(url, 'http://backend.local/api/v1/bidder/me');
      return { ok: true, status: 200, json: async () => ({ id: 12, status_akun: 'Aktif' }) };
    },
  });
  const res = await delegated('opaque-backend-token');
  assert.strictEqual(called, true);
  assert.deepStrictEqual(res, { ok: true, userId: 12 });
});
