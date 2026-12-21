/**
 * auth.js — verifies login tokens issued by alosaurus-application-tier.
 *
 * The Go backend (POST /api/v1/auth/login) authenticates users and
 * mints stateless HMAC-SHA256 tokens signed with INTERNAL_SECRET:
 *
 *   base64url(rawJSON) + "." + base64url(HMAC-SHA256(rawJSON, INTERNAL_SECRET))
 *   where rawJSON = {"b": <bidderID int>, "exp": "<RFC3339 timestamp>"}
 *
 * Note: HMAC is computed over the decoded raw JSON bytes (not the
 * base64url string), matching internal/service/auth_service.go.
 *
 * Modes:
 *   1. BACKEND_URL set     -> delegates verification directly to the
 *                             Go backend via GET /api/v1/bidder/me
 *                             (Authorization: Bearer <token>).
 *   2. INTERNAL_SECRET set -> verifies the backend's HMAC-SHA256 token
 *                             locally (timing-safe, expiry checked).
 *   3. Neither set         -> fail-closed (returns 5030).
 */
'use strict';

const crypto = require('crypto');

const B64URL_RE = /^[A-Za-z0-9_-]+$/;
const TOKEN_HEADER_RE = /^[\x21-\x7e]+$/;
const MAX_TOKEN_LEN = 4096;

function isPosSafeInt(v) {
  return typeof v === 'number' && Number.isSafeInteger(v) && v > 0;
}

/**
 * Verify a token issued by alosaurus-application-tier's AuthService.
 * @param {string} token
 * @param {string} secret — shared INTERNAL_SECRET
 * @param {number} [nowMs] — injectable clock for tests
 * @returns {{ ok: true, userId: number, expMs: number } | { ok: false, code: number, message: string }}
 */
function verifyBackendToken(token, secret, nowMs = Date.now()) {
  if (!secret || typeof secret !== 'string') {
    return { ok: false, code: 5030, message: 'auth not configured' };
  }
  if (typeof token !== 'string' || !token || token.length > MAX_TOKEN_LEN) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  const dot = token.lastIndexOf('.');
  if (dot <= 0 || dot === token.length - 1) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  const payloadB64 = token.slice(0, dot);
  const sigB64 = token.slice(dot + 1);
  if (!B64URL_RE.test(payloadB64) || !B64URL_RE.test(sigB64)) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }

  let raw, sig;
  try {
    raw = Buffer.from(payloadB64, 'base64url');
    sig = Buffer.from(sigB64, 'base64url');
  } catch (_) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }

  const expected = crypto.createHmac('sha256', secret).update(raw).digest();
  if (sig.length !== expected.length || !crypto.timingSafeEqual(sig, expected)) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }

  let payload;
  try {
    payload = JSON.parse(raw.toString('utf8'));
  } catch (_) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }

  if (!isPosSafeInt(payload.b)) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  if (typeof payload.exp !== 'string') {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  const expMs = Date.parse(payload.exp);
  if (!Number.isFinite(expMs) || nowMs > expMs) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }

  return { ok: true, userId: payload.b, expMs };
}

/**
 * Hand token verification directly over to alosaurus-application-tier:
 *   GET {backendUrl}/api/v1/bidder/me
 *   Authorization: Bearer <token>
 */
async function verifyTokenWithBackend(token, backendUrl, timeoutMs = 3000, fetchImpl = fetch) {
  if (typeof token !== 'string' || !token || token.length > MAX_TOKEN_LEN || !TOKEN_HEADER_RE.test(token)) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  const base = String(backendUrl || '').replace(/\/+$/, '');
  let endpoint;
  try {
    endpoint = new URL(`${base}/api/v1/bidder/me`);
    if (endpoint.protocol !== 'http:' && endpoint.protocol !== 'https:') {
      return { ok: false, code: 5030, message: 'auth backend misconfigured' };
    }
  } catch (_) {
    return { ok: false, code: 5030, message: 'auth backend misconfigured' };
  }

  let res;
  try {
    res = await fetchImpl(endpoint.toString(), {
      method: 'GET',
      headers: { Authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (_) {
    return { ok: false, code: 5030, message: 'auth backend unavailable' };
  }

  if (res.status === 401 || res.status === 403) {
    return { ok: false, code: 4010, message: 'invalid or expired token' };
  }
  if (res.status === 404) {
    return { ok: false, code: 4040, message: 'user not found' };
  }
  if (!res.ok) {
    return { ok: false, code: 5030, message: 'auth backend unavailable' };
  }

  let body;
  try {
    body = await res.json();
  } catch (_) {
    return { ok: false, code: 5030, message: 'invalid auth backend response' };
  }
  if (!body || typeof body !== 'object' || !isPosSafeInt(body.id)) {
    return { ok: false, code: 5030, message: 'invalid auth backend response' };
  }
  if (typeof body.status_akun === 'string' && body.status_akun.trim() !== '' &&
      body.status_akun.trim().toLowerCase() !== 'aktif') {
    return { ok: false, code: 4003, message: 'user deactivated' };
  }

  return { ok: true, userId: body.id };
}

/**
 * Build an async login verifier. Prefers delegating to BACKEND_URL
 * when configured; otherwise verifies the backend's HMAC-SHA256 token
 * locally using INTERNAL_SECRET. Fails closed when neither is set.
 */
function createLoginVerifier({
  internalSecret = '',
  backendUrl = '',
  timeoutMs = 3000,
  fetchImpl = fetch,
} = {}) {
  const url = String(backendUrl || '').trim();
  const secret = String(internalSecret || '');

  if (url) {
    return async (token) => verifyTokenWithBackend(token, url, timeoutMs, fetchImpl);
  }
  if (secret) {
    return async (token) => verifyBackendToken(token, secret);
  }
  return async () => ({ ok: false, code: 5030, message: 'auth not configured' });
}

/** Helper used by tests to mint a token in the exact Go backend format. */
function issueBackendToken(bidderId, secret, ttlMs = 60_000, nowMs = Date.now()) {
  const raw = Buffer.from(JSON.stringify({
    b: bidderId,
    exp: new Date(nowMs + ttlMs).toISOString(),
  }), 'utf8');
  const sig = crypto.createHmac('sha256', secret).update(raw).digest();
  return `${raw.toString('base64url')}.${sig.toString('base64url')}`;
}

module.exports = {
  verifyBackendToken,
  verifyTokenWithBackend,
  createLoginVerifier,
  issueBackendToken,
};
