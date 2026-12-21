/**
 * timeutil.js — shared DATETIME <-> epoch helpers. Lives in its own
 * module (required by both handlers.js and auctionEngine.js) so the
 * two never have to require each other.
 */
'use strict';

/**
 * Parse a DB timestamp to epoch ms.
 *
 * Both drivers return DATETIME as a string. MySQL DATETIME is a
 * wall-clock value in the server's session timezone (UTC on a
 * correctly configured production host), so a bare
 * 'YYYY-MM-DD HH:MM:SS' string is parsed explicitly as UTC.
 * ISO-8601 strings (e.g. SQLite DATETIME('now') or toISOString
 * output) carry their own offset and are parsed as-is.
 *
 * @param {string|number|Date|null} v
 * @returns {number|null}
 */
function dbTimeToMs(v) {
  if (v == null) return null;
  if (v instanceof Date) return v.getTime();
  const s = String(v).trim();
  // 'YYYY-MM-DD HH:MM:SS' (MySQL DATETIME) -> treat as UTC.
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(s)) {
    const t = Date.parse(s.replace(' ', 'T') + 'Z');
    return Number.isFinite(t) ? t : null;
  }
  // ISO 8601 with offset (or bare -> assume UTC): respect embedded offset.
  const t = Date.parse(s);
  return Number.isFinite(t) ? t : null;
}

/**
 * Format epoch ms for a DATETIME column. MySQL DATETIME and SQLite
 * TEXT both accept 'YYYY-MM-DD HH:MM:SS' — no 'T', no ms, no 'Z'.
 * Emits UTC to stay consistent with dbTimeToMs and with a UTC
 * session-timezone production DB.
 *
 * @param {number|null} ms
 * @returns {string|null}
 */
function msToDbTime(ms) {
  if (ms == null || !Number.isFinite(ms)) return null;
  const d = new Date(ms);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ` +
         `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`;
}

module.exports = { dbTimeToMs, msToDbTime };
