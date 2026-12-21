/**
 * timeutil.js — shared DATETIME <-> epoch helpers. Lives in its own
 * module (required by both handlers.js and auctionEngine.js) so the
 * two never have to require each other.
 *
 * Uses Asia/Jakarta (fixed UTC+07:00, no DST) as the DB wall-clock
 * timezone so the Node server, MariaDB session, and SQLite tests agree
 * regardless of the host's TZ setting.
 */
'use strict';

const DB_OFFSET = '+07:00';
const DB_OFFSET_MS = 7 * 60 * 60 * 1000;

/**
 * Parse a DB timestamp to epoch ms.
 *
 * Both drivers return DATETIME as a string in Asia/Jakarta (+07:00).
 * A bare 'YYYY-MM-DD HH:MM:SS' string is parsed explicitly with
 * +07:00. ISO-8601 strings carrying their own offset (or 'Z') are
 * respected as-is.
 *
 * @param {string|number|Date|null} v
 * @returns {number|null}
 */
function dbTimeToMs(v) {
  if (v == null) return null;
  if (v instanceof Date) return v.getTime();
  const s = String(v).trim();
  // 'YYYY-MM-DD HH:MM:SS' (MySQL/SQLite DATETIME) -> Asia/Jakarta (+07:00).
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?$/.test(s)) {
    const t = Date.parse(s.replace(' ', 'T') + DB_OFFSET);
    return Number.isFinite(t) ? t : null;
  }
  // ISO 8601 with offset / Z: respect embedded offset.
  const t = Date.parse(s);
  return Number.isFinite(t) ? t : null;
}

/**
 * Format epoch ms for a DATETIME column. MySQL DATETIME and SQLite
 * TEXT both accept 'YYYY-MM-DD HH:MM:SS' — no 'T', no ms, no offset.
 * Emits Asia/Jakarta (+07:00) wall-clock time to stay consistent with
 * dbTimeToMs.
 *
 * @param {number|null} ms
 * @returns {string|null}
 */
function msToDbTime(ms) {
  if (ms == null || !Number.isFinite(ms)) return null;
  const d = new Date(ms + DB_OFFSET_MS);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ` +
         `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`;
}

module.exports = { dbTimeToMs, msToDbTime, DB_OFFSET };
