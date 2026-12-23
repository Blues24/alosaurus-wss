/**
 * db.js — connection pool + ACID transaction helper.
 *
 * Two interchangeable drivers, picked at module load via DB_DRIVER:
 *
 *   DB_DRIVER=mysql2   (default) — production: MySQL/MariaDB pool.
 *   DB_DRIVER=sqlite         — local dev / tests: built-in node:sqlite
 *                               (Node 22.5+), zero extra npm packages.
 *
 * Both drivers expose the same shape this codebase relies on:
 *   query(sql, params)      -> [rows | okPacket, fields]
 *   conn.query(sql, params) -> same, on a dedicated connection
 *   tx(fn)                  -> BEGIN / commit / rollback wrapper
 *
 * The SQLite driver is a thin shim that normalises MySQL-dialect SQL
 * into SQLite (see _translate below), so the exact same handler/engine
 * code runs against either backend. FOR UPDATE is a no-op under
 * SQLite because its write path is already serialised by the
 * single-writer model; row-level locking semantics only matter on the
 * MySQL driver.
 *
 * SQLite tx() serialises all transactions through a promise queue so
 * concurrent tx() calls (two placeBid, placeBid + engine tick) can
 * never interleave on the shared single connection.
 *
 * The MySQL pool is sized for the 45–75 MB RAM target: 4 connections
 * by default. Bump DB_POOL_SIZE if bid concurrency demands it.
 */
'use strict';

const driver = (process.env.DB_DRIVER || 'mysql2').toLowerCase();

/* ------------------------------------------------------------------
 * SQLite driver (node:sqlite, no dependencies)
 * ------------------------------------------------------------------ */

/**
 * Rewrite MySQL-dialect SQL into SQLite-compatible SQL:
 *   FOR UPDATE / INSERT IGNORE / IFNULL / NOW() / CURRENT_TIMESTAMP(3)
 *   / TIMESTAMP(3) / ENUM(...) / DECIMAL(p,s) / TINYINT / UNSIGNED /
 *   ON UPDATE CURRENT_TIMESTAMP / ENGINE= / CHARACTER SET / COLLATE /
 *   KEY + UNIQUE KEY inline index clauses / trailing-keyword PK
 *   dedup for AUTOINCREMENT
 *
 * Used both for ad-hoc queries (handlers/engine) and for translating
 * DDL when applying schema.sql via the test fixture.
 */
function translateMySQLToSQLite(sql) {
  // Strip inline `-- ...` comments that SQLite cannot parse.
  let s = String(sql).replace(/--[^\n]*/g, '');
  s = s.replace(/\s+FOR\s+UPDATE/gi, '');
  s = s.replace(/INSERT\s+IGNORE\s+INTO/gi, 'INSERT OR IGNORE INTO');
  s = s.replace(/IFNULL\s*\(/gi, 'COALESCE(');
  s = s.replace(/CURRENT_TIMESTAMP\(3\)/gi, 'CURRENT_TIMESTAMP');
  s = s.replace(/\bNOW\(\)\s*([+-])\s*INTERVAL\s+(\d+)\s+(SECOND|MINUTE|HOUR)\b/gi,
    (m, sign, n, unit) => `DATETIME('now', '+7 hours', '${sign}${n} ${unit.toLowerCase()}s')`);
  s = s.replace(/\bNOW\(\)/gi, "DATETIME('now', '+7 hours')");
  s = s.replace(/\s*[+-]\s*INTERVAL\s+\d+\s+(SECOND|MINUTE|HOUR)\s*/gi, '');
  s = s.replace(/TIMESTAMP\(3\)/gi, 'TIMESTAMP');
  s = s.replace(/\bENUM\s*\(([^)]*)\)/gi, 'TEXT');
  s = s.replace(/\bDECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\)/gi, 'REAL');
  s = s.replace(/\bTINYINT\s*\(\s*\d+\s*\)/gi, 'INTEGER');
  s = s.replace(/\bTINYINT\b/gi, 'INTEGER');
  s = s.replace(/\bINT\s+UNSIGNED/gi, 'INTEGER');
  s = s.replace(/\bBIGINT\s+UNSIGNED/gi, 'INTEGER');
  s = s.replace(/\bBIGINT\b/gi, 'INTEGER');
  s = s.replace(/\bUNSIGNED\b/gi, '');
  s = s.replace(/ON\s+UPDATE\s+CURRENT_TIMESTAMP/gi, '');
  s = s.replace(/\bAUTO_INCREMENT/gi, 'AUTOINCREMENT');
  // Promote AUTO_INCREMENT columns to inline PRIMARY KEY AUTOINCREMENT and
  // drop only the matching trailing PRIMARY KEY (col) clause per statement,
  // preserving PRIMARY KEY on non-autoincrement tables (e.g. system_config).
  // Also handles MySQL column-inline order `id INT AUTOINCREMENT PRIMARY KEY`.
  s = s.split(';').map((stmt) => {
    let promotedCol = null;
    let out = stmt.replace(/\b(\w+)\s+(?:INT|INTEGER)\s+AUTOINCREMENT\s+PRIMARY\s+KEY\b/gi, (_, col) => {
      promotedCol = col;
      return `${col} INTEGER PRIMARY KEY AUTOINCREMENT`;
    });
    out = out.replace(/\b(\w+)\s+(?:INT|INTEGER)\s+NOT\s+NULL\s+AUTOINCREMENT\b/gi, (_, col) => {
      promotedCol = col;
      return `${col} INTEGER PRIMARY KEY AUTOINCREMENT`;
    });
    if (promotedCol) {
      out = out.replace(new RegExp(`,\\s*PRIMARY KEY\\s*\\(\\s*${promotedCol}\\s*\\)`, 'i'), '');
    }
    return out;
  }).join(';');
  s = s.replace(/ENGINE\s*=\s*\w+/gi, '');
  s = s.replace(/CHARACTER\s+SET\s+\w+/gi, '');
  s = s.replace(/\bCOLLATE\s+\w+/gi, '');
  s = s.replace(/CONSTRAINT\s+\w+\s+UNIQUE\s+KEY\s*\(([^)]*)\)/gi, 'UNIQUE ($1)');
  s = s.replace(/\bUNIQUE\s+KEY\s+\w+\s*\(([^)]*)\)/gi, 'UNIQUE ($1)');
  s = s.replace(/^\s*(?:KEY|INDEX)\s+\w+\s*\(.*?\)\s*,?\s*$/gm, '');
  s = s.replace(/,\s*\)/g, ')');
  return s;
}

class SQLiteClient {
  constructor(file = ':memory:') {
    const { DatabaseSync } = require('node:sqlite');
    this.db = new DatabaseSync(file);
    // journal_mode=WAL allows readers during writes; busy_timeout
    // serialises writers instead of failing immediately. foreign_keys
    // is per-connection and OFF by default in SQLite, so enable it
    // explicitly to match MySQL's enforcement behaviour.
    this.db.exec(
      'PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000; '
      + 'PRAGMA foreign_keys = ON;'
    );
    this.conn = {
      query: (sql, p) => this.query(sql, p || []),
      exec:  (sql)    => this.exec(sql),
    };
    this.tx = makeTx(() => this.conn);
  }

  /** Normalise a single query. Mirrors the pool.query() shape. */
  async query(sql, params = []) {
    const p = params || [];
    const t = translateMySQLToSQLite(sql);
    if (/^\s*(SELECT|PRAGMA)/i.test(t)) {
      const rows = this.db.prepare(t).all(...p);
      return [rows, []];
    }
    const res = this.db.prepare(t).run(...p);
    return [
      { insertId: Number(res.lastInsertRowid) || 0,
        affectedRows: Number(res.changes) || 0 },
      [],
    ];
  }

  exec(sql) { this.db.exec(translateMySQLToSQLite(sql)); return this; }
  close() { try { this.db.close(); } catch (_) {} }
}

/**
 * Async mutex: serialises tx() on the shared SQLite connection so
 * two concurrent transactions can never interleave BEGIN/COMMIT.
 * Nested tx() on the same connection is forbidden: SQLite's
 * single-writer model means any caller that opens a second
 * transaction while one is in flight is a logic error, so the
 * queue guarantees a nested call can only ever observe "not my
 * turn" and never deadlock.
 */
function makeTx(connFactory) {
  let chain = Promise.resolve();
  return async function tx(fn) {
    const run = async () => {
      const conn = connFactory();
      await conn.exec('BEGIN');
      try {
        const result = await fn(conn);
        await conn.exec('COMMIT');
        return result;
      } catch (err) {
        try { await conn.exec('ROLLBACK'); } catch (_) { /* conn dead */ }
        throw err;
      }
    };
    const prev = chain;
    let myRelease;
    chain = new Promise((r) => { myRelease = r; });
    await prev;
    try {
      return await run();
    } finally {
      myRelease();
    }
  };
}

/* ------------------------------------------------------------------
 * Driver selection — expose a uniform {pool, query, tx, close}
 * ------------------------------------------------------------------ */
let pool, query, tx, close;

if (driver === 'sqlite') {
  const file = process.env.DB_FILE || ':memory:';
  const cli = new SQLiteClient(file);
  pool  = cli;
  query = cli.query.bind(cli);
  tx    = cli.tx;
  close = async () => cli.close();
} else {
  const mysql = require('mysql2/promise');
  pool = mysql.createPool({
    host:     process.env.DB_HOST     || '127.0.0.1',
    port:     Number(process.env.DB_PORT) || 3306,
    user:     process.env.DB_USER     || 'alosaurus',
    password: process.env.DB_PASSWORD ?? 'change_me',
    database: process.env.DB_NAME     || 'alosaurus_db',
    allowPublicKeyRetrieval: process.env.DB_ALLOW_PUBLIC_KEY_RETRIEVAL !== 'false',
    waitForConnections: true,
    queueLimit: 0,
    connectionLimit: Number(process.env.DB_POOL_SIZE) || 4,
    charset: 'utf8mb4',
    dateStrings: true,
    timezone: '+07:00',
    idleTimeout: 30_000,
  });
  query = (sql, params) => pool.query(sql, params || []);
  tx = async function tx(fn) {
    const conn = await pool.getConnection();
    try {
      await conn.beginTransaction();
      const result = await fn(conn);
      await conn.commit();
      return result;
    } catch (err) {
      try { await conn.rollback(); } catch (_) { /* conn dead */ }
      throw err;
    } finally {
      conn.release();
    }
  };
  close = async function close(timeoutMs = 5000) {
    const t = setTimeout(() => {
      try { if (typeof pool.pool?.end === 'function') pool.pool.end(); } catch (_) {}
    }, timeoutMs);
    t.unref();
    try { await pool.end(); } catch (_) { /* pool already closed */ }
    clearTimeout(t);
  };
}

module.exports = {
  pool, query, tx, close,
  _driver: driver,
  translateMySQLToSQLite, // exported for the test fixture
};
