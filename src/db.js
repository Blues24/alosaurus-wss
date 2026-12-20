/**
 * db.js — connection pool + ACID transaction helper.
 *
 * Two interchangeable drivers, picked at module load via DB_DRIVER:
 *
 *   DB_DRIVER=mysql2   (default) — production: MySQL/MariaDB pool,
 *   DB_DRIVER=sqlite         — local dev / tests: built-in node:sqlite
 *                               (Node 22.5+), zero extra npm packages.
 *
 * Both drivers expose the same shape this codebase relies on:
 *   query(sql, params)      -> [rows | okPacket, fields]
 *   conn.query(sql, params) -> same, on a dedicated connection
 *   tx(fn)                  -> BEGIN / commit / rollback wrapper
 *
 * The SQLite driver is a thin shim that normalises MySQL-dialect SQL
 * into SQLite (see SQLiteClient._translate below), so the exact same
 * handler/engine code runs against either backend. FOR UPDATE is a
 * no-op under SQLite because its write path is already serialised by
 * the single-writer model; row-level locking semantics are only
 * meaningful on the MySQL driver.
 *
 * The MySQL pool is sized for the 45–75 MB RAM target: 4 connections
 * by default. Bump DB_POOL_SIZE if bid concurrency demands it.
 */
'use strict';

const driver = (process.env.DB_DRIVER || 'mysql2').toLowerCase();

/* ------------------------------------------------------------------
 * SQLite driver (node:sqlite, no dependencies)
 * ------------------------------------------------------------------ */
class SQLiteClient {
  constructor(file = ':memory:') {
    const { DatabaseSync } = require('node:sqlite');
    this.db = new DatabaseSync(file);
    this.db.exec('PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;');
    this.conn = {
      query: (sql, p) => this.query(sql, p || []),
      exec:  (sql)    => this.exec(sql),
    };
    this.tx = makeTx(() => this.conn);
  }

  /** Normalise a single query. Mirrors the pool.query() shape. */
  async query(sql, params = []) {
    const p = params || [];
    const t = this._translate(sql);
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

  exec(sql) { this.db.exec(this._translate(sql)); return this; }
  close() { try { this.db.close(); } catch (_) {} }

  /**
   * Strip / rewrite MySQL-dialect clauses that SQLite rejects:
   *   " ... FOR UPDATE"                   -> dropped (single writer)
   *   " INSERT IGNORE INTO"               -> " INSERT OR IGNORE INTO"
   *   " IFNULL(x, y)"                      -> " COALESCE(x, y)"
   *   " NOW()"                             -> " CURRENT_TIMESTAMP"
   *   " CURRENT_TIMESTAMP(3)"              -> " CURRENT_TIMESTAMP"
   *   " TIMESTAMP(3)" columns              -> " TIMESTAMP"
   *   " ENUM('a','b')"                     -> " TEXT CHECK (col IN ('a','b'))"
   *   " DECIMAL(p,s)"                       -> " REAL" (no DECIMAL in SQLite)
   *   " TINYINT(1)" / " TINYINT"          -> " INTEGER"
   *   " INT UNSIGNED"                       -> " INTEGER"
   *   " ON UPDATE CURRENT_TIMESTAMP"       -> dropped
   *   " ENGINE=InnoDB" / " CHARACTER SET"  -> dropped
   *   FK CONSTRAINT clauses                -> kept (valid in SQLite)
   */
  _translate(sql) {
    let s = String(sql);
    s = s.replace(/\s+FOR\s+UPDATE/gi, '');
    s = s.replace(/INSERT\s+IGNORE\s+INTO/gi, 'INSERT OR IGNORE INTO');
    s = s.replace(/IFNULL\s*\(/gi, 'COALESCE(');
    s = s.replace(/CURRENT_TIMESTAMP\(3\)/gi, 'CURRENT_TIMESTAMP');
    s = s.replace(/\bNOW\(\)/gi, 'CURRENT_TIMESTAMP');
    s = s.replace(/TIMESTAMP\(3\)/gi, 'TIMESTAMP');
    s = s.replace(/\bENUM\s*\(([^)]*)\)/gi, (_, vals) => `TEXT CHECK (col IN (${vals}))`);
    s = s.replace(/\bDECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\)/gi, 'REAL');
    s = s.replace(/\bTINYINT\s*\(\s*\d+\s*\)/gi, 'INTEGER');
    s = s.replace(/\bINT\s+UNSIGNED/gi, 'INTEGER');
    s = s.replace(/\bUNSIGNED\b/g, '');
    s = s.replace(/ON\s+UPDATE\s+CURRENT_TIMESTAMP/gi, '');
    s = s.replace(/ENGINE\s*=\s*\w+/gi, '');
    s = s.replace(/CHARACTER\s+SET\s+\w+/gi, '');
    s = s.replace(/\bCOLLATE\s+\w+/gi, '');
    return s;
  }
}

/**
 * Transaction helper. Works for any {query, exec} object that
 * supports BEGIN/COMMIT/ROLLBACK as plain SQL (SQLite) — the
 * MySQL path below uses the native pool transaction API instead.
 */
function makeTx(connFactory) {
  return async function tx(fn) {
    const conn = connFactory();
    try {
      await conn.exec('BEGIN');
      const result = await fn(conn);
      await conn.exec('COMMIT');
      return result;
    } catch (err) {
      try { await conn.exec('ROLLBACK'); } catch (_) { /* conn dead */ }
      throw err;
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
  // query(): translate once, then bind.
  // node:sqlite prepare() is cheap; caching not needed at this scale.
  query = async (sql, params = []) => {
    const t = cli._translate(sql);
    if (/^\s*(SELECT|PRAGMA)/i.test(t)) {
      const stmt = cli.db.prepare(t);
      const p = params || [];
      return [stmt.all(...p), []];
    }
    const stmt = cli.db.prepare(t);
    const res = stmt.run(...(params || []));
    return [
      { insertId: Number(res.lastInsertRowid) || 0,
        affectedRows: Number(res.changes) || 0 },
      [],
    ];
  };
  // conn: used by tx() — same translate + bind, dedicated to one tx
  const conn = {
    query: async (sql, params = []) => {
      const t = cli._translate(sql);
      if (/^\s*(SELECT|PRAGMA)/i.test(t)) {
        const stmt = cli.db.prepare(t);
        return [stmt.all(...(params || [])), []];
      }
      const stmt = cli.db.prepare(t);
      const res = stmt.run(...(params || []));
      return [
        { insertId: Number(res.lastInsertRowid) || 0,
          affectedRows: Number(res.changes) || 0 },
        [],
      ];
    },
    exec: (sql) => { cli.db.exec(cli._translate(sql)); return conn; },
  };
  // tx(): BEGIN / COMMIT / ROLLBACK on the shared connection.
  // SQLite's single-writer model means this is safe — no concurrent writes.
  tx = async function tx(fn) {
    await conn.exec('BEGIN');
    try {
      const result = await fn(conn);
      await conn.exec('COMMIT');
      return result;
    } catch (err) {
      try { await conn.exec('ROLLBACK'); } catch (_) {}
      throw err;
    }
  };
  close = async () => cli.close();
} else {
  const mysql = require('mysql2/promise');
  pool = mysql.createPool({
    host:     process.env.DB_HOST     || '127.0.0.1',
    port:     Number(process.env.DB_PORT) || 3306,
    user:     process.env.DB_USER     || 'alosaurus',
    password: process.env.DB_PASSWORD || 'change_me',
    database: process.env.DB_NAME     || 'alosaurus',
    waitForConnections: true,
    queueLimit: 0,
    connectionLimit: Number(process.env.DB_POOL_SIZE) || 4,
    charset: 'utf8mb4',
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
    const t = setTimeout(() => { try { pool.pool.closeAllConnections(); } catch (_) {} }, timeoutMs);
    try { await pool.end(); } catch (_) { /* pool already closed */ }
    clearTimeout(t);
  };
}

module.exports = { pool, query, tx, close, _driver: driver };
