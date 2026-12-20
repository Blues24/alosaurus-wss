/**
 * db.js — mysql2/promise pool + ACID transaction helper.
 *
 * Zero ORM. One pool for the whole process. All queries in this
 * backend go through query() or tx() below so connection lifecycle
 * stays in one place.
 *
 * The pool is sized for the 45–75 MB RAM target: 4 connections
 * by default. Bump DB_POOL_SIZE if bid concurrency demands it.
 */
'use strict';

const mysql = require('mysql2/promise');

const pool = mysql.createPool({
  host:     process.env.DB_HOST     || '127.0.0.1',
  port:     Number(process.env.DB_PORT) || 3306,
  user:     process.env.DB_USER     || 'alosaurus',
  password: process.env.DB_PASSWORD || 'change_me',
  database: process.env.DB_NAME     || 'alosaurus',
  waitForConnections: true,
  queueLimit: 0,
  connectionLimit: Number(process.env.DB_POOL_SIZE) || 4,
  charset: 'utf8mb4',
  // Keep the pool from holding idle connections open forever.
  idleTimeout: 30_000,
});

/**
 * Run a single query. Returns [rows, fields] for SELECT,
 * OkPacket for INSERT/UPDATE/DELETE.
 */
async function query(sql, params) {
  return pool.query(sql, params);
}

/**
 * Run N queries on one pooled connection, atomically.
 * Pass an async function that receives a dedicated connection.
 * Commits on return, rolls back on throw.
 *
 * Usage:
 *   await tx(async (c) => {
 *     await c.query('UPDATE auctions SET ... WHERE id = ? FOR UPDATE', [id]);
 *     ...
 *   });
 */
async function tx(fn) {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const result = await fn(conn);
    await conn.commit();
    return result;
  } catch (err) {
    try { await conn.rollback(); } catch (_) { /* conn already dead */ }
    throw err;
  } finally {
    conn.release();
  }
}

/**
 * Close the pool. Call from graceful shutdown.
 * Waits up to `timeoutMs` for in-flight queries to drain.
 */
async function close(timeoutMs = 5000) {
  const t = setTimeout(() => {
    pool.pool.closeAllConnections();
  }, timeoutMs);
  try {
    await pool.end();
  } catch (_) { /* pool already closed */ }
  clearTimeout(t);
}

module.exports = { pool, query, tx, close };
