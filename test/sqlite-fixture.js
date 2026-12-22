/**
 * test/sqlite-fixture.js
 *
 * Loads the project's real schema.sql, translates the DDL to
 * SQLite via the shared translator in src/db.js, applies it to an
 * in-memory (or file) SQLite database, and exposes helpers for
 * tests. No npm deps; runs on node:sqlite.
 *
 *   const { openTestDb, applySchema, getDb } = require('./sqlite-fixture');
 *   openTestDb();            // sets DB_DRIVER=sqlite, :memory:
 *   applySchema();           // creates all 12 tables + seed
 */
'use strict';

const fs   = require('fs');
const path = require('path');

let db = null;        // shared SQLiteClient (db.js pool)
let dbModule = null;  // lazily loaded db.js (sqlite driver)

function openTestDb(file = ':memory:') {
  // Clear cached db.js / handlers / engine so the DB_DRIVER switch
  // (sqlite vs mysql2) takes effect even when the test imports
  // handlers.js before the fixture runs.
  for (const m of ['../src/db.js', '../src/handlers.js', '../src/auctionEngine.js']) {
    try { delete require.cache[require.resolve(m)]; } catch (_) {}
  }
  process.env.DB_DRIVER = 'sqlite';
  process.env.DB_FILE   = file;
  dbModule = require('../src/db.js');
  db = dbModule.pool; // SQLiteClient instance
  return db;
}

/**
 * Read schema.sql, strip MySQL session statements and comment lines,
 * translate each statement, and execute it on the open DB.
 */
function applySchema() {
  const raw = fs.readFileSync(
    path.join(__dirname, '..', 'schema.sql'), 'utf8');

  // Strip `--` comment lines and MySQL session statements, then split
  // on ';'. db.exec() handles the DDL dialect translation internally.
  const statements = raw
    .split('\n')
    .filter(line => !/^\s*--/.test(line))
    .join('\n')
    .split(';')
    .map(s => s.trim())
    .filter(s => s && !/^(SET NAMES|SET FOREIGN_KEY|CREATE DATABASE|USE\s+)/i.test(s));

  for (const stmt of statements) {
    if (!stmt.trim()) continue;
    try {
      // db.exec() translates the MySQL DDL to SQLite internally.
      db.exec(stmt);
    } catch (e) {
      console.error('[applySchema] failed:', e.message,
        '\n--- stmt ---\n', stmt.slice(0, 400));
      throw e;
    }
  }
}

module.exports = { openTestDb, applySchema, getDb: () => db };
