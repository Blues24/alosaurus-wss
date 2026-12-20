/**
 * test/sqlite-fixture.js
 *
 * Loads the project's real schema.sql, translates the DDL to
 * SQLite syntax, applies it to an in-memory SQLite database, and
 * exposes helpers for tests. No npm deps; runs on node:sqlite.
 *
 *   const { openTestDb, applySchema, db } = require('./sqlite-fixture');
 *   openTestDb();            // sets DB_DRIVER=sqlite, :memory:
 *   await applySchema();    // creates all 12 tables + seed
 */
'use strict';

const fs   = require('fs');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');

let db = null;        // shared in-memory SQLite connection
let dbModule = null;  // lazily loaded db.js (sqlite driver)

function openTestDb(file = ':memory:') {
  process.env.DB_DRIVER = 'sqlite';
  process.env.DB_FILE   = file;
  dbModule = require('../src/db.js');
  db = dbModule.pool; // SQLiteClient instance
  return db;
}

/**
 * Read schema.sql, strip MySQL-only statements that SQLite
 * can't parse, translate the DDL, and execute it.
 *
 * Strips:
 *   SET NAMES / SET FOREIGN_KEY_CHECKS (MySQL session vars)
 *   ENGINE=InnoDB suffixes
 *   ENUM(...) -> TEXT (SQLite has no ENUM; CHECK constraint kept
 *     only when trivially convertible, otherwise dropped)
 *   ON UPDATE CURRENT_TIMESTAMP
 *   UNSIGNED on INT columns
 */
function applySchema() {
  const raw = fs.readFileSync(path.join(__dirname, '..', 'schema.sql'), 'utf8');

  // Split into statements on ';'-at-end-of-line, preserving INSERT ... VALUES
  // blocks that may contain ';' inside (our seed uses single-line VALUES,
  // so splitting on '\n;\n' or bare ';' outside quotes is safe here).
  const rawCleaned = raw
    .split('\n')
    .filter(line => !/^\s*--/.test(line))   // strip SQL line comments
    .join('\n');

  const statements = rawCleaned
    .split(';')
    .map(s => s.trim())
    .filter(s => s && !/^\s*(SET NAMES|SET FOREIGN_KEY)/.test(s));

  for (const stmt of statements) {
    const s = translateDDL(stmt);
    if (!s.trim()) continue;
    try {
      db.exec(s);
    } catch (e) {
      console.error('[applySchema] failed:', e.message, '\n--- stmt ---\n', s.slice(0, 400));
      throw e;
    }
  }
}

function translateDDL(s) {
  s = s.replace(/\s+FOR\s+UPDATE/gi, '');
  s = s.replace(/ENGINE\s*=\s*\w+/gi, '');
  s = s.replace(/CHARACTER\s+SET\s+\w+/gi, '');
  s = s.replace(/\bCOLLATE\s+\w+/gi, '');
  s = s.replace(/ON\s+UPDATE\s+CURRENT_TIMESTAMP/gi, '');
  s = s.replace(/\bINT\s+UNSIGNED/gi, 'INTEGER');
  s = s.replace(/\bBIGINT\s+UNSIGNED/gi, 'INTEGER');
  s = s.replace(/\bTINYINT\s*\(\s*1\s*\)/gi, 'INTEGER');
  s = s.replace(/\bTINYINT\s*\(\s*\d+\s*\)/gi, 'INTEGER');
  s = s.replace(/\bDECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\)/gi, 'REAL');
  s = s.replace(/\bAUTO_INCREMENT/gi, 'AUTOINCREMENT');
  // SQLite: AUTOINCREMENT is only valid on "INTEGER PRIMARY KEY" columns.
  // Convert "INTEGER NOT NULL AUTOINCREMENT" to "INTEGER PRIMARY KEY AUTOINCREMENT".
  s = s.replace(/(id\s+)INTEGER\s+NOT\s+NULL\s+AUTOINCREMENT/gi, '$1INTEGER PRIMARY KEY AUTOINCREMENT');
  // Now drop the trailing table-level PK constraint for single-column PKs
  // (already embedded in the column def above). Multi-column PKs stay.
  s = s.replace(/,\s*PRIMARY KEY\s*\(\s*\w+\s*\)/g, '');
  s = s.replace(/\bUNSIGNED\b/g, '');
  s = s.replace(/CURRENT_TIMESTAMP\(3\)/gi, 'CURRENT_TIMESTAMP');
  s = s.replace(/\bNOW\(\)/gi, 'CURRENT_TIMESTAMP');
  s = s.replace(/\s*\+\s*INTERVAL\s+\d+\s+SECOND\s*/g, '');
  s = s.replace(/IFNULL\s*\(/gi, 'COALESCE(');
  s = s.replace(/INSERT\s+IGNORE\s+INTO/gi, 'INSERT OR IGNORE INTO');
  // ENUM('a','b',...) -> TEXT  (drop the CHECK; our seed values match)
  s = s.replace(/\bENUM\s*\(([^)]*)\)/gi, 'TEXT');
  // DATETIME / TIMESTAMP -> TEXT (SQLite stores as ISO string)
  s = s.replace(/\bDATETIME\b/g, 'TEXT');
  s = s.replace(/\bTIMESTAMP\b/g, 'TEXT');
  // Drop MySQL index clauses that SQLite handles implicitly via PK/UNIQUE
  // SQLite does NOT support inline KEY inside CREATE TABLE:
  s = s.replace(/^\s*KEY\s+\w+\s*\(.*?\)\s*,?\s*$/gm, '');
  s = s.replace(/^\s*UNIQUE\s+KEY\s+\w+\s*\(.*?\)\s*,?\s*$/gm, '');
  // "KEY idx_name (col)"  ->  dropped (SQLite has no inline KEY, use CREATE INDEX)
  s = s.replace(/^\s*KEY\s+\w+\s*\(.*?\)\s*$/gm, '');
  // Trailing comma before ')' after removing KEY lines
  s = s.replace(/,\s*\)/g, ')');
  return s;
}

module.exports = { openTestDb, applySchema, getDb: () => db };
