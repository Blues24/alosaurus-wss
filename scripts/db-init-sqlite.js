/**
 * db-init-sqlite.js — initialises a SQLite file with the full schema + seed.
 *
 *   DB_FILE=dev.db node scripts/db-init-sqlite.js
 *
 * After running, start the server with:
 *   DB_DRIVER=sqlite DB_FILE=dev.db node src/server.js
 */
'use strict';

process.env.DB_DRIVER = 'sqlite';
process.env.DB_FILE   = process.env.DB_FILE || 'dev.db';

const { openTestDb, applySchema } = require('../test/sqlite-fixture');
const cli = openTestDb(process.env.DB_FILE);  // pass DB_FILE explicitly, not ':memory:'
applySchema();
console.log('schema + seed written to', process.env.DB_FILE);
