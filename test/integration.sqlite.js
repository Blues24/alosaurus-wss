/**
 * test/integration.sqlite.js
 *
 * End-to-end test: real schema.sql (translated), real handlers.js,
 * real auctionEngine.js, backed by in-memory SQLite.
 *
 *   node test/integration.sqlite.js   (env set here, no MariaDB needed)
 *
 * Covers:
 *   T1  valid bid + escrow open
 *   T2  outbid (two escrows coexist)
 *   T3  underbid rejected
 *   T4  seller self-bid rejected
 *   T5  insufficient balance rejected
 *   T6  top-up bid (delta only debited)
 *   T7  engine settleEscrow (winner credited, stale refunded)
 *   T8  engine settleExpired (no bids path)
 *   T9  anti-snipe extension
 *   T10 reserve price enforced at settlement
 */
'use strict';

// Open the sqlite-backed db.js FIRST so handlers.js / auctionEngine.js
// both bind to the SQLite pool. Requiring them before openTestDb()
// would create a mysql2 pool that can't reach a live server.
const { openTestDb, applySchema } = require('./sqlite-fixture');
openTestDb();
applySchema();

const { dispatch, AUCTION } = require('../src/handlers');
const { createEngine }      = require('../src/auctionEngine');
const { query }            = require('../src/db.js');

let passed = 0, failed = 0;
function check(label, cond, detail = '') {
  if (cond) { passed++; console.log(`  PASS  ${label}`); }
  else      { failed++; console.log(`  FAIL  ${label}  ${detail}`); }
}

let lastMsg = null;
const userRegistry = new Map();
const log = {
  info:  () => {},
  warn:  (a, b) => console.log('  [warn]', a, b || ''),
  error: (a, b) => console.log('  [err]', a, b || ''),
};
const engine = createEngine({ userRegistry, log });
const ctx = { userRegistry, engine, log };
const wsFor = (uid) => ({ _userId: uid, send: (s) => { lastMsg = JSON.parse(s); } });

(async () => {
  // Seed auction 1: seller=2, no winner yet, current_bid=10 (starting).
  await query('UPDATE auctions SET current_bid=10.00, highest_bidder=NULL, status=0, extended_until=NULL WHERE id=1', []);

  /* T1 — valid bid, buyer1 @ 15 */
  console.log('T1: valid bid');
  await dispatch(wsFor(3), { action: 'bid', id: 1, payload: { auctionId: 1, bidderId: 3, amount: 15.00 } }, ctx);
  check('T1 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [r1] = await query('SELECT current_bid, highest_bidder FROM auctions WHERE id=1', []);
  check('T1 current_bid=15', Number(r1[0].current_bid) === 15, String(r1[0]?.current_bid));
  check('T1 highest=3', Number(r1[0].highest_bidder) === 3);
  const [e1] = await query('SELECT * FROM escrow_accounts WHERE auction_id=1 AND status=0', []);
  check('T1 one open escrow', e1.length === 1, `got ${e1.length}`);
  const [u3r] = await query('SELECT wallet_balance FROM users WHERE id=3', []);
  check('T1 buyer1 debited 15', Number(u3r[0]?.wallet_balance) === 2000 - 15, String(u3r[0]?.wallet_balance));

  /* T2 — outbid, buyer2 @ 16 */
  console.log('\nT2: outbid');
  await dispatch(wsFor(4), { action: 'bid', id: 2, payload: { auctionId: 1, bidderId: 4, amount: 16.00 } }, ctx);
  check('T2 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [r2] = await query('SELECT current_bid, highest_bidder FROM auctions WHERE id=1', []);
  check('T2 current_bid=16', Number(r2[0].current_bid) === 16);
  check('T2 highest=4', Number(r2[0].highest_bidder) === 4);
  const [e2] = await query('SELECT * FROM escrow_accounts WHERE auction_id=1 AND status=0', []);
  check('T2 two open escrows', e2.length === 2, `got ${e2.length}`);

  /* T3 — underbid rejected */
  console.log('\nT3: underbid');
  await dispatch(wsFor(3), { action: 'bid', id: 3, payload: { auctionId: 1, bidderId: 3, amount: 16.50 } }, ctx);
  check('T3 err 4001', lastMsg.action === 'err' && lastMsg.error.code === 4001,
        JSON.stringify(lastMsg));

  /* T4 — seller self-bid rejected */
  console.log('\nT4: seller self-bid');
  await dispatch(wsFor(2), { action: 'bid', id: 4, payload: { auctionId: 1, bidderId: 2, amount: 99.00 } }, ctx);
  check('T4 err 4003', lastMsg.action === 'err' && lastMsg.error.code === 4003,
        JSON.stringify(lastMsg));

  /* T5 — insufficient balance */
  console.log('\nT5: insufficient balance');
  await query('UPDATE users SET wallet_balance=1.00 WHERE id=4', []);
  await dispatch(wsFor(4), { action: 'bid', id: 5, payload: { auctionId: 1, bidderId: 4, amount: 50.00 } }, ctx);
  check('T5 err 4004', lastMsg.action === 'err' && lastMsg.error.code === 4004,
        JSON.stringify(lastMsg));

  /* T6 — top-up, buyer1 @ 17 (previously held 15) */
  console.log('\nT6: top-up bid');
  await query('UPDATE users SET wallet_balance=2000 WHERE id=3', []);
  await dispatch(wsFor(3), { action: 'bid', id: 6, payload: { auctionId: 1, bidderId: 3, amount: 17.00 } }, ctx);
  check('T6 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [u6r] = await query('SELECT wallet_balance FROM users WHERE id=3', []);
  // wallet reset to 2000; top-up delta = 17 - 15 = 2 -> 1998
  check('T6 buyer1 wallet=1998', Number(u6r[0]?.wallet_balance) === 1998,
        String(u6r[0]?.wallet_balance));
  const [escrows6] = await query(
    'SELECT buyer_id, amount FROM escrow_accounts WHERE auction_id=1 AND status=0', []);
  const b3 = escrows6.find(e => Number(e.buyer_id) === 3);
  check('T6 buyer1 escrow upgraded to 17', b3 && Number(b3.amount) === 17,
        JSON.stringify(escrows6));

  /* T7 — engine settles with winner */
  console.log('\nT7: engine settleEscrow');
  await query("UPDATE auctions SET current_bid=17.00, highest_bidder=3, " +
              "ends_at=DATETIME('now','-1 second') WHERE id=1", []);
  await engine.tick(1);
  const [ar7] = await query('SELECT status FROM auctions WHERE id=1', []);
  check('T7 status=SETTLED(3)', ar7[0]?.status === AUCTION.SETTLED, String(ar7[0]?.status));
  const [escrows7] = await query('SELECT status FROM escrow_accounts WHERE auction_id=1', []);
  const winner7 = escrows7.find(e => e.status === 1);
  const stale7  = escrows7.filter(e => e.status === 2);
  check('T7 winner escrow released', !!winner7);
  check('T7 stale escrow refunded', stale7.length === 1, `got ${stale7.length}`);
  const [u2r] = await query('SELECT wallet_balance FROM users WHERE id=2', []);
  check('T7 seller credited 17', Number(u2r[0]?.wallet_balance) === 5000 + 17,
        String(u2r[0]?.wallet_balance));
  const [ledger7] = await query('SELECT COUNT(*) AS n FROM settlement_ledger', []);
  check('T7 ledger entries written', Number(ledger7[0].n) >= 3, String(ledger7[0].n));

  /* T8 — engine settles expired lot (auction 2, no bids) */
  console.log('\nT8: engine settleExpired');
  await query("UPDATE auctions SET current_bid=50.00, highest_bidder=NULL, status=0, " +
              "ends_at=DATETIME('now','-1 second') WHERE id=2", []);
  await engine.tick(2);
  const [ar8] = await query('SELECT status FROM auctions WHERE id=2', []);
  check('T8 status=EXPIRED(5)', ar8[0]?.status === AUCTION.EXPIRED, String(ar8[0]?.status));

  /* T9 — anti-snipe extension fires on a bid inside the window */
  console.log('\nT9: anti-snipe extension');
  await query("UPDATE auctions SET status=0, ends_at=DATETIME('now','+3 seconds'), " +
              "extended_until=NULL, highest_bidder=NULL, current_bid=5.00 WHERE id=3", []);
  await dispatch(wsFor(3), { action: 'bid', id: 9, payload: { auctionId: 3, bidderId: 3, amount: 6.00 } }, ctx);
  const [ar9] = await query('SELECT extended_until FROM auctions WHERE id=3', []);
  check('T9 extended_until set', !!ar9[0]?.extended_until, String(ar9[0]?.extended_until));

  /* T10 — reserve price: item with reserve above final bid -> EXPIRED */
  console.log('\nT10: reserve price enforced');
  await query('UPDATE items SET reserve_price=100.00 WHERE id=3', []);
  await query("UPDATE auctions SET status=0, ends_at=DATETIME('now','-1 second'), " +
              "current_bid=6.00, highest_bidder=3, extended_until=NULL WHERE id=3", []);
  await engine.tick(3);
  const [ar10] = await query('SELECT status FROM auctions WHERE id=3', []);
  check('T10 status=EXPIRED (below reserve)', ar10[0]?.status === AUCTION.EXPIRED,
        String(ar10[0]?.status));

  /* summary */
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch(e => {
  console.error('FATAL:', e);
  process.exit(1);
});
