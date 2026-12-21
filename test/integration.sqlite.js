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
const { query, pool }      = require('../src/db.js');
const { dbTimeToMs }       = require('../src/timeutil');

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
const wsFor = (uid) => ({ _userId: uid, readyState: 1, send: (s) => { lastMsg = JSON.parse(s); } });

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
  // settlement_grace_sec=0 so the credit is immediate (default 10
  // would defer it by a timer).
  await query(`UPDATE system_config SET value='0' WHERE config_key='settlement_grace_sec'`, []);
  await query("UPDATE auctions SET current_bid=17.00, highest_bidder=3, " +
              "ends_at=DATETIME('now','+7 hours','-1 second') WHERE id=1", []);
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
              "ends_at=DATETIME('now','+7 hours','-1 second') WHERE id=2", []);
  await engine.tick(2);
  const [ar8] = await query('SELECT status FROM auctions WHERE id=2', []);
  check('T8 status=EXPIRED(5)', ar8[0]?.status === AUCTION.EXPIRED, String(ar8[0]?.status));

  /* T9 — anti-snipe extension fires on a bid inside the window. */
  console.log('\nT9: anti-snipe extension');
  await query("UPDATE auctions SET status=0, ends_at=DATETIME('now','+7 hours','+3 seconds'), " +
              "extended_until=NULL, highest_bidder=NULL, current_bid=5.00 WHERE id=3", []);
  await dispatch(wsFor(3), { action: 'bid', id: 9, payload: { auctionId: 3, amount: 6.00 } }, ctx);
  const [ar9] = await query('SELECT ends_at, extended_until FROM auctions WHERE id=3', []);
  const t9ext = ar9[0]?.extended_until ? dbTimeToMs(ar9[0].extended_until) : 0;
  const t9ends = ar9[0]?.ends_at ? dbTimeToMs(ar9[0].ends_at) : 0;
  check('T9 extended_until set', t9ext > 0, String(ar9[0]?.extended_until));
  check('T9 extended_until > ends_at', t9ext > t9ends, `ext=${t9ext} ends=${t9ends}`);
  check('T9 extended_until in the future', t9ext > Date.now(), `ext=${t9ext} now=${Date.now()}`);

  /* T10 — reserve price: item with reserve above final bid -> EXPIRED
   *        and every open hold is refunded (escrow status 2). */
  console.log('\nT10: reserve price enforced');
  await query('UPDATE items SET reserve_price=100.00 WHERE id=3', []);
  await query("UPDATE auctions SET status=0, ends_at=DATETIME('now','+7 hours','-1 second'), " +
              "current_bid=6.00, highest_bidder=3, extended_until=NULL WHERE id=3", []);
  await engine.tick(3);
  const [ar10] = await query('SELECT status FROM auctions WHERE id=3', []);
  check('T10 status=EXPIRED (below reserve)', ar10[0]?.status === AUCTION.EXPIRED,
        String(ar10[0]?.status));
  const [esc10] = await query(
    "SELECT status, COUNT(*) AS n FROM escrow_accounts WHERE auction_id=3 GROUP BY status", []);
  const stillOpen = esc10.filter(e => Number(e.status) === 0).reduce((n, e) => n + Number(e.n), 0);
  const refunded  = esc10.filter(e => Number(e.status) === 2).reduce((n, e) => n + Number(e.n), 0);
  check('T10 no open holds remain', stillOpen === 0, `open=${stillOpen}`);
  check('T10 holds refunded', refunded >= 1, `refunded=${refunded}`);
  const [u3t10] = await query('SELECT wallet_balance FROM users WHERE id=3', []);
  // T9 bid 6 on auction 3 (buyer1) -> 1992; T10 refund below-reserve
  // puts it back to 1998.
  check('T10 winner wallet refunded', Number(u3t10[0]?.wallet_balance) === 1998,
        String(u3t10[0]?.wallet_balance));

  /* T11 — late bid after the clock (no extension) is rejected. */
  console.log('\nT11: late bid rejected');
  await query("UPDATE auctions SET status=0, ends_at=DATETIME('now','+7 hours','-1 second'), " +
              "extended_until=NULL, highest_bidder=NULL, current_bid=5.00 WHERE id=1", []);
  await dispatch(wsFor(3), { action: 'bid', id: 11, payload: { auctionId: 1, amount: 6.00 } }, ctx);
  check('T11 err 4002 (auction ended)', lastMsg.action === 'err' && lastMsg.error.code === 4002,
        JSON.stringify(lastMsg));

  /* T12 — SNIPE_HOLD still accepts bids (the engine just holds the clock). */
  console.log('\nT12: bid accepted during SNIPE_HOLD');
  await query("UPDATE auctions SET status=1, ends_at=DATETIME('now','+7 hours','+2 seconds'), " +
              "extended_until=NULL, highest_bidder=NULL, current_bid=5.00 WHERE id=1", []);
  // Item 1's starting_bid is 10, so the first valid bid must be >= 10.
  await dispatch(wsFor(4), { action: 'bid', id: 12, payload: { auctionId: 1, amount: 11.00 } }, ctx);
  check('T12 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));

  /* T13 — releaseEscrow does NOT broadcast when auction is not ESCROW,
   *       and engine.stop() cancels pending grace timers. */
  console.log('\nT13: releaseEscrow guard & grace timer cleanup');
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (100, 1, 2, 3, 20.00, 4, DATETIME('now','+7 hours','-10 seconds'), DATETIME('now','+7 hours','-1 second'))", []);
  const pushes13 = [];
  userRegistry.set(3, new Set([{ readyState: 1, send: (s) => pushes13.push(JSON.parse(s)) }]));
  userRegistry.set(2, new Set([{ readyState: 1, send: (s) => pushes13.push(JSON.parse(s)) }]));
  await engine.releaseEscrow(100, 3, 2, 20.00, 0);
  check('T13 no broadcast when cancelled', pushes13.length === 0, JSON.stringify(pushes13));
  // Verify stop() clears grace timers.
  await query("UPDATE system_config SET value='60' WHERE config_key='settlement_grace_sec'", []);
  await query("UPDATE auctions SET status=0, highest_bidder=3, current_bid=20.00, " +
              "ends_at=DATETIME('now','+7 hours','-1 second'), extended_until=NULL WHERE id=100", []);
  await query("UPDATE items SET reserve_price=NULL WHERE id=1", []);
  await engine.settleEscrow(100, { highest_bidder: 3, seller_id: 2 });
  check('T13 grace timer registered', engine._graceTimers.has(100));
  engine.stop();
  check('T13 grace timer cleared on stop()', engine._graceTimers.size === 0);
  await query("UPDATE system_config SET value='0' WHERE config_key='settlement_grace_sec'", []);

  /* T14 — settleEscrow & settleExpired TOCTOU guards. */
  console.log('\nT14: settleEscrow/settleExpired TOCTOU guards');
  // 14a: settleEscrow aborts if extended_until moved into the future.
  await query("UPDATE auctions SET status=0, highest_bidder=4, current_bid=25.00, " +
              "ends_at=DATETIME('now','+7 hours','-1 second'), extended_until=DATETIME('now','+7 hours','+30 seconds') WHERE id=100", []);
  await engine.settleEscrow(100, { highest_bidder: 3, seller_id: 2 });
  const [ar14a] = await query('SELECT status FROM auctions WHERE id=100', []);
  check('T14a settleEscrow aborted on extended clock', ar14a[0].status === AUCTION.ACTIVE, String(ar14a[0].status));
  // 14b: settleEscrow trusts locked row's winner over stale snapshot.
  pushes13.length = 0;
  const pushes4 = [];
  userRegistry.set(4, new Set([{ readyState: 1, send: (s) => pushes4.push(JSON.parse(s)) }]));
  await query("UPDATE auctions SET status=0, highest_bidder=4, current_bid=25.00, " +
              "ends_at=DATETIME('now','+7 hours','-1 second'), extended_until=NULL WHERE id=100", []);
  await engine.settleEscrow(100, { highest_bidder: 3, seller_id: 2 });
  check('T14b real winner (4) got won push', pushes4.some(m => m.data && m.data.won), JSON.stringify(pushes4));
  check('T14b stale winner (3) did NOT get won push', !pushes13.some(m => m.data && m.data.won), JSON.stringify(pushes13));
  // 14c: settleExpired aborts if highest_bidder is non-null.
  await query("UPDATE auctions SET status=0, highest_bidder=4, current_bid=25.00, " +
              "ends_at=DATETIME('now','+7 hours','-1 second'), extended_until=NULL WHERE id=100", []);
  await engine.settleExpired(100);
  const [ar14c] = await query('SELECT status FROM auctions WHERE id=100', []);
  check('T14c settleExpired aborted when bidder exists', ar14c[0].status === AUCTION.ACTIVE, String(ar14c[0].status));
  userRegistry.delete(2);
  userRegistry.delete(3);
  userRegistry.delete(4);

  /* T15 — handleEscrowStatus scopes buyers to their own escrow row. */
  console.log('\nT15: escrow_status buyer scoping');
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (101, 2, 2, NULL, 50.00, 0, DATETIME('now','+7 hours'), DATETIME('now','+7 hours','+60 seconds'))", []);
  await query('UPDATE users SET wallet_balance=500.00 WHERE id IN (3, 4)', []);
  await dispatch(wsFor(3), { action: 'bid', id: 151, payload: { auctionId: 101, amount: 50.00 } }, ctx);
  await dispatch(wsFor(4), { action: 'bid', id: 152, payload: { auctionId: 101, amount: 55.00 } }, ctx);
  await dispatch(wsFor(3), { action: 'escrow_status', id: 153, payload: { auctionId: 101 } }, ctx);
  check('T15 buyer sees only own escrow',
        lastMsg.action === 'ok' && lastMsg.data.escrows.length === 1 && Number(lastMsg.data.escrows[0].buyer_id) === 3,
        JSON.stringify(lastMsg));
  await dispatch(wsFor(2), { action: 'escrow_status', id: 154, payload: { auctionId: 101 } }, ctx);
  check('T15 seller sees all active escrows',
        lastMsg.action === 'ok' && lastMsg.data.escrows.length === 2,
        JSON.stringify(lastMsg));
  await dispatch(wsFor(1), { action: 'escrow_status', id: 155, payload: { auctionId: 101 } }, ctx);
  check('T15 admin sees all active escrows',
        lastMsg.action === 'ok' && lastMsg.data.escrows.length === 2,
        JSON.stringify(lastMsg));

  /* T16 — handleNotifyRead does not wipe unread on invalid/empty notifIds. */
  console.log('\nT16: notify read safety');
  await query('DELETE FROM notifications WHERE user_id=3', []);
  await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (3, 101, 'bid_outbid', 0)", []);
  await dispatch(wsFor(3), { action: 'notify', id: 161, payload: { notifIds: ['bad'] } }, ctx);
  check('T16 invalid notifIds rejected with 4000', lastMsg.action === 'err' && lastMsg.error.code === 4000, JSON.stringify(lastMsg));
  await dispatch(wsFor(3), { action: 'notify', id: 162, payload: { notifIds: [] } }, ctx);
  check('T16 empty notifIds is no-op', lastMsg.action === 'ok' && lastMsg.data.count === 0, JSON.stringify(lastMsg));
  const [n16] = await query('SELECT is_read FROM notifications WHERE user_id=3', []);
  check('T16 unread notification untouched', Number(n16[0].is_read) === 0, JSON.stringify(n16));

  /* T17 — strict bid input validation & exact cent top-up. */
  console.log('\nT17: bid input validation & cent rounding');
  await dispatch(wsFor(3), { action: 'bid', id: 171, payload: { auctionId: 101, amount: true } }, ctx);
  check('T17 boolean amount rejected', lastMsg.action === 'err' && lastMsg.error.code === 4000, JSON.stringify(lastMsg));
  await dispatch(wsFor(3), { action: 'bid', id: 172, payload: { auctionId: 101, amount: 1e12 } }, ctx);
  check('T17 out-of-range amount rejected', lastMsg.action === 'err' && lastMsg.error.code === 4000, JSON.stringify(lastMsg));
  // 17.30 - 15.10 = 2.200000000000001 in raw IEEE-754 float.
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (102, 1, 2, 3, 15.10, 0, DATETIME('now','+7 hours'), DATETIME('now','+7 hours','+60 seconds'))", []);
  await query('INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status) VALUES (102, 3, 2, 15.10, 0)', []);
  await query('UPDATE users SET wallet_balance=2.20 WHERE id=3', []);
  await dispatch(wsFor(3), { action: 'bid', id: 173, payload: { auctionId: 102, amount: 17.30 } }, ctx);
  check('T17 exact cent top-up succeeds (2.20)', lastMsg.action === 'ok', JSON.stringify(lastMsg));

  /* T18 — SQLite DDL keeps PRIMARY KEY on non-autoincrement tables. */
  console.log('\nT18: SQLite primary key preservation');
  const scCols = pool.db.prepare('PRAGMA table_info(system_config)').all();
  const scPk = scCols.find(c => c.name === 'config_key');
  check('T18 system_config.config_key is PK', scPk && scPk.pk === 1, JSON.stringify(scPk));
  const arcCols = pool.db.prepare('PRAGMA table_info(bid_history_archive)').all();
  const arcPk = arcCols.find(c => c.name === 'id');
  check('T18 bid_history_archive.id is PK', arcPk && arcPk.pk === 1, JSON.stringify(arcPk));

  /* T19 — missing-guard regression tests:
   *   19a spoofed payload.bidderId ignored
   *   19b placeBid below reserve_price -> 4005 (does not leak reserve)
   *   19c handleEscrowStatus rejects non-participant with 4003
   *   19d handleNotifyRead updates only requested IDs for actor
   *   19e non-numeric settlement_grace_sec falls back safely (no false 'lost')
   */
  console.log('\nT19: security & edge-case guards');
  // 19a: spoofed bidderId
  await query('UPDATE users SET wallet_balance=100.00 WHERE id IN (3, 4)', []);
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (103, 1, 2, NULL, 10.00, 0, DATETIME('now','+7 hours'), DATETIME('now','+7 hours','+60 seconds'))", []);
  await dispatch(wsFor(3), { action: 'bid', id: 191, payload: { auctionId: 103, bidderId: 4, amount: 15.00 } }, ctx);
  const [u3_19a] = await query('SELECT wallet_balance FROM users WHERE id=3', []);
  const [u4_19a] = await query('SELECT wallet_balance FROM users WHERE id=4', []);
  check('T19a actor (3) debited, spoofed bidderId (4) untouched',
        lastMsg.action === 'ok' && Number(u3_19a[0].wallet_balance) === 85 && Number(u4_19a[0].wallet_balance) === 100,
        `u3=${u3_19a[0].wallet_balance} u4=${u4_19a[0].wallet_balance}`);

  // 19b: placeBid below reserve_price returns 4005 without revealing reserve amount
  // Item 3 has reserve_price=100.00 set in T10; set auction 104 using item 3 live.
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (104, 3, 2, NULL, 5.00, 0, DATETIME('now','+7 hours'), DATETIME('now','+7 hours','+60 seconds'))", []);
  await dispatch(wsFor(4), { action: 'bid', id: 193, payload: { auctionId: 104, amount: 50.00 } }, ctx);
  check('T19b bid below reserve returns 4005 without leaking amount',
        lastMsg.action === 'err' && lastMsg.error.code === 4005 && !String(lastMsg.error.message).includes('100'),
        JSON.stringify(lastMsg));

  // 19c: non-participant buyer rejected by handleEscrowStatus with 4003
  await query("INSERT INTO users (id, username, role, wallet_balance) VALUES (5, 'buyer3', 'buyer', 100.00)", []);
  await dispatch(wsFor(5), { action: 'escrow_status', id: 194, payload: { auctionId: 101 } }, ctx);
  check('T19c non-participant gets 4003 on escrow_status',
        lastMsg.action === 'err' && lastMsg.error.code === 4003,
        JSON.stringify(lastMsg));

  // 19d: selective handleNotifyRead only marks actor's requested id
  await query('DELETE FROM notifications WHERE user_id IN (3, 4)', []);
  const [nIns1] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (3, 101, 'bid_outbid', 0)", []);
  const [nIns2] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (3, 101, 'won', 0)", []);
  const [nIns3] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (4, 101, 'bid_outbid', 0)", []);
  const id1 = nIns1.insertId, id2 = nIns2.insertId, id3 = nIns3.insertId;
  await dispatch(wsFor(3), { action: 'notify', id: 195, payload: { notifIds: [id1, id3] } }, ctx);
  const [nRows19d] = await query('SELECT id, is_read FROM notifications WHERE user_id IN (3, 4) ORDER BY id', []);
  const byId = Object.fromEntries(nRows19d.map(r => [r.id, Number(r.is_read)]));
  check('T19d only actor requested notif marked read',
        byId[id1] === 1 && byId[id2] === 0 && byId[id3] === 0,
        JSON.stringify(byId));

  // 19e: non-numeric settlement_grace_sec falls back to 0 (no false 'lost' / stuck ESCROW)
  const pushes19e = [];
  userRegistry.set(3, new Set([{ readyState: 1, send: (s) => pushes19e.push(JSON.parse(s)) }]));
  await query("UPDATE system_config SET value='abc' WHERE config_key='settlement_grace_sec'", []);
  await query("UPDATE auctions SET status=0, highest_bidder=3, current_bid=15.00, " +
              "ends_at=DATETIME('now','+7 hours','-1 second'), extended_until=NULL WHERE id=103", []);
  await engine.settleEscrow(103, { highest_bidder: 3, seller_id: 2 });
  const [ar19e] = await query('SELECT status FROM auctions WHERE id=103', []);
  check('T19e non-numeric grace falls back cleanly to SETTLED',
        ar19e[0].status === AUCTION.SETTLED && !pushes19e.some(m => m.data && m.data.lost),
        `status=${ar19e[0].status} pushes=${JSON.stringify(pushes19e)}`);
  await query("UPDATE system_config SET value='0' WHERE config_key='settlement_grace_sec'", []);
  userRegistry.delete(3);

  /* T20 — escrow_accounts allows repeat refunds/releases for the same
   *       (auction, buyer) while keeping at most one active hold (status=0). */
  console.log('\nT20: repeat escrow refund & active uniqueness');
  await query("INSERT INTO auctions (id, item_id, seller_id, highest_bidder, current_bid, status, started_at, ends_at) " +
              "VALUES (105, 1, 2, NULL, 10.00, 0, DATETIME('now','+7 hours'), DATETIME('now','+7 hours','+60 seconds'))", []);
  await query('INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status) VALUES (105, 3, 2, 10.00, 2)', []);
  await query('INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status) VALUES (105, 3, 2, 12.00, 2)', []);
  const [refundRows] = await query('SELECT COUNT(*) AS n FROM escrow_accounts WHERE auction_id=105 AND buyer_id=3 AND status=2', []);
  check('T20 multiple refunded rows allowed for same (auction, buyer)', Number(refundRows[0].n) === 2, JSON.stringify(refundRows));
  await query('INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status) VALUES (105, 3, 2, 15.00, 0)', []);
  let dupBlocked = false;
  try {
    await query('INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status) VALUES (105, 3, 2, 16.00, 0)', []);
  } catch (_) {
    dupBlocked = true;
  }
  check('T20 duplicate active hold (status=0) still blocked', dupBlocked);
  await dispatch(wsFor(3), { action: 'escrow_status', id: 201, payload: { auctionId: 105 } }, ctx);
  check('T20 escrow_status does not expose internal active_key',
        lastMsg.action === 'ok' && lastMsg.data.escrows.length === 1 && !('active_key' in lastMsg.data.escrows[0]),
        JSON.stringify(lastMsg));

  /* summary */
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch(e => {
  console.error('FATAL:', e);
  process.exit(1);
});
