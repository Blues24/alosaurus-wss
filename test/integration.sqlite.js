/**
 * test/integration.sqlite.js
 *
 * End-to-end test: real schema.sql (aligned with alosaurus-db),
 * real handlers.js, real auctionEngine.js, backed by in-memory SQLite.
 *
 *   node test/integration.sqlite.js   (no MariaDB needed)
 *
 * Covers:
 *   T1  valid bid + open hold on bidder.saldo_tertahan + riwayat_bid
 *   T2  outbid (previous winner hold released, new winner hold set)
 *   T3  underbid rejected
 *   T4  seller self-bid rejected
 *   T5  insufficient balance rejected without releasing previous winner hold
 *   T6  top-up bid (delta only moved to saldo_tertahan)
 *   T7  engine settleEscrow (transaksi_escrow + fees/tax + status Selesai)
 *   T8  engine settleExpired (no bids -> Dibatalkan)
 *   T9  anti-snipe extension updates waktu_selesai directly
 *   T10 late bid rejected (4002)
 *   T11 inactive bidder rejected (4003)
 *   T12 releaseEscrow guard & grace timer cleanup
 *   T13 settleEscrow / settleExpired TOCTOU guards
 *   T14 escrow_status scoping (bidder / operator / admin)
 *   T15 notify read safety
 *   T16 strict BIGINT bid input validation & spoofed bidderId ignored
 *   T17 SQLite PK preservation & canonical table reads (item / list_auctions / bids)
 *   T18 settleEscrow pending-note path when free balance < tax + service fee
 */
'use strict';

const { openTestDb, applySchema } = require('./sqlite-fixture');
openTestDb();
applySchema();

const { dispatch, AUCTION } = require('../src/handlers');
const { createEngine, computeFees } = require('../src/auctionEngine');
const { query, pool } = require('../src/db.js');
const { dbTimeToMs } = require('../src/timeutil');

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
  // Seed session 1: item 1 (seller=101), kelipatan=50000, harga_saat_ini=1000000, Aktif.
  await query(
    "UPDATE sesi_lelang SET harga_saat_ini=1000000, id_pemenang_sementara=NULL, status_sesi='Aktif' WHERE id=1",
    []
  );
  await query(
    "UPDATE bidder SET saldo_tersedia=50000000, saldo_tertahan=0, status_akun='Aktif' WHERE id IN (1,2,3,4,5)",
    []
  );

  /* T1 — valid bid, bidder 3 @ 1,050,000 */
  console.log('T1: valid bid');
  await dispatch(wsFor(3), { action: 'bid', id: 1, payload: { auctionId: 1, amount: 1050000 } }, ctx);
  check('T1 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [r1] = await query('SELECT harga_saat_ini, id_pemenang_sementara FROM sesi_lelang WHERE id=1', []);
  check('T1 harga_saat_ini=1050000', Number(r1[0].harga_saat_ini) === 1050000, String(r1[0]?.harga_saat_ini));
  check('T1 winner=3', Number(r1[0].id_pemenang_sementara) === 3);
  const [b3t1] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=3', []);
  check('T1 bidder3 held 1050000',
        Number(b3t1[0].saldo_tersedia) === 48950000 && Number(b3t1[0].saldo_tertahan) === 1050000,
        JSON.stringify(b3t1[0]));
  const [rb1] = await query('SELECT COUNT(*) AS n FROM riwayat_bid WHERE id_sesi_lelang=1', []);
  check('T1 riwayat_bid inserted', Number(rb1[0].n) === 1, String(rb1[0].n));

  /* T2 — outbid, bidder 4 @ 1,100,000 (releases bidder 3 hold immediately) */
  console.log('\nT2: outbid');
  await dispatch(wsFor(4), { action: 'bid', id: 2, payload: { auctionId: 1, amount: 1100000 } }, ctx);
  check('T2 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [r2] = await query('SELECT harga_saat_ini, id_pemenang_sementara FROM sesi_lelang WHERE id=1', []);
  check('T2 harga_saat_ini=1100000', Number(r2[0].harga_saat_ini) === 1100000);
  check('T2 winner=4', Number(r2[0].id_pemenang_sementara) === 4);
  const [b3t2] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=3', []);
  check('T2 bidder3 hold released in full',
        Number(b3t2[0].saldo_tersedia) === 50000000 && Number(b3t2[0].saldo_tertahan) === 0,
        JSON.stringify(b3t2[0]));
  const [b4t2] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=4', []);
  check('T2 bidder4 held 1100000',
        Number(b4t2[0].saldo_tersedia) === 48900000 && Number(b4t2[0].saldo_tertahan) === 1100000,
        JSON.stringify(b4t2[0]));
  const [notif2] = await query("SELECT payload_json FROM notifications WHERE user_id=3 AND ntype='bid_outbid' ORDER BY id DESC LIMIT 1", []);
  const n2p = JSON.parse(notif2[0].payload_json);
  check('T2 bid_outbid payload_json uses snake_case',
        n2p.auction_id === 1 && n2p.new_bidder_id === 4 && n2p.new_amount === 1100000 && n2p.your_amount === 1050000,
        notif2[0].payload_json);
  const [evt2] = await query("SELECT detail_json FROM auction_events WHERE auction_id=1 AND event_type='bid' ORDER BY id DESC LIMIT 1", []);
  const e2d = JSON.parse(evt2[0].detail_json);
  check('T2 bid detail_json uses snake_case',
        e2d.bid_id > 0 && e2d.amount === 1100000 && e2d.previous_winner === 3 && 'extended_until' in e2d,
        evt2[0].detail_json);

  /* T3 — underbid rejected (< 1,100,000 + 50,000) */
  console.log('\nT3: underbid');
  await dispatch(wsFor(3), { action: 'bid', id: 3, payload: { auctionId: 1, amount: 1120000 } }, ctx);
  check('T3 err 4001', lastMsg.action === 'err' && lastMsg.error.code === 4001, JSON.stringify(lastMsg));

  /* T4 — seller self-bid rejected (item 1 belongs to seller 101) */
  console.log('\nT4: seller self-bid');
  await query("INSERT INTO bidder (id, nama_bidder, email, password_hash, role, saldo_tersedia, saldo_tertahan, status_akun) VALUES (101, 'Seller As Bidder', 's101@alosaurus.local', 'x', 'bidder', 50000000, 0, 'Aktif')", []);
  await dispatch(wsFor(101), { action: 'bid', id: 4, payload: { auctionId: 1, amount: 2000000 } }, ctx);
  check('T4 err 4003', lastMsg.action === 'err' && lastMsg.error.code === 4003, JSON.stringify(lastMsg));

  /* T5 — insufficient balance leaves incumbent hold untouched */
  console.log('\nT5: insufficient balance atomicity');
  await query('UPDATE bidder SET saldo_tersedia=10000 WHERE id=5', []);
  await dispatch(wsFor(5), { action: 'bid', id: 5, payload: { auctionId: 1, amount: 2000000 } }, ctx);
  check('T5 err 4004', lastMsg.action === 'err' && lastMsg.error.code === 4004, JSON.stringify(lastMsg));
  const [b4t5] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=4', []);
  check('T5 incumbent hold untouched',
        Number(b4t5[0].saldo_tersedia) === 48900000 && Number(b4t5[0].saldo_tertahan) === 1100000,
        JSON.stringify(b4t5[0]));

  /* T6 — top-up bid by incumbent bidder 4 (1,100,000 -> 1,150,000, delta=50,000) */
  console.log('\nT6: top-up bid');
  await dispatch(wsFor(4), { action: 'bid', id: 6, payload: { auctionId: 1, amount: 1150000 } }, ctx);
  check('T6 ok', lastMsg.action === 'ok', JSON.stringify(lastMsg));
  const [b4t6] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=4', []);
  check('T6 only delta debited',
        Number(b4t6[0].saldo_tersedia) === 48850000 && Number(b4t6[0].saldo_tertahan) === 1150000,
        JSON.stringify(b4t6[0]));

  /* T7 — engine settleEscrow writes transaksi_escrow with exact fees/tax */
  console.log('\nT7: engine settleEscrow');
  await query("UPDATE system_config SET value='0' WHERE config_key='settlement_grace_sec'", []);
  await query("UPDATE sesi_lelang SET waktu_selesai=DATETIME('now','+7 hours','-1 second') WHERE id=1", []);
  const pushes7 = [];
  userRegistry.set(4, new Set([{ readyState: 1, send: (s) => pushes7.push(JSON.parse(s)) }]));
  await engine.tick(1);
  const [sr7] = await query('SELECT status_sesi FROM sesi_lelang WHERE id=1', []);
  check('T7 status_sesi=Selesai', sr7[0]?.status_sesi === AUCTION.SETTLED, String(sr7[0]?.status_sesi));
  const [trx7] = await query('SELECT * FROM transaksi_escrow WHERE id_sesi_lelang=1', []);
  check('T7 transaksi_escrow created', trx7.length === 1);
  const expectedFees = computeFees(1150000, 0.05, {
    persentaseTarif: 0.12, dasarPengenaan: 'harga_terbentuk', biayaLayanan: 0,
  });
  check('T7 fees & tax match Go math',
        Number(trx7[0].biaya_aplikasi) === expectedFees.biayaAplikasi &&
        Number(trx7[0].nominal_pajak) === expectedFees.nominalPajak &&
        Number(trx7[0].total_bayar_bidder) === expectedFees.totalBayarBidder &&
        Number(trx7[0].dana_bersih_seller) === expectedFees.danaBersihSeller,
        JSON.stringify(trx7[0]));
  const [b4t7] = await query('SELECT saldo_tersedia, saldo_tertahan FROM bidder WHERE id=4', []);
  check('T7 hold closed & tax deducted from saldo_tersedia',
        Number(b4t7[0].saldo_tertahan) === 0 &&
        Number(b4t7[0].saldo_tersedia) === 48850000 - expectedFees.nominalPajak,
        JSON.stringify(b4t7[0]));
  const [ledger7] = await query('SELECT COUNT(*) AS n FROM settlement_ledger WHERE auction_id=1', []);
  check('T7 ledger entries written', Number(ledger7[0].n) >= 4, String(ledger7[0].n));
  check('T7 winner got won push', pushes7.some(m => m.data && m.data.won), JSON.stringify(pushes7));
  userRegistry.delete(4);

  /* T8 — engine settles expired session with no bids -> Dibatalkan */
  console.log('\nT8: engine settleExpired');
  await query("UPDATE sesi_lelang SET id_pemenang_sementara=NULL, status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','-1 second') WHERE id=2", []);
  await engine.tick(2);
  const [sr8] = await query('SELECT status_sesi FROM sesi_lelang WHERE id=2', []);
  check('T8 status_sesi=Dibatalkan', sr8[0]?.status_sesi === AUCTION.CANCELLED, String(sr8[0]?.status_sesi));

  /* T9 — anti-snipe extension pushes waktu_selesai forward */
  console.log('\nT9: anti-snipe extension');
  await query("UPDATE system_config SET value='30' WHERE config_key='anti_snipe_window_sec'", []);
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', id_pemenang_sementara=NULL, harga_saat_ini=500000, waktu_selesai=DATETIME('now','+7 hours','+10 seconds') WHERE id=3", []);
  const [before9] = await query('SELECT waktu_selesai FROM sesi_lelang WHERE id=3', []);
  await dispatch(wsFor(3), { action: 'bid', id: 9, payload: { auctionId: 3, amount: 550000 } }, ctx);
  const [after9] = await query('SELECT waktu_selesai FROM sesi_lelang WHERE id=3', []);
  const t9before = dbTimeToMs(before9[0].waktu_selesai);
  const t9after = dbTimeToMs(after9[0].waktu_selesai);
  check('T9 bid ok with extendedUntil', lastMsg.action === 'ok' && !!lastMsg.data.extendedUntil, JSON.stringify(lastMsg));
  check('T9 waktu_selesai extended by 30s', t9after - t9before === 30000, `diff=${t9after - t9before}`);

  /* T10 — late bid rejected after waktu_selesai */
  console.log('\nT10: late bid rejected');
  await query("INSERT INTO sesi_lelang (id, id_kurasi_lot, waktu_mulai, waktu_selesai, kelipatan_bid, harga_saat_ini, id_pemenang_sementara, status_sesi) VALUES (10, 1, DATETIME('now','+7 hours','-10 minutes'), DATETIME('now','+7 hours','-1 second'), 50000, 1000000, NULL, 'Aktif')", []);
  await dispatch(wsFor(3), { action: 'bid', id: 10, payload: { auctionId: 10, amount: 1100000 } }, ctx);
  check('T10 err 4002', lastMsg.action === 'err' && lastMsg.error.code === 4002, JSON.stringify(lastMsg));

  /* T11 — inactive bidder rejected */
  console.log('\nT11: inactive bidder rejected');
  await query("UPDATE bidder SET status_akun='Suspended', saldo_tersedia=50000000 WHERE id=5", []);
  await dispatch(wsFor(5), { action: 'bid', id: 11, payload: { auctionId: 3, amount: 700000 } }, ctx);
  check('T11 err 4003', lastMsg.action === 'err' && lastMsg.error.code === 4003, JSON.stringify(lastMsg));
  await query("UPDATE bidder SET status_akun='Aktif' WHERE id=5", []);

  /* T12 — releaseEscrow guard & grace timer cleanup */
  console.log('\nT12: releaseEscrow guard & grace timer cleanup');
  await query("INSERT INTO sesi_lelang (id, id_kurasi_lot, waktu_mulai, waktu_selesai, kelipatan_bid, harga_saat_ini, id_pemenang_sementara, status_sesi) VALUES (11, 1, DATETIME('now','+7 hours','-10 minutes'), DATETIME('now','+7 hours','-1 second'), 50000, 1000000, 3, 'Dibatalkan')", []);
  const pushes12 = [];
  userRegistry.set(3, new Set([{ readyState: 1, send: (s) => pushes12.push(JSON.parse(s)) }]));
  await engine.releaseEscrow(11, 3, 1000000);
  check('T12 no broadcast when Dibatalkan', pushes12.length === 0, JSON.stringify(pushes12));
  await query("UPDATE system_config SET value='60' WHERE config_key='settlement_grace_sec'", []);
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','-1 second') WHERE id=3", []);
  await engine.settleEscrow(3);
  check('T12 grace timer registered', engine._graceTimers.has(3));
  engine.stop();
  check('T12 grace timer cleared on stop()', engine._graceTimers.size === 0);
  await query("UPDATE system_config SET value='0' WHERE config_key='settlement_grace_sec'", []);
  userRegistry.delete(3);

  /* T13 — TOCTOU guards on settleEscrow & settleExpired */
  console.log('\nT13: settleEscrow/settleExpired TOCTOU guards');
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','+60 seconds'), id_pemenang_sementara=3 WHERE id=3", []);
  await engine.settleEscrow(3);
  const [sr13a] = await query('SELECT status_sesi FROM sesi_lelang WHERE id=3', []);
  check('T13a settleEscrow aborted when clock in future', sr13a[0].status_sesi === AUCTION.ACTIVE);
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','-1 second'), id_pemenang_sementara=3 WHERE id=3", []);
  await engine.settleExpired(3);
  const [sr13b] = await query('SELECT status_sesi FROM sesi_lelang WHERE id=3', []);
  check('T13b settleExpired aborted when winner exists', sr13b[0].status_sesi === AUCTION.ACTIVE);

  /* T14 — escrow_status scoping for bidder / operator / admin */
  console.log('\nT14: escrow_status scoping');
  // Session 1 settled with bidder 4.
  await dispatch(wsFor(4), { action: 'escrow_status', id: 141, payload: { auctionId: 1 } }, ctx);
  check('T14 winner sees settled transaksi_escrow', lastMsg.action === 'ok' && lastMsg.data.escrows.length === 1 && Number(lastMsg.data.escrows[0].id_bidder) === 4, JSON.stringify(lastMsg));
  await dispatch(wsFor(5), { action: 'escrow_status', id: 142, payload: { auctionId: 1 } }, ctx);
  check('T14 unrelated bidder gets 4003', lastMsg.action === 'err' && lastMsg.error.code === 4003, JSON.stringify(lastMsg));
  await dispatch(wsFor(2), { action: 'escrow_status', id: 143, payload: { auctionId: 1 } }, ctx);
  check('T14 operator sees settled transaksi_escrow', lastMsg.action === 'ok' && lastMsg.data.escrows.length === 1, JSON.stringify(lastMsg));
  await dispatch(wsFor(1), { action: 'escrow_status', id: 144, payload: { auctionId: 1 } }, ctx);
  check('T14 admin sees settled transaksi_escrow', lastMsg.action === 'ok' && lastMsg.data.escrows.length === 1, JSON.stringify(lastMsg));
  // Session 3 is live holding for bidder 3.
  await dispatch(wsFor(3), { action: 'escrow_status', id: 145, payload: { auctionId: 3 } }, ctx);
  check('T14 incumbent sees live hold', lastMsg.action === 'ok' && lastMsg.data.escrows[0].status === 'holding' && Number(lastMsg.data.escrows[0].id_bidder) === 3, JSON.stringify(lastMsg));
  await dispatch(wsFor(5), { action: 'escrow_status', id: 146, payload: { auctionId: 3 } }, ctx);
  check('T14 unrelated bidder blocked on live hold', lastMsg.action === 'err' && lastMsg.error.code === 4003, JSON.stringify(lastMsg));

  /* T15 — notify read safety */
  console.log('\nT15: notify read safety');
  await query('DELETE FROM notifications WHERE user_id IN (3, 4)', []);
  const [n1] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (3, 1, 'bid_outbid', 0)", []);
  const [n2] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (3, 1, 'won', 0)", []);
  const [n3] = await query("INSERT INTO notifications (user_id, auction_id, ntype, is_read) VALUES (4, 1, 'bid_outbid', 0)", []);
  await dispatch(wsFor(3), { action: 'notify', id: 151, payload: { notifIds: ['bad'] } }, ctx);
  check('T15 invalid notifIds rejected with 4000', lastMsg.action === 'err' && lastMsg.error.code === 4000);
  await dispatch(wsFor(3), { action: 'notify', id: 152, payload: { notifIds: [] } }, ctx);
  check('T15 empty notifIds is no-op', lastMsg.action === 'ok' && lastMsg.data.count === 0);
  await dispatch(wsFor(3), { action: 'notify', id: 153, payload: { notifIds: [n1.insertId, n3.insertId] } }, ctx);
  const [nRows] = await query('SELECT id, is_read FROM notifications WHERE user_id IN (3, 4)', []);
  const byId = Object.fromEntries(nRows.map(r => [r.id, Number(r.is_read)]));
  check('T15 only actor requested notif marked read', byId[n1.insertId] === 1 && byId[n2.insertId] === 0 && byId[n3.insertId] === 0, JSON.stringify(byId));

  /* T16 — strict BIGINT bid input validation & spoofed bidderId ignored */
  console.log('\nT16: input validation & spoofed bidderId');
  await dispatch(wsFor(3), { action: 'bid', id: 161, payload: { auctionId: 3, amount: true } }, ctx);
  check('T16 boolean amount rejected', lastMsg.action === 'err' && lastMsg.error.code === 4000);
  await dispatch(wsFor(3), { action: 'bid', id: 162, payload: { auctionId: 3, amount: 550000.5 } }, ctx);
  check('T16 float amount rejected for BIGINT column', lastMsg.action === 'err' && lastMsg.error.code === 4000);
  await query("INSERT OR IGNORE INTO sesi_lelang (id, id_kurasi_lot, waktu_mulai, waktu_selesai, kelipatan_bid, harga_saat_ini, id_pemenang_sementara, status_sesi) VALUES (12, 3, DATETIME('now','+7 hours','-10 minutes'), DATETIME('now','+7 hours','+60 seconds'), 50000, 500000, NULL, 'Aktif')", []);
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','+60 seconds'), id_pemenang_sementara=NULL, harga_saat_ini=500000 WHERE id=12", []);
  await query('UPDATE bidder SET saldo_tersedia=1000000, saldo_tertahan=0 WHERE id IN (4, 5)', []);
  await dispatch(wsFor(4), { action: 'bid', id: 163, payload: { auctionId: 12, bidderId: 5, amount: 600000 } }, ctx);
  const [b4t16] = await query('SELECT saldo_tertahan FROM bidder WHERE id=4', []);
  const [b5t16] = await query('SELECT saldo_tertahan FROM bidder WHERE id=5', []);
  check('T16 actor (4) debited, spoofed bidderId (5) untouched',
        lastMsg.action === 'ok' && Number(b4t16[0].saldo_tertahan) === 600000 && Number(b5t16[0].saldo_tertahan) === 0,
        `b4=${b4t16[0].saldo_tertahan} b5=${b5t16[0].saldo_tertahan}`);

  /* T17 — SQLite PK preservation & canonical read actions */
  console.log('\nT17: PK preservation & read handlers');
  const scPk = pool.db.prepare('PRAGMA table_info(system_config)').all().find(c => c.name === 'config_key');
  check('T17 system_config.config_key is PK', scPk && scPk.pk === 1);
  const arcPk = pool.db.prepare('PRAGMA table_info(bid_history_archive)').all().find(c => c.name === 'id');
  check('T17 bid_history_archive.id is PK', arcPk && arcPk.pk === 1);
  await dispatch(wsFor(3), { action: 'item', id: 171, payload: { itemId: 2 } }, ctx);
  check('T17 item handler returns item + variants',
        lastMsg.action === 'ok' && lastMsg.data.item.kode_item === 'ALO-ITM-000002' && lastMsg.data.item.variants.length === 2,
        JSON.stringify(lastMsg));
  await dispatch(wsFor(3), { action: 'list_auctions', id: 172, payload: { status: 'Aktif' } }, ctx);
  check('T17 list_auctions returns active sessions',
        lastMsg.action === 'ok' && lastMsg.data.auctions.length >= 1,
        JSON.stringify(lastMsg));
  await dispatch(wsFor(3), { action: 'bids', id: 173, payload: { auctionId: 1 } }, ctx);
  check('T17 bids returns riwayat_bid newest first',
        lastMsg.action === 'ok' && lastMsg.data.bids.length === 3 && Number(lastMsg.data.bids[0].amount) === 1150000,
        JSON.stringify(lastMsg));

  /* T18 — pending note when free balance < tax + service fee at settle */
  console.log('\nT18: settleEscrow insufficient addon balance note');
  await query('UPDATE bidder SET saldo_tersedia=0 WHERE id=4', []);
  await query("UPDATE sesi_lelang SET status_sesi='Aktif', waktu_selesai=DATETIME('now','+7 hours','-1 second') WHERE id=12", []);
  await engine.settleEscrow(12);
  const [trx18] = await query('SELECT catatan_transaksi FROM transaksi_escrow WHERE id_sesi_lelang=12', []);
  check('T18 pending note recorded', trx18.length === 1 && String(trx18[0].catatan_transaksi).includes('tertunda'), JSON.stringify(trx18));

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch(e => {
  console.error('FATAL:', e);
  process.exit(1);
});
