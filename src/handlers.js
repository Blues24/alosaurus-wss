/**
 * handlers.js — WebSocket action router & row-level locking bid/escrow logic.
 *
 * Aligned with the canonical alosaurus-db schema:
 *   bidder, seller, item, kurasi_lot, sesi_lelang, riwayat_bid,
 *   transaksi_escrow (+ kategori, rarity, platform, metode_pembayaran,
 *   jenis_pajak).
 *
 * WSS-only supporting tables (to be added to alosaurus-db by the DB team):
 *   settlement_ledger, item_variants, auction_watchers, notifications,
 *   system_config, auction_events.
 *
 * Client protocol (Java side):
 *   Every client->server message is JSON:
 *     { "action": "<name>", "id": <requestId>, "payload": {...} }
 *   Every server->client message is JSON:
 *     { "action": "ok|err|push", "id": <requestId>, "data": {...}, "error": {...} }
 *
 * Actions:
 *   ping          — heartbeat ack
 *   watch         — subscribe to an auction (auction_watchers)
 *   unwatch       — unsubscribe
 *   bids          — list bid history for a session (riwayat_bid)
 *   bid           — place a bid (row-level lock + bidder open-hold invariant)
 *   escrow_status — check active hold or settled transaksi_escrow for a session
 *   item          — fetch a single item snapshot + active sesi_lelang state
 *   list_auctions — list sesi_lelang by status_sesi
 *   notify        — mark notifications read
 */
'use strict';

const { query, tx } = require('./db');
const { dbTimeToMs, msToDbTime } = require('./timeutil');

/* ------------------------------------------------------------------
 * Session status constants (matches alosaurus-db & Go backend)
 * ------------------------------------------------------------------ */
const AUCTION = Object.freeze({
  WAITING:   'Menunggu',
  ACTIVE:    'Aktif',
  SETTLED:   'Selesai',
  CANCELLED: 'Dibatalkan',
});

const DEFAULT_ANTI_SNIPE_SEC = Math.max(0, Number(process.env.ANTI_SNIPE_WINDOW) || 30);

/* ------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------ */

class AbortTxError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

/**
 * Parse a positive safe integer id or BIGINT Rupiah amount
 * (rejects booleans, floats, arrays, objects, hex strings).
 */
function parsePosInt(v) {
  if (typeof v === 'number') {
    return Number.isSafeInteger(v) && v > 0 ? v : null;
  }
  if (typeof v === 'string') {
    const t = v.trim();
    if (!/^\d+$/.test(t)) return null;
    const n = Number(t);
    return Number.isSafeInteger(n) && n > 0 ? n : null;
  }
  return null;
}

async function getConfigNum(conn, key, fallback) {
  const [rows] = await conn.query(
    'SELECT value FROM system_config WHERE config_key = ?', [key]);
  const raw = rows[0] ? rows[0].value : null;
  const n = raw != null && String(raw).trim() !== '' ? Number(raw) : NaN;
  return Number.isFinite(n) ? n : fallback;
}

function ok(ws, id, data) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify({ action: 'ok', id, data })); } catch (_) {}
  }
}
function err(ws, id, code, message) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify({ action: 'err', id, error: { code, message } })); } catch (_) {}
  }
}

/** Fan out a push to every open socket registered under `userId`. */
function broadcastToUser(userRegistry, userId, action, data) {
  const sockets = userRegistry.get(userId);
  if (!sockets) return;
  const msg = JSON.stringify({ action: 'push', data: { [action]: data } });
  for (const ws of sockets) {
    if (ws.readyState === 1) {
      try { ws.send(msg); } catch (_) {}
    }
  }
}

/* ------------------------------------------------------------------
 * Core: place a bid with row-level lock + open-hold invariant
 *
 * Matches alosaurus-application-tier (internal/service/auction_service.go):
 *   - Only sesi_lelang.id_pemenang_sementara holds funds in bidder.saldo_tertahan.
 *   - Outbid incumbent's full hold returns to saldo_tersedia atomically.
 *   - Returning/incumbent bidder only tops up (amount - myHold).
 *   - riwayat_bid is append-only audit history.
 *   - Anti-snipe extends sesi_lelang.waktu_selesai directly.
 * ------------------------------------------------------------------ */
async function placeBid(ws, id, payload, ctx) {
  const auctionId = parsePosInt(payload.auctionId ?? payload.sesiId);
  // The bidder is always the logged-in identity on this socket
  // (ctx.actorId, set by handleLogin); a client-supplied bidderId
  // would let one socket debit another user's wallet.
  const bidderId = parsePosInt(ctx && ctx.actorId);
  // Money in alosaurus-db is BIGINT (whole IDR integer).
  const amt = parsePosInt(payload.amount);

  if (!auctionId || !bidderId || !amt) {
    return err(ws, id, 4000, 'login required; valid auctionId and positive integer amount required');
  }

  let result;
  try {
    await tx(async (c) => {
      // 1. Row-level lock the session (blocks concurrent bid writes).
      const [sRows] = await c.query(
        'SELECT * FROM sesi_lelang WHERE id = ? FOR UPDATE',
        [auctionId]
      );
      const sesi = sRows[0];
      if (!sesi) throw new AbortTxError(4040, 'Auction not found');

      if (sesi.status_sesi !== AUCTION.ACTIVE) {
        throw new AbortTxError(4090, `Auction is not live (status ${sesi.status_sesi})`);
      }

      // 2. Clock check first: bid must land within [waktu_mulai, waktu_selesai].
      const nowMs = Date.now();
      const mulaiMs = dbTimeToMs(sesi.waktu_mulai) ?? 0;
      const selesaiMs = dbTimeToMs(sesi.waktu_selesai) ?? 0;
      if (nowMs < mulaiMs || nowMs > selesaiMs) {
        throw new AbortTxError(4002, 'Auction has ended');
      }

      // 3. Validate amount >= harga_saat_ini + kelipatan_bid (matches Go backend).
      const current = Number(sesi.harga_saat_ini);
      const inc = Number(sesi.kelipatan_bid);
      if (!Number.isSafeInteger(inc) || inc < 0) {
        throw new AbortTxError(5000, 'Invalid session kelipatan_bid');
      }
      const minNext = current + inc;
      if (amt < minNext) {
        throw new AbortTxError(4001, `Bid must be >= ${minNext}`);
      }

      // 4. Resolve lot seller via kurasi_lot -> item.
      const [lotRows] = await c.query(
        `SELECT k.id_item, i.id_seller
           FROM kurasi_lot k
           JOIN item i ON i.id = k.id_item
          WHERE k.id = ? FOR UPDATE`,
        [sesi.id_kurasi_lot]
      );
      const lot = lotRows[0];
      if (!lot) throw new AbortTxError(4041, 'Item not found');
      if (Number(bidderId) === Number(lot.id_seller)) {
        throw new AbortTxError(4003, 'Seller cannot bid on own lot');
      }

      // 5. Lock the bidding bidder and verify account status.
      const [bRows] = await c.query(
        'SELECT saldo_tersedia, saldo_tertahan, status_akun FROM bidder WHERE id = ? FOR UPDATE',
        [bidderId]
      );
      const bidder = bRows[0];
      if (!bidder) throw new AbortTxError(4042, 'Bidder not found');
      if (String(bidder.status_akun || '').trim().toLowerCase() !== 'aktif') {
        throw new AbortTxError(4003, 'Bidder account is not active');
      }

      // 6. Compute open-hold delta & pre-check free balance BEFORE releasing
      //    previous winner's hold so a failed bid leaves all balances untouched.
      const prevWinner = sesi.id_pemenang_sementara != null ? Number(sesi.id_pemenang_sementara) : 0;
      const myHold = prevWinner === bidderId ? current : 0;
      const delta = amt - myHold;
      if (delta > 0 && Number(bidder.saldo_tersedia) < delta) {
        throw new AbortTxError(4004, 'Insufficient wallet balance');
      }

      // 7. Release previous winner's full hold immediately when outbid.
      if (prevWinner !== 0 && prevWinner !== bidderId) {
        const [rel] = await c.query(
          `UPDATE bidder
              SET saldo_tersedia = saldo_tersedia + ?,
                  saldo_tertahan = saldo_tertahan - ?
            WHERE id = ? AND saldo_tertahan >= ?`,
          [current, current, prevWinner, current]
        );
        if (!rel.affectedRows) {
          throw new AbortTxError(4091, 'Previous winner escrow hold mismatch');
        }
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (NULL, ?, ?, ?, 2)`,
          [auctionId, prevWinner, current]
        );
      }

      // 8. Hold new bidder's required delta (guarded against negative balance).
      if (delta > 0) {
        const [hold] = await c.query(
          `UPDATE bidder
              SET saldo_tersedia = saldo_tersedia - ?,
                  saldo_tertahan = saldo_tertahan + ?
            WHERE id = ? AND saldo_tersedia >= ?`,
          [delta, delta, bidderId, delta]
        );
        if (!hold.affectedRows) {
          throw new AbortTxError(4004, 'Insufficient wallet balance');
        }
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (NULL, ?, ?, ?, 0)`,
          [auctionId, bidderId, -delta]
        );
      }

      // 9. Anti-snipe: extend waktu_selesai directly when inside the window.
      const windowSec = Math.max(0, await getConfigNum(c, 'anti_snipe_window_sec', DEFAULT_ANTI_SNIPE_SEC));
      let extendedUntil = null;
      if (windowSec > 0 && nowMs + windowSec * 1000 >= selesaiMs) {
        extendedUntil = msToDbTime(selesaiMs + windowSec * 1000);
        await c.query(
          'UPDATE sesi_lelang SET waktu_selesai = ? WHERE id = ?',
          [extendedUntil, auctionId]
        );
      }

      // 10. Update session & append to riwayat_bid audit log.
      await c.query(
        `UPDATE sesi_lelang
            SET harga_saat_ini = ?, id_pemenang_sementara = ?
          WHERE id = ?`,
        [amt, bidderId, auctionId]
      );
      const nowDb = msToDbTime(nowMs);
      const [ins] = await c.query(
        `INSERT INTO riwayat_bid (id_sesi_lelang, id_bidder, nominal_bid, waktu_bid)
         VALUES (?, ?, ?, ?)`,
        [auctionId, bidderId, amt, nowDb]
      );
      const newBidId = ins.insertId;

      // 11. Outbid notification (WSS-only table).
      if (prevWinner && prevWinner !== bidderId) {
        await c.query(
          `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
           VALUES (?, ?, 'bid_outbid', ?)`,
          [prevWinner, auctionId, JSON.stringify({
            auction_id: auctionId,
            new_bidder_id: bidderId,
            new_amount: amt,
            your_amount: current,
          })]
        );
      }

      // 12. Audit event log (WSS-only table).
      await c.query(
        `INSERT INTO auction_events (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'bid', ?, ?, ?, ?)`,
        [auctionId, bidderId, sesi.status_sesi, sesi.status_sesi,
         JSON.stringify({
           bid_id: newBidId,
           amount: amt,
           previous_winner: prevWinner || null,
           extended_until: extendedUntil,
         })]
      );

      result = {
        auctionId,
        bidId: newBidId,
        amount: amt,
        highestBidderId: bidderId,
        previousWinner: prevWinner || null,
        extendedUntil,
      };
    });
  } catch (e) {
    if (e instanceof AbortTxError) {
      return err(ws, id, e.code, e.message);
    }
    throw e;
  }

  ok(ws, id, result);
  ctx.engine && ctx.engine.pushAuctionState(ctx, auctionId);
}

/* ------------------------------------------------------------------
 * Action handlers
 * ------------------------------------------------------------------ */

async function handlePing(ws, id) {
  ok(ws, id, { pong: Date.now() });
}

async function handleWatch(ws, id, payload, ctx) {
  const auctionId = parsePosInt(payload.auctionId ?? payload.sesiId);
  const userId = parsePosInt(ctx && ctx.actorId);
  if (!userId) return err(ws, id, 4000, 'login required');
  if (!auctionId) return err(ws, id, 4000, 'valid auctionId required');
  await query(
    `INSERT IGNORE INTO auction_watchers (user_id, auction_id) VALUES (?, ?)`,
    [userId, auctionId]
  );
  ok(ws, id, { watched: true, auctionId });
}

async function handleUnwatch(ws, id, payload, ctx) {
  const auctionId = parsePosInt(payload.auctionId ?? payload.sesiId);
  const userId = parsePosInt(ctx && ctx.actorId);
  if (!userId) return err(ws, id, 4000, 'login required');
  if (!auctionId) return err(ws, id, 4000, 'valid auctionId required');
  await query(
    `DELETE FROM auction_watchers WHERE user_id = ? AND auction_id = ?`,
    [userId, auctionId]
  );
  ok(ws, id, { unwatched: true, auctionId });
}

async function handleBids(ws, id, payload) {
  const auctionId = parsePosInt(payload.auctionId ?? payload.sesiId);
  if (!auctionId) return err(ws, id, 4000, 'valid auctionId required');
  const [rows] = await query(
    `SELECT b.id, b.id_sesi_lelang, b.id_bidder, b.nominal_bid AS amount,
            b.waktu_bid AS created_at, u.nama_bidder AS bidder_name
       FROM riwayat_bid b
       JOIN bidder u ON u.id = b.id_bidder
      WHERE b.id_sesi_lelang = ?
      ORDER BY b.id DESC
      LIMIT 50`,
    [auctionId]
  );
  ok(ws, id, { bids: rows });
}

async function handleItem(ws, id, payload) {
  const itemId = parsePosInt(payload.itemId);
  if (!itemId) return err(ws, id, 4000, 'valid itemId required');
  const [iRows] = await query(
    `SELECT i.id, i.kode_item, i.id_seller, i.id_kategori, i.id_platform, i.id_rarity,
            i.nama_item, i.harga_dasar, i.stok, i.status,
            kat.nama_kategori, p.nama_platform, r.nama_rarity,
            k.id AS id_kurasi_lot, k.status_kurasi, k.status_lot, k.catatan_kurator,
            s.id AS auction_id, s.status_sesi AS auction_status,
            s.harga_saat_ini AS current_bid, s.id_pemenang_sementara AS highest_bidder,
            s.kelipatan_bid AS min_increment, s.waktu_mulai AS started_at,
            s.waktu_selesai AS ends_at
       FROM item i
       LEFT JOIN kategori kat ON kat.id = i.id_kategori
       LEFT JOIN platform p ON p.id = i.id_platform
       LEFT JOIN rarity r ON r.id = i.id_rarity
       LEFT JOIN kurasi_lot k ON k.id_item = i.id
       LEFT JOIN sesi_lelang s ON s.id_kurasi_lot = k.id AND s.status_sesi IN ('Aktif', 'Menunggu')
      WHERE i.id = ?`,
    [itemId]
  );
  if (!iRows[0]) return err(ws, id, 4040, 'Item not found');
  const [vRows] = await query(
    `SELECT variant_key, variant_value FROM item_variants WHERE item_id = ?`,
    [itemId]
  );
  const item = iRows[0];
  item.variants = vRows;
  ok(ws, id, { item });
}

async function handleListAuctions(ws, id, payload) {
  const VALID = Object.values(AUCTION);
  const status = VALID.includes(payload.status) ? payload.status : AUCTION.ACTIVE;
  const limit = Math.min(
    Math.max(Math.trunc(Number(payload.limit) || 50), 1),
    200
  );
  const [rows] = await query(
    `SELECT s.id, s.id_kurasi_lot, s.waktu_mulai, s.waktu_selesai,
            s.kelipatan_bid, s.harga_saat_ini, s.id_pemenang_sementara, s.status_sesi,
            i.id AS item_id, i.kode_item, i.id_seller, i.nama_item, i.harga_dasar,
            kat.nama_kategori, p.nama_platform, r.nama_rarity
       FROM sesi_lelang s
       JOIN kurasi_lot k ON k.id = s.id_kurasi_lot
       JOIN item i ON i.id = k.id_item
       LEFT JOIN kategori kat ON kat.id = i.id_kategori
       LEFT JOIN platform p ON p.id = i.id_platform
       LEFT JOIN rarity r ON r.id = i.id_rarity
      WHERE s.status_sesi = ?
      ORDER BY s.waktu_selesai ASC
      LIMIT ?`,
    [status, limit]
  );
  ok(ws, id, { auctions: rows });
}

async function handleEscrowStatus(ws, id, payload, ctx) {
  const auctionId = parsePosInt(payload.auctionId ?? payload.sesiId);
  const userId = parsePosInt(ctx && ctx.actorId);
  if (!auctionId) return err(ws, id, 4000, 'valid auctionId required');
  if (!userId) return err(ws, id, 4000, 'login required');

  // Operator and admin may inspect any session's escrow; regular bidders
  // may only inspect their own settled transaksi_escrow or live hold.
  // (seller.id is a separate table namespace from bidder.id in alosaurus-db.)
  const [me] = await query('SELECT role FROM bidder WHERE id = ?', [userId]);
  const role = me[0] ? me[0].role : null;
  const isPrivileged = role === 'admin' || role === 'operator';

  const [settled] = await query(
    `SELECT t.id, t.kode_transaksi, t.id_sesi_lelang, t.id_bidder,
            t.id_metode_pembayaran, t.id_jenis_pajak, t.harga_terbentuk,
            t.biaya_aplikasi, t.nominal_pajak, t.total_bayar_bidder,
            t.dana_bersih_seller, t.waktu_transaksi, t.status_serah_terima,
            t.catatan_transaksi, u.nama_bidder AS bidder_name
       FROM transaksi_escrow t
       JOIN bidder u ON u.id = t.id_bidder
      WHERE t.id_sesi_lelang = ?
      ORDER BY t.id DESC LIMIT 1`,
    [auctionId]
  );

  if (settled.length > 0) {
    const t = settled[0];
    if (!isPrivileged && Number(t.id_bidder) !== userId) {
      return err(ws, id, 4003, 'Not authorized to inspect this escrow');
    }
    return ok(ws, id, { escrows: [t] });
  }

  // No settlement row yet: expose the live open hold on sesi_lelang.
  const [sRows] = await query(
    `SELECT s.id, s.harga_saat_ini, s.id_pemenang_sementara, s.status_sesi,
            u.nama_bidder AS bidder_name
       FROM sesi_lelang s
       LEFT JOIN bidder u ON u.id = s.id_pemenang_sementara
      WHERE s.id = ?`,
    [auctionId]
  );
  if (!sRows[0]) return err(ws, id, 4040, 'Auction not found');
  const s = sRows[0];
  if (s.id_pemenang_sementara == null) {
    if (!isPrivileged) {
      return err(ws, id, 4003, 'Not authorized to inspect this escrow');
    }
    return ok(ws, id, { escrows: [] });
  }
  if (!isPrivileged && Number(s.id_pemenang_sementara) !== userId) {
    return err(ws, id, 4003, 'Not authorized to inspect this escrow');
  }
  ok(ws, id, {
    escrows: [{
      id: null,
      id_sesi_lelang: s.id,
      id_bidder: Number(s.id_pemenang_sementara),
      bidder_name: s.bidder_name,
      amount: Number(s.harga_saat_ini),
      status: 'holding',
    }],
  });
}

async function handleNotifyRead(ws, id, payload, ctx) {
  const userId = parsePosInt(ctx && ctx.actorId);
  if (!userId) return err(ws, id, 4000, 'login required');
  const rawIds = payload.notifIds;
  if (rawIds == null) {
    await query(
      `UPDATE notifications SET is_read = 1 WHERE user_id = ? AND is_read = 0`,
      [userId]
    );
    return ok(ws, id, { read: true });
  }
  // When notifIds is provided, never fall through to marking all read.
  if (!Array.isArray(rawIds)) {
    return err(ws, id, 4000, 'notifIds must be an array of positive integers');
  }
  if (rawIds.length === 0) {
    return ok(ws, id, { read: true, count: 0 });
  }
  const clean = rawIds.slice(0, 100).map(parsePosInt).filter((n) => n !== null);
  if (clean.length === 0) {
    return err(ws, id, 4000, 'notifIds must contain positive integers');
  }
  const placeholders = clean.map(() => '?').join(',');
  await query(
    `UPDATE notifications SET is_read = 1 WHERE user_id = ? AND id IN (${placeholders})`,
    [userId, ...clean]
  );
  ok(ws, id, { read: true, count: clean.length });
}

/* ------------------------------------------------------------------
 * Router
 * ------------------------------------------------------------------ */
const ROUTES = Object.freeze({
  ping:          handlePing,
  watch:         handleWatch,
  unwatch:       handleUnwatch,
  bids:          handleBids,
  bid:           placeBid,
  item:          handleItem,
  list_auctions: handleListAuctions,
  escrow_status: handleEscrowStatus,
  notify:        handleNotifyRead,
});

/**
 * Dispatch one parsed WS message.
 * @param {import('ws').WebSocket} ws
 * @param {object} msg — parsed JSON
 * @param {object} ctx — { userRegistry, engine, actorId, log }
 */
async function dispatch(ws, msg, ctx) {
  // Identity for authz comes from the socket's logged-in user
  // (ws._userId, set by handleLogin), never from the client payload.
  ctx = { ...ctx, actorId: ctx.actorId ?? ws._userId };
  // Object.hasOwn stops action="toString" resolving to
  // Object.prototype.toString and being invoked.
  if (!Object.hasOwn(ROUTES, msg.action)) {
    return err(ws, msg.id ?? null, 4040, `Unknown action: ${msg.action}`);
  }
  const handler = ROUTES[msg.action];
  const payload = (msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload))
    ? msg.payload
    : {};
  try {
    await handler(ws, msg.id ?? null, payload, ctx);
  } catch (e) {
    // FK / deadlock errors -> surface generic code/message without leaking DB internals.
    const code = e.errno === 1213 ? 5001 : 5000; // 1213 = ER_LOCK_DEADLOCK
    const message = e.errno === 1213 ? 'lock conflict, please retry' : 'internal server error';
    err(ws, msg.id ?? null, code, message);
    ctx.log && ctx.log.warn(`dispatch[${msg.action}]`, e.message);
  }
}

module.exports = { dispatch, placeBid, broadcastToUser, parsePosInt, AUCTION };
