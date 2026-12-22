/**
 * auctionEngine.js — realtime 1s countdown loop, anti-sniping,
 * and auto-escrow settlement.
 *
 * Aligned with the canonical alosaurus-db schema & Go backend:
 *   - Sessions live in sesi_lelang ('Menunggu' | 'Aktif' | 'Selesai' | 'Dibatalkan').
 *   - Active winner hold lives in bidder.saldo_tertahan (= harga_saat_ini).
 *   - Settlement writes one row to transaksi_escrow using jenis_pajak &
 *     metode_pembayaran (matching internal/service/fees.go).
 *
 * Concurrency:
 *   - tick() holds a per-auction "running" flag so a slow tick can
 *     never overlap with the next 1s tick for the same lot.
 *   - settleEscrow / settleExpired / releaseEscrow lock sesi_lelang
 *     FOR UPDATE and guard on status_sesi === 'Aktif' and waktu_selesai.
 */
'use strict';

const { query, tx } = require('./db');
const { AUCTION, broadcastToUser } = require('./handlers');
const { dbTimeToMs, msToDbTime } = require('./timeutil');

const DEFAULT_PLATFORM_FEE_PCT = (() => {
  const n = Number(process.env.PLATFORM_FEE_PCT);
  return Number.isFinite(n) && n >= 0 && n < 1 ? n : 0.05;
})();
const DEFAULT_TAX_ID = Math.max(1, Math.trunc(Number(process.env.DEFAULT_TAX_ID) || 3));
const DEFAULT_METODE_ID = Math.max(1, Math.trunc(Number(process.env.DEFAULT_METODE_ID) || 1));

function parseDbTime(v) { return dbTimeToMs(v); }
function msToDb(ms) { return msToDbTime(ms); }

/** Half-away-from-zero rounding matching Go's math.Round for non-negative values. */
function roundHalfUp(n) {
  return Math.floor(n + 0.5);
}

function formatCompactTimestamp(ms) {
  const d = new Date(ms + 7 * 60 * 60 * 1000);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getUTCFullYear()}${p(d.getUTCMonth() + 1)}${p(d.getUTCDate())}` +
         `${p(d.getUTCHours())}${p(d.getUTCMinutes())}${p(d.getUTCSeconds())}`;
}

async function getConfig(conn, key, fallback) {
  const [rows] = await conn.query(
    'SELECT value FROM system_config WHERE config_key = ?', [key]);
  const raw = rows[0] ? rows[0].value : null;
  const n = raw != null && String(raw).trim() !== '' ? Number(raw) : NaN;
  return Number.isFinite(n) ? n : fallback;
}

async function loadTaxRule(conn, taxId = DEFAULT_TAX_ID, metodeId = DEFAULT_METODE_ID) {
  const [rows] = await conn.query(
    `SELECT j.id AS pajak_id, j.persentase_tarif, j.dasar_pengenaan,
            m.id AS metode_id, m.biaya_layanan_tetap
       FROM jenis_pajak j
       JOIN metode_pembayaran m ON m.id = ?
      WHERE j.id = ? AND j.status = 'Aktif' AND m.status = 'Aktif'`,
    [metodeId, taxId]
  );
  if (!rows[0]) {
    throw new Error(`active tax/payment rule ${taxId}/${metodeId} not found`);
  }
  return {
    pajakId: Number(rows[0].pajak_id),
    metodeId: Number(rows[0].metode_id),
    persentaseTarif: Number(rows[0].persentase_tarif) / 100,
    dasarPengenaan: String(rows[0].dasar_pengenaan),
    biayaLayanan: Number(rows[0].biaya_layanan_tetap),
  };
}

/**
 * Compute settlement figures (mirrors alosaurus-application-tier internal/service/fees.go).
 */
function computeFees(harga, platformFeePct, rule) {
  const biayaAplikasi = roundHalfUp(harga * platformFeePct);
  const objek = rule.dasarPengenaan === 'biaya_aplikasi' ? biayaAplikasi : harga;
  const nominalPajak = roundHalfUp(objek * rule.persentaseTarif);
  return {
    biayaAplikasi,
    nominalPajak,
    totalBayarBidder: harga + nominalPajak + rule.biayaLayanan,
    danaBersihSeller: harga - biayaAplikasi,
  };
}

function createEngine(deps) {
  const { userRegistry, log } = deps;
  /** @type {Map<number, NodeJS.Timeout>} */
  const timers = new Map();
  /** @type {Map<number, NodeJS.Timeout>} */
  const graceTimers = new Map();
  /** @type {Set<number>} */
  const runningTicks = new Set();

  function scheduleGrace(auctionId, winnerId, amount, graceMs) {
    const prev = graceTimers.get(auctionId);
    if (prev) { clearTimeout(prev); graceTimers.delete(auctionId); }
    const g = setTimeout(() => {
      graceTimers.delete(auctionId);
      releaseEscrow(auctionId, winnerId, amount)
        .catch((e) => log.error(`engine: releaseEscrow ${auctionId}`, e.message));
    }, graceMs);
    g.unref();
    graceTimers.set(auctionId, g);
  }

  function track(auctionId) {
    if (timers.has(auctionId)) return;
    const timer = setInterval(() => {
      if (runningTicks.has(auctionId)) return;
      runningTicks.add(auctionId);
      tick(auctionId).catch((e) => {
        log.error(`engine: tick ${auctionId} failed`, e.message);
      }).finally(() => runningTicks.delete(auctionId));
    }, 1000);
    timer.unref();
    timers.set(auctionId, timer);
    log.info(`engine: tracking session ${auctionId}`);
  }

  async function tick(auctionId) {
    const [rows] = await query(
      `SELECT id, waktu_selesai, harga_saat_ini, id_pemenang_sementara, status_sesi
         FROM sesi_lelang
        WHERE id = ? AND status_sesi = ?`,
      [auctionId, AUCTION.ACTIVE]
    );
    const sesi = rows[0];
    if (!sesi) {
      untrack(auctionId);
      return;
    }

    const endsAt = dbTimeToMs(sesi.waktu_selesai) ?? 0;
    if (endsAt - Date.now() > 0) {
      return;
    }

    if (sesi.id_pemenang_sementara == null) {
      await settleExpired(auctionId);
    } else {
      await settleEscrow(auctionId, sesi);
    }
  }

  /**
   * No-bid path: mark sesi_lelang as 'Dibatalkan'.
   */
  async function settleExpired(auctionId) {
    let settled = false;
    await tx(async (c) => {
      const [sRows] = await c.query(
        `SELECT status_sesi, id_pemenang_sementara, waktu_selesai
           FROM sesi_lelang WHERE id = ? FOR UPDATE`,
        [auctionId]
      );
      const s = sRows[0];
      if (!s || s.status_sesi !== AUCTION.ACTIVE) return;
      if (s.id_pemenang_sementara != null) return;
      const endsMs = dbTimeToMs(s.waktu_selesai) ?? 0;
      if (endsMs > Date.now()) return;

      await c.query(
        `UPDATE sesi_lelang SET status_sesi = ? WHERE id = ?`,
        [AUCTION.CANCELLED, auctionId]
      );
      await c.query(
        `INSERT INTO auction_events
           (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'expired', NULL, ?, ?, ?)`,
        [auctionId, s.status_sesi, AUCTION.CANCELLED, JSON.stringify({ reason: 'dibatalkan-no-winner' })]
      );
      settled = true;
    });
    if (settled) {
      untrack(auctionId);
      log.info(`engine: session ${auctionId} Dibatalkan (no winner)`);
    }
  }

  /**
   * Winner path: settle sesi_lelang into transaksi_escrow.
   * Respects settlement_grace_sec (from system_config); when 0, settles
   * immediately in the same transaction; otherwise defers finalisation
   * via a grace timer.
   */
  async function settleEscrow(auctionId) {
    let winnerId = 0;
    let amount = 0;
    let sold = false;
    let graceMs = 0;

    const grace = await tx(async (c) => {
      const [sRows] = await c.query(
        `SELECT id, status_sesi, id_pemenang_sementara, harga_saat_ini, waktu_selesai
           FROM sesi_lelang WHERE id = ? FOR UPDATE`,
        [auctionId]
      );
      const cur = sRows[0];
      if (!cur || cur.status_sesi !== AUCTION.ACTIVE) return 0;
      if (cur.id_pemenang_sementara == null) return 0;
      const endsMs = dbTimeToMs(cur.waktu_selesai) ?? 0;
      if (endsMs > Date.now()) return 0;

      // Idempotency: if transaksi_escrow already exists, just mark Selesai.
      const [existing] = await c.query(
        `SELECT id FROM transaksi_escrow WHERE id_sesi_lelang = ? LIMIT 1`,
        [auctionId]
      );
      if (existing.length > 0) {
        await c.query(`UPDATE sesi_lelang SET status_sesi = ? WHERE id = ?`, [AUCTION.SETTLED, auctionId]);
        return 0;
      }

      winnerId = Number(cur.id_pemenang_sementara);
      amount = Number(cur.harga_saat_ini);

      const graceSec = await getConfig(c, 'settlement_grace_sec', 0);
      if (graceSec <= 0) {
        await finalizeSettlement(c, auctionId, winnerId, amount, cur.status_sesi);
        sold = true;
        return 0;
      }
      return graceSec * 1000;
    });

    graceMs = grace;
    if (graceMs > 0) {
      untrack(auctionId);
      scheduleGrace(auctionId, winnerId, amount, graceMs);
      log.info(`engine: session ${auctionId} awaiting grace (${graceMs}ms)`);
      return;
    }

    if (!sold) return;
    untrack(auctionId);
    log.info(`engine: session ${auctionId} Selesai -> bidder ${winnerId} @ ${amount}`);
    broadcastToUser(userRegistry, winnerId, 'won', { auctionId, amount });
  }

  /**
   * Final settlement write (shared by immediate settleEscrow and deferred releaseEscrow).
   */
  async function finalizeSettlement(c, auctionId, winnerId, harga, prevStatus) {
    // Lock winner row so saldo_tertahan / saldo_tersedia changes stay atomic.
    const [bRows] = await c.query(
      'SELECT id, saldo_tersedia, saldo_tertahan FROM bidder WHERE id = ? FOR UPDATE',
      [winnerId]
    );
    if (!bRows[0]) throw new Error(`winner bidder ${winnerId} not found`);

    const rule = await loadTaxRule(c);
    const fees = computeFees(harga, DEFAULT_PLATFORM_FEE_PCT, rule);

    // Close winner's open hold (= harga_terbentuk) out of saldo_tertahan.
    if (harga > 0) {
      const [rel] = await c.query(
        `UPDATE bidder
            SET saldo_tertahan = saldo_tertahan - ?
          WHERE id = ? AND saldo_tertahan >= ?`,
        [harga, winnerId, harga]
      );
      if (!rel.affectedRows) {
        throw new Error(`winner ${winnerId} holds less than final price ${harga}`);
      }
    }

    // Collect tax + payment service fee from free balance; record pending note if short.
    const addon = fees.nominalPajak + rule.biayaLayanan;
    let catatan = 'Pelunasan via saldo tertahan; menunggu konfirmasi serah terima aset';
    if (addon > 0) {
      const [chg] = await c.query(
        `UPDATE bidder
            SET saldo_tersedia = saldo_tersedia - ?
          WHERE id = ? AND saldo_tersedia >= ?`,
        [addon, winnerId, addon]
      );
      if (!chg.affectedRows) {
        catatan = `Pelunasan pajak+layanan Rp${addon} tertunda; saldo bidder ${winnerId} tidak cukup`;
      }
    }

    const nowMs = Date.now();
    const waktuDb = msToDbTime(nowMs);
    const kodeTrx = `ALO-TRX-${formatCompactTimestamp(nowMs)}-${auctionId}`;
    const [trxIns] = await c.query(
      `INSERT INTO transaksi_escrow (
          kode_transaksi, id_sesi_lelang, id_bidder, id_metode_pembayaran,
          id_jenis_pajak, harga_terbentuk, biaya_aplikasi, nominal_pajak,
          total_bayar_bidder, dana_bersih_seller, waktu_transaksi,
          status_serah_terima, catatan_transaksi
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Menunggu Serah Terima Aset', ?)`,
      [
        kodeTrx, auctionId, winnerId, rule.metodeId, rule.pajakId,
        harga, fees.biayaAplikasi, fees.nominalPajak,
        fees.totalBayarBidder, fees.danaBersihSeller, waktuDb, catatan,
      ]
    );
    const trxId = trxIns.insertId;

    await c.query(
      `UPDATE sesi_lelang SET status_sesi = ? WHERE id = ?`,
      [AUCTION.SETTLED, auctionId]
    );

    // WSS-only audit/notification tables.
    await c.query(
      `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type, ref)
       VALUES (?, ?, ?, ?, 1, ?)`,
      [trxId, auctionId, winnerId, -harga, kodeTrx]
    );
    await c.query(
      `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
       VALUES (?, ?, 'won', ?)`,
      [winnerId, auctionId, JSON.stringify({
        auction_id: auctionId,
        amount: harga,
        transaksi_id: trxId,
        kode_transaksi: kodeTrx,
      })]
    );
    await c.query(
      `INSERT INTO auction_events
         (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
       VALUES (?, 'settled', ?, ?, ?, ?)`,
      [auctionId, winnerId, prevStatus, AUCTION.SETTLED,
       JSON.stringify({
         winner_id: winnerId,
         amount: harga,
         transaksi_id: trxId,
         kode_transaksi: kodeTrx,
       })]
    );

    return { trxId, kodeTrx, fees };
  }

  /**
   * Deferred settlement executed after settlement_grace_sec elapses.
   */
  async function releaseEscrow(auctionId, winnerId, amount) {
    let settled = false;
    let settledWinnerId = winnerId;
    let settledAmount = amount;
    await tx(async (c) => {
      const [rows] = await c.query(
        `SELECT status_sesi, harga_saat_ini, id_pemenang_sementara, waktu_selesai
           FROM sesi_lelang WHERE id = ? FOR UPDATE`,
        [auctionId]
      );
      const s = rows[0];
      if (!s || s.status_sesi !== AUCTION.ACTIVE || s.id_pemenang_sementara == null) return;
      const endsMs = dbTimeToMs(s.waktu_selesai) ?? 0;
      if (endsMs > Date.now()) return;

      const [existing] = await c.query(
        `SELECT id FROM transaksi_escrow WHERE id_sesi_lelang = ? LIMIT 1`,
        [auctionId]
      );
      if (existing.length > 0) return;

      settledWinnerId = Number(s.id_pemenang_sementara);
      settledAmount = Number(s.harga_saat_ini);
      await finalizeSettlement(c, auctionId, settledWinnerId, settledAmount, s.status_sesi);
      settled = true;
    });
    if (!settled) return;
    untrack(auctionId);
    log.info(`engine: session ${auctionId} Selesai (after grace) -> bidder ${settledWinnerId} @ ${settledAmount}`);
    broadcastToUser(userRegistry, settledWinnerId, 'won',
      { auctionId, amount: settledAmount });
  }

  function untrack(auctionId) {
    const t = timers.get(auctionId);
    if (t) { clearInterval(t); timers.delete(auctionId); }
  }

  async function pushAuctionState(ctx, auctionId) {
    try {
      const [rows] = await query(
        `SELECT s.id, s.harga_saat_ini, s.id_pemenang_sementara, s.status_sesi,
                s.waktu_selesai, i.nama_item AS item_title
           FROM sesi_lelang s
           JOIN kurasi_lot k ON k.id = s.id_kurasi_lot
           JOIN item i ON i.id = k.id_item
          WHERE s.id = ?`,
        [auctionId]
      );
      const s = rows[0];
      if (!s) return;

      const [watchers] = await query(
        `SELECT user_id FROM auction_watchers WHERE auction_id = ?`,
        [auctionId]
      );
      const payload = {
        auctionId,
        currentBid: Number(s.harga_saat_ini),
        highestBidderId: s.id_pemenang_sementara != null ? Number(s.id_pemenang_sementara) : null,
        status: s.status_sesi,
        endsAt: s.waktu_selesai,
        itemTitle: s.item_title,
      };
      for (const w of watchers) {
        broadcastToUser(userRegistry, Number(w.user_id), 'auction_state', payload);
      }
    } catch (e) {
      log.error(`engine: pushAuctionState ${auctionId}`, e.message);
    }
  }

  async function recover() {
    const [live] = await query(
      `SELECT id FROM sesi_lelang WHERE status_sesi = ?`,
      [AUCTION.ACTIVE]
    );
    for (const r of live) track(r.id);
    log.info(`engine: recovered ${live.length} active sessions`);
  }

  function trackNew(auctionId) {
    track(auctionId);
  }

  function stop() {
    for (const [auctionId, t] of timers) { clearInterval(t); timers.delete(auctionId); }
    for (const [auctionId, g] of graceTimers) { clearTimeout(g); graceTimers.delete(auctionId); }
    runningTicks.clear();
    log.info('engine: all timers stopped');
  }

  return {
    track, trackNew, tick, stop, recover,
    settleEscrow, settleExpired, releaseEscrow,
    pushAuctionState,
    getConfig,
    computeFees,
    _runningTicks: runningTicks,
    _graceTimers: graceTimers,
  };
}

module.exports = { createEngine, parseDbTime, msToDb, computeFees, roundHalfUp };
