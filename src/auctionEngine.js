/**
 * auctionEngine.js — realtime 1s countdown loop, anti-sniping,
 * and auto-escrow settlement.
 *
 * One timer per active auction. No global loop: each lot gets its
 * own `setInterval` bound to its ends_at, so a slow lot never delays
 * a fast one.
 *
 * Concurrency:
 *   - tick() holds a per-auction "running" flag so a slow tick can
 *     never overlap with the next 1s tick for the same lot.
 *   - settleEscrow / settleExpired lock the auction row FOR UPDATE
 *     and only proceed if status is still ACTIVE/SNIPE_HOLD, so a
 *     late placeBid can't race the settlement and settle twice.
 */
'use strict';

const { query, tx } = require('./db');
const { AUCTION, broadcastToUser } = require('./handlers');
const { dbTimeToMs, msToDbTime } = require('./timeutil');

/**
 * Parse a DB timestamp to epoch ms. See timeutil.js for the rules:
 * 'YYYY-MM-DD HH:MM:SS' is read as UTC; ISO-8601 offsets are
 * respected.
 */
function parseDbTime(v) { return dbTimeToMs(v); }

function msToDb(ms) { return msToDbTime(ms); }

async function getConfig(conn, key, fallback) {
  const [rows] = await conn.query(
    'SELECT value FROM system_config WHERE config_key = ?', [key]);
  return rows[0] ? Number(rows[0].value) : fallback;
}

function createEngine(deps) {
  const { userRegistry, log } = deps;
  /** @type {Map<number, NodeJS.Timeout>} */
  const timers = new Map();
  /** @type {Set<number>} — auction ids whose tick is in flight. */
  const runningTicks = new Set();

  /**
   * Register an auction for 1s ticking.
   * Skips if already tracked.
   */
  function track(auctionId) {
    if (timers.has(auctionId)) return;
    const timer = setInterval(() => {
      // Overlap guard: skip the tick if the previous one is still
      // in flight (e.g. DB was slow). The next 1s interval retries.
      if (runningTicks.has(auctionId)) return;
      runningTicks.add(auctionId);
      tick(auctionId).catch((e) => {
        log.error(`engine: tick ${auctionId} failed`, e.message);
      }).finally(() => runningTicks.delete(auctionId));
    }, 1000);
    timer.unref();
    timers.set(auctionId, timer);
    log.info(`engine: tracking auction ${auctionId}`);
  }

  /**
   * One second tick for a single auction.
   * Reads the current row (not cached) so external DB changes
   * (e.g. a bid handler that extended the timer) are respected.
   */
  async function tick(auctionId) {
    const [rows] = await query(
      `SELECT a.*, i.anti_snipe_win, i.min_increment, i.starting_bid,
              i.reserve_price
         FROM auctions a JOIN items i ON i.id = a.item_id
        WHERE a.id = ? AND a.status IN (?, ?)`,
      [auctionId, AUCTION.ACTIVE, AUCTION.SNIPE_HOLD]
    );
    const auction = rows[0];
    if (!auction) {
      // Auction was settled or cancelled out of band.
      untrack(auctionId);
      return;
    }

    const now = Date.now();
    const endsAt = dbTimeToMs(auction.ends_at) ?? 0;
    const extendedUntil = auction.extended_until
      ? (dbTimeToMs(auction.extended_until) || 0)
      : 0;

    // Effective end = the later of ends_at and extended_until.
    const effectiveEnd = Math.max(endsAt, extendedUntil);
    const remainingMs = effectiveEnd - now;

    if (remainingMs > 0) {
      // Still live. If a snipe extension has lapsed, drop SNIPE_HOLD.
      if (auction.status === AUCTION.SNIPE_HOLD) {
        const [res] = await query(
          `UPDATE auctions SET status = ?
            WHERE id = ? AND status = ?`,
          [AUCTION.ACTIVE, auctionId, AUCTION.SNIPE_HOLD]
        );
        // query() returns [okPacket, fields] for non-SELECT.
        if (res.affectedRows > 0)
          log.info(`engine: auction ${auctionId} SNIPE_HOLD -> ACTIVE`);
      }
      return;
    }

    // --- Time is up. Decide final state. ---
    if (auction.highest_bidder == null) {
      await settleExpired(auctionId);
    } else {
      await settleEscrow(auctionId, auction);
    }
  }

  /**
   * No-bid path: mark EXPIRED, release any partial holds.
   * Locks the row and guards on status so a concurrent placeBid or
   * a duplicate tick cannot double-settle.
   */
  async function settleExpired(auctionId) {
    let settled = false;
    await tx(async (c) => {
      // Lock the row; only proceed if still live.
      const [aRows] = await c.query(
        'SELECT status FROM auctions WHERE id = ? FOR UPDATE', [auctionId]
      );
      const a = aRows[0];
      if (!a || (a.status !== AUCTION.ACTIVE && a.status !== AUCTION.SNIPE_HOLD))
        return; // somebody already settled/changed it
      const prevStatus = a.status; // capture BEFORE the UPDATE below

      await c.query(
        `UPDATE auctions SET status = ?, settled_at = NOW() WHERE id = ?`,
        [AUCTION.EXPIRED, auctionId]
      );

      // Refund every active escrow hold on this lot.
      const [holds] = await c.query(
        `SELECT id, buyer_id, amount FROM escrow_accounts
          WHERE auction_id = ? AND status = 0`,
        [auctionId]
      );
      for (const h of holds) {
        await c.query(
          `UPDATE users SET wallet_balance = wallet_balance + ? WHERE id = ?`,
          [h.amount, h.buyer_id]
        );
        await c.query(
          `UPDATE escrow_accounts SET status = 2, released_at = NOW() WHERE id = ?`,
          [h.id]
        );
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (?, ?, ?, ?, 2)`,
          [h.id, auctionId, h.buyer_id, Number(h.amount)]
        );
        await c.query(
          `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
           VALUES (?, ?, 'escrow_refunded', ?)`,
          [h.buyer_id, auctionId, JSON.stringify({ reason: 'expired_no_bids' })]
        );
      }

      await c.query(
        `INSERT INTO auction_events
           (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'expired', NULL, ?, ?, ?)`,
        [auctionId, prevStatus, AUCTION.EXPIRED,
         JSON.stringify({ refunded: holds.length })]
      );
      settled = true;
    });
    if (settled) {
      untrack(auctionId);
      log.info(`engine: auction ${auctionId} EXPIRED, holds refunded`);
    }
  }

  /**
   * Winner path: transition ACTIVE -> ESCROW -> SETTLED.
   *
   * Applies the settlement_grace window: after the clock runs out,
   * the lot sits in ESCROW for SETTLEMENT_GRACE seconds before the
   * winner's hold is released to the seller. This gives the parties
   * a short dispute window. The winner's funds are already held in
   * escrow (written by placeBid); only the release is delayed.
   */
  async function settleEscrow(auctionId, auction) {
    const winnerId = Number(auction.highest_bidder);
    const sellerId = Number(auction.seller_id);

    let amount = 0;
    let staleClosed = 0;
    let applied = false;
    let sold = false; // true only on the winner-credited path
    let graceMs = 0;

    const grace = await tx(async (c) => {
      // Re-read the row under lock; only settle if still live and
      // the winner hasn't changed since tick() read it.
      const [aRows] = await c.query(
        `SELECT a.*, i.reserve_price FROM auctions a
           JOIN items i ON i.id = a.item_id
          WHERE a.id = ? FOR UPDATE`,
        [auctionId]
      );
      const cur = aRows[0];
      if (!cur) return 0;
      const status = cur.status;
      if (status !== AUCTION.ACTIVE && status !== AUCTION.SNIPE_HOLD)
        return 0; // already settled or expired elsewhere

      amount = Number(cur.current_bid);
      const reserve = Number(cur.reserve_price);

      // If the final bid is below a set reserve price, the lot does
      // not sell: expire it and refund all holds instead.
      if (cur.reserve_price != null && amount < reserve) {
        await c.query(
          `UPDATE auctions SET status = ?, settled_at = NOW() WHERE id = ?`,
          [AUCTION.EXPIRED, auctionId]
        );
        const [holds] = await c.query(
          `SELECT id, buyer_id, amount FROM escrow_accounts
            WHERE auction_id = ? AND status = 0`, [auctionId]);
        for (const h of holds) {
          await c.query(
            `UPDATE users SET wallet_balance = wallet_balance + ? WHERE id = ?`,
            [h.amount, h.buyer_id]);
          await c.query(
            `UPDATE escrow_accounts SET status = 2, released_at = NOW() WHERE id = ?`,
            [h.id]);
          await c.query(
            `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
             VALUES (?, ?, ?, ?, 2)`,
            [h.id, auctionId, h.buyer_id, Number(h.amount)]);
          // Notify each refunded bidder (mirrors settleExpired).
          await c.query(
            `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
             VALUES (?, ?, 'escrow_refunded', ?)`,
            [h.buyer_id, auctionId,
             JSON.stringify({ reason: 'below_reserve', amount: Number(h.amount) })]);
        }
        await c.query(
          `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
           VALUES (?, ?, 'lost', ?)`,
          [winnerId, auctionId, JSON.stringify({ reason: 'below_reserve', amount })]);
        await c.query(
          `INSERT INTO auction_events
             (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
           VALUES (?, 'expired', ?, ?, ?, ?)`,
          [auctionId, winnerId, status, AUCTION.EXPIRED,
           JSON.stringify({ reason: 'below_reserve', amount, reserve })]);
        applied = true;
        // sold stays false: no broadcast, lot went below reserve.
        return 0;
      }

      // 1. Move to ESCROW; the winner's funds stay held in escrow
      //    until the grace window below elapses, so a dispute can
      //    still be raised before the sale is finalised.
      await c.query(
        `UPDATE auctions SET status = ?, escrow_ref = ? WHERE id = ?`,
        [AUCTION.ESCROW, `esc-${auctionId}-${Date.now()}`, auctionId]
      );

      // 2. Refund every non-winner hold immediately (they lost at
      //    the close regardless of the grace window).
      const [stale] = await c.query(
        `SELECT id, buyer_id, amount FROM escrow_accounts
          WHERE auction_id = ? AND status = 0 AND buyer_id != ?`,
        [auctionId, winnerId]
      );
      for (const s of stale) {
        await c.query(
          `UPDATE users SET wallet_balance = wallet_balance + ? WHERE id = ?`,
          [s.amount, s.buyer_id]
        );
        await c.query(
          `UPDATE escrow_accounts SET status = 2, released_at = NOW() WHERE id = ?`,
          [s.id]
        );
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (?, ?, ?, ?, 2)`,
          [s.id, auctionId, s.buyer_id, Number(s.amount)]
        );
        await c.query(
          `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
           VALUES (?, ?, 'escrow_refunded', ?)`,
          [s.buyer_id, auctionId, JSON.stringify({ reason: 'outbid_settled' })]
        );
      }
      staleClosed = stale.length;

      // 3. escrow_opened event: the winner's hold is now locked in.
      await c.query(
        `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
         VALUES (?, ?, 'escrow_opened', ?)`,
        [winnerId, auctionId, JSON.stringify({ amount })]
      );
      await c.query(
        `INSERT INTO auction_events
           (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'escrow_opened', ?, ?, ?, ?)`,
        [auctionId, winnerId, status, AUCTION.ESCROW,
         JSON.stringify({ winnerId, amount, staleClosed })]
      );

      // 4. Grace window: settle now when 0, otherwise defer the
      //    winner's release until releaseEscrow() fires (below).
      const graceSec = await getConfig(c, 'settlement_grace_sec', 0);
      if (graceSec <= 0) {
        await finalizeSettlement(c, auctionId, winnerId, sellerId,
          amount, status, staleClosed);
        sold = true; // winner credited inside this tx
        return 0;
      }
      return graceSec * 1000; // caller schedules releaseEscrow()
    });

    // tx() returns fn's return value: 0 (settled/expired in-transaction
    // or lost the race) or graceSec*1000 (winner's release is deferred).
    graceMs = grace;

    if (!applied && !sold && graceMs === 0) return; // lost the race

    if (graceMs > 0) {
      // Stop the 1s tick BEFORE installing the grace timer, otherwise
      // the leaked interval overwrites nothing but keeps polling and
      // its next tick calls untrack(), which would clear this very
      // grace timer and leave the lot stuck in ESCROW.
      untrack(auctionId);
      const g = setTimeout(() => {
        releaseEscrow(auctionId, winnerId, sellerId, amount, staleClosed)
          .catch((e) => log.error(`engine: releaseEscrow ${auctionId}`, e.message));
      }, graceMs);
      g.unref();
      log.info(`engine: auction ${auctionId} ESCROW, releasing in ${graceMs}ms`);
      return;
    }

    // graceMs === 0: finalise happened inside the tx above.
    untrack(auctionId);
    log.info(`engine: auction ${auctionId} ${sold ? 'SETTLED' : 'EXPIRED (below reserve)'} -> ${winnerId} @ ${amount}`);

    if (sold) {
      broadcastToUser(userRegistry, winnerId, 'won',
        { auctionId, amount, sellerId });
      broadcastToUser(userRegistry, sellerId, 'sold',
        { auctionId, buyerId: winnerId, amount });
    } else {
      broadcastToUser(userRegistry, winnerId, 'lost',
        { auctionId, reason: 'below_reserve', amount });
    }
  }

  /**
   * Final credit: move the winner's held funds to the seller, close
   * the lot, notify both parties. Shared by the immediate path
   * (grace = 0, called inside the settleEscrow tx) and the deferred
   * path (releaseEscrow, called after the grace timer fires).
   */
  async function finalizeSettlement(c, auctionId, winnerId, sellerId,
                                    amount, prevStatus, staleClosed) {
    const [winnerHold] = await c.query(
      `SELECT id FROM escrow_accounts
        WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
      [auctionId, winnerId]
    );
    if (winnerHold[0]) {
      await c.query(
        `UPDATE users SET wallet_balance = wallet_balance + ? WHERE id = ?`,
        [amount, sellerId]
      );
      await c.query(
        `UPDATE escrow_accounts SET status = 1, released_at = NOW() WHERE id = ?`,
        [winnerHold[0].id]
      );
      await c.query(
        `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
         VALUES (?, ?, ?, ?, 1)`,
        [winnerHold[0].id, auctionId, sellerId, amount]
      );
    }
    await c.query(
      `UPDATE auctions SET status = ?, settled_at = NOW() WHERE id = ?`,
      [AUCTION.SETTLED, auctionId]
    );
    await c.query(
      `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
       VALUES (?, ?, 'won', ?)`,
      [winnerId, auctionId, JSON.stringify({ amount })]
    );
    await c.query(
      `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
       VALUES (?, ?, 'escrow_released', ?)`,
      [sellerId, auctionId, JSON.stringify({ winnerId, amount })]
    );
    await c.query(
      `INSERT INTO auction_events
         (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
       VALUES (?, 'settled', ?, ?, ?, ?)`,
      [auctionId, winnerId, prevStatus, AUCTION.SETTLED,
       JSON.stringify({ winnerId, sellerId, amount, staleClosed })]
    );
  }

  /**
   * Deferred settlement: run after settlement_grace_sec elapses.
   * Re-locks the row and refuses to run if the lot was cancelled /
   * refunded out of band during the grace window.
   */
  async function releaseEscrow(auctionId, winnerId, sellerId, amount, staleClosed) {
    await tx(async (c) => {
      const [rows] = await c.query(
        'SELECT status, current_bid, highest_bidder FROM auctions WHERE id = ? FOR UPDATE',
        [auctionId]
      );
      const a = rows[0];
      if (!a || a.status !== AUCTION.ESCROW) return; // cancelled / settled elsewhere
      await finalizeSettlement(c, auctionId, winnerId, sellerId,
        Number(a.current_bid), AUCTION.ESCROW, staleClosed);
    });
    untrack(auctionId);
    log.info(`engine: auction ${auctionId} SETTLED (after grace) -> ${winnerId} @ ${amount}`);
    broadcastToUser(userRegistry, winnerId, 'won',
      { auctionId, amount, sellerId });
    broadcastToUser(userRegistry, sellerId, 'sold',
      { auctionId, buyerId: winnerId, amount });
  }

  function untrack(auctionId) {
    const t = timers.get(auctionId);
    if (t) { clearInterval(t); timers.delete(auctionId); }
  }

  /**
   * Push a fresh auction snapshot to all watchers of this lot.
   * Called after every successful bid.
   */
  async function pushAuctionState(ctx, auctionId) {
    try {
      const [rows] = await query(
        `SELECT a.id, a.current_bid, a.highest_bidder, a.status, a.ends_at,
                a.extended_until, i.title AS item_title
           FROM auctions a JOIN items i ON i.id = a.item_id
          WHERE a.id = ?`,
        [auctionId]
      );
      const a = rows[0];
      if (!a) return;

      const [watchers] = await query(
        `SELECT user_id FROM auction_watchers WHERE auction_id = ?`,
        [auctionId]
      );
      const payload = {
        auctionId,
        currentBid: Number(a.current_bid),
        highestBidderId: a.highest_bidder ? Number(a.highest_bidder) : null,
        status: a.status,
        endsAt: a.ends_at,
        extendedUntil: a.extended_until,
        itemTitle: a.item_title,
      };
      for (const w of watchers) {
        broadcastToUser(userRegistry, Number(w.user_id), 'auction_state', payload);
      }
    } catch (e) {
      log.error(`engine: pushAuctionState ${auctionId}`, e.message);
    }
  }

  /**
   * Boot: pick up every live / in-grace auction and start its timer.
   * Called from server.js on startup AND after any new auction is
   * created while the server is running.
   *
   * ESCROW lots (winner held, awaiting the grace window) are
   * re-scheduled with a fresh releaseEscrow() timer so a restart
   * does not leave the lot stuck forever.
   */
  async function recover() {
    const [live] = await query(
      `SELECT id FROM auctions WHERE status IN (?, ?)`,
      [AUCTION.ACTIVE, AUCTION.SNIPE_HOLD]
    );
    for (const r of live) track(r.id);

    const [inGrace] = await query(
      `SELECT id, highest_bidder, seller_id, current_bid FROM auctions
        WHERE status = ?`,
      [AUCTION.ESCROW]
    );
    for (const r of inGrace) {
      const winnerId = Number(r.highest_bidder);
      const sellerId = Number(r.seller_id);
      const amount = Number(r.current_bid);
      const graceMs = 10000; // conservative default; matches the schema seed
      const g = setTimeout(() => {
        releaseEscrow(r.id, winnerId, sellerId, amount, 0)
          .catch((e) => log.error(`engine: releaseEscrow ${r.id}`, e.message));
      }, graceMs);
      g.unref();
      log.info(`engine: re-scheduling ESCROW auction ${r.id} (grace ${graceMs}ms)`);
    }
    log.info(`engine: recovered ${live.length} live + ${inGrace.length} in-grace auctions`);
  }

  /**
   * Track a single newly-created live auction. Call this from the
   * create-auction handler so a lot opened mid-run gets a timer
   * without waiting for a process restart.
   */
  function trackNew(auctionId) {
    track(auctionId);
  }

  /** Stop all timers. Call on graceful shutdown. */
  function stop() {
    for (const [auctionId, t] of timers) { clearInterval(t); timers.delete(auctionId); }
    runningTicks.clear();
    log.info('engine: all timers stopped');
  }

  return {
    track, trackNew, tick, stop, recover,
    pushAuctionState,
    getConfig,
    _runningTicks: runningTicks,
  };
}

module.exports = { createEngine, parseDbTime, msToDb };
