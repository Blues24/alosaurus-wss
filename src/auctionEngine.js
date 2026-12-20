/**
 * auctionEngine.js — realtime 1s countdown loop, anti-sniping,
 * and auto-escrow settlement.
 *
 * One timer per active auction. No global loop: each lot gets
 * its own `setInterval` bound to its ends_at, so a slow lot never
 * delays a fast one.
 */
'use strict';

const { query, tx } = require('./db');
const { AUCTION, broadcastToUser } = require('./handlers');

/**
 * @param {object} deps
 * @param {import('./handlers').broadcastToUser} deps.broadcastToUser
 * @param {Map<number, Set<import('ws').WebSocket>>} deps.userRegistry
 * @param {() => void} deps.shutdown
 * @param {object} deps.log
 */
function createEngine(deps) {
  const { userRegistry, log } = deps;
  /** @type {Map<number, NodeJS.Timeout>} */
  const timers = new Map();

  /**
   * Register an auction for 1s ticking.
   * Skips if already tracked or if it's no longer active.
   */
  function track(auction) {
    if (timers.has(auction.id)) return;

    const timer = setInterval(() => tick(auction.id), 1000);
    timer.unref(); // don't hold the event loop open just for a timer
    timers.set(auction.id, timer);
    log.info(`engine: tracking auction ${auction.id}`);
  }

  /**
   * One second tick for a single auction.
   * Reads the current row (not cached) so external DB changes
   * (e.g. a bid handler that extended the timer) are respected.
   */
  async function tick(auctionId) {
    try {
      const [rows] = await query(
        `SELECT a.*, i.anti_snipe_win, i.min_increment, i.starting_bid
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
      const endsAt = new Date(auction.ends_at).getTime();
      const extendedUntil = auction.extended_until
        ? new Date(auction.extended_until).getTime()
        : null;

      // Effective end = the later of ends_at and extended_until.
      const effectiveEnd = Math.max(endsAt, extendedUntil || 0);
      const remainingMs = effectiveEnd - now;

      if (remainingMs > 0) {
        // Still live. If a snipe extension has expired, drop SNIPE_HOLD.
        if (auction.status === AUCTION.SNIPE_HOLD && remainingMs > 0) {
          await query(
            'UPDATE auctions SET status = ? WHERE id = ? AND status = ?',
            [AUCTION.ACTIVE, auctionId, AUCTION.SNIPE_HOLD]
          );
          log.info(`engine: auction ${auctionId} SNIPE_HOLD -> ACTIVE`);
        }
        return;
      }

      // --- Time is up. Decide final state. ---
      if (auction.highest_bidder == null) {
        // No bid ever landed. Expire without escrow.
        await settleExpired(auctionId, auction.seller_id);
      } else {
        // Winner exists. Open escrow settlement.
        await settleEscrow(auctionId, auction);
      }
    } catch (e) {
      log.error(`engine: tick ${auctionId} failed`, e.message);
    }
  }

  /**
   * No-bid path: mark EXPIRED, release any partial holds.
   */
  async function settleExpired(auctionId, sellerId) {
    await tx(async (c) => {
      await c.query(
        'UPDATE auctions SET status = ?, settled_at = NOW() WHERE id = ?',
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
      }
      await c.query(
        `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
         VALUES (?, ?, 'escrow_refunded', ?)`,
        [sellerId, auctionId, JSON.stringify({ reason: 'expired_no_bids' })]
      );
      await c.query(
        `INSERT INTO auction_events
           (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'expired', NULL, 0, ?, ?)`,
        [auctionId, AUCTION.EXPIRED,
         JSON.stringify({ refunded: holds.length })]
      );
    });
    untrack(auctionId);
    log.info(`engine: auction ${auctionId} EXPIRED, ${'holds refunded'}`);
  }

  /**
   * Winner path: transition to ESCROW, then to SETTLED after grace.
   * The escrow table already holds the winner's funds (written
   * by placeBid). Settlement just releases to the seller's wallet
   * and closes the lot.
   */
  async function settleEscrow(auctionId, auction) {
    const winnerId = Number(auction.highest_bidder);
    const sellerId = Number(auction.seller_id);
    const amount   = Number(auction.current_bid);

    await tx(async (c) => {
      // 1. Mark as escrow (transition state, not yet settled).
      await c.query(
        `UPDATE auctions SET status = ?, escrow_ref = ? WHERE id = ?`,
        [AUCTION.ESCROW, `esc-${auctionId}-${Date.now()}`, auctionId]
      );

      // 2. Close any stale holds, credit the seller, close the winner's hold.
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

      // 3. Winner's hold -> released (money already deducted at bid time).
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
          `UPDATE escrow_accounts
             SET status = 1, released_at = NOW()
           WHERE id = ?`,
          [winnerHold[0].id]
        );
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (?, ?, ?, ?, 1)`,
          [winnerHold[0].id, auctionId, sellerId, amount]
        );
      }

      // 4. Mark settled.
      await c.query(
        `UPDATE auctions SET status = ?, settled_at = NOW() WHERE id = ?`,
        [AUCTION.SETTLED, auctionId]
      );

      // 5. Winner notification.
      await c.query(
        `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
         VALUES (?, ?, 'won', ?)`,
        [winnerId, auctionId, JSON.stringify({ amount })]
      );

      // 6. Event.
      await c.query(
        `INSERT INTO auction_events
           (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
         VALUES (?, 'settled', ?, 0, ?, ?)`,
        [auctionId, winnerId, AUCTION.SETTLED,
         JSON.stringify({ winnerId, sellerId, amount, staleClosed: stale.length })]
      );
    });

    untrack(auctionId);
    log.info(`engine: auction ${auctionId} SETTLED -> ${winnerId} @ ${amount}`);

    // Push to both parties so the Java client can update instantly.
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
   * Boot: pick up every active / snipe_hold auction and start its timer.
   * Called once from server.js on startup.
   */
  async function recover() {
    const [rows] = await query(
      `SELECT id FROM auctions WHERE status IN (?, ?)`,
      [AUCTION.ACTIVE, AUCTION.SNIPE_HOLD]
    );
    for (const r of rows) track({ id: r.id });
    log.info(`engine: recovered ${rows.length} live auctions`);
  }

  /**
   * Called when the engine wants to extend an auction after a
   * snipe-window bid. The 1s timer will pick it up automatically
   * (tick reads the fresh row each second).
   */
  function refresh(auctionId) {
    // No-op — tick() already re-reads the row every second.
    // Existed as a hook for external callers if logic grows.
  }

  /**
   * Stop all timers. Call on graceful shutdown.
   */
  function stop() {
    for (const [id, t] of timers) { clearInterval(t); timers.delete(id); }
    log.info('engine: all timers stopped');
  }

  return { track, tick, stop, recover, pushAuctionState, refresh };
}

module.exports = { createEngine };
