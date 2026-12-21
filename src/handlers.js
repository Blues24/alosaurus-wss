/**
 * handlers.js — WebSocket action router & row-level locking bid/escrow logic.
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
 *   bids          — list active bids for an auction
 *   bid           — place a bid (row-level lock + escrow hold)
 *   escrow_status — check escrow state for an auction
 *   item          — fetch a single item snapshot + live auction state
 *   list_auctions — active auctions
 *   notify        — mark notifications read
 */
'use strict';

const { query, tx } = require('./db');
const { dbTimeToMs, msToDbTime } = require('./timeutil');

/* ------------------------------------------------------------------
 * Auction status constants (mirrors schema.sql comments)
 * ------------------------------------------------------------------ */
const AUCTION = Object.freeze({
  ACTIVE: 0, SNIPE_HOLD: 1, ESCROW: 2, SETTLED: 3, CANCELLED: 4, EXPIRED: 5,
});

/* ------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------ */

function ok(ws, id, data) {
  if (ws.readyState === 1) ws.send(JSON.stringify({ action: 'ok', id, data }));
}
function err(ws, id, code, message) {
  if (ws.readyState === 1) ws.send(JSON.stringify({ action: 'err', id, error: { code, message } }));
}

/** Fan out a push to every open socket registered under `userId`. */
function broadcastToUser(userRegistry, userId, action, data) {
  const sockets = userRegistry.get(userId);
  if (!sockets) return;
  const msg = JSON.stringify({ action: 'push', data: { [action]: data } });
  for (const ws of sockets) {
    if (ws.readyState === 1) ws.send(msg);
  }
}

/* ------------------------------------------------------------------
 * Core: place a bid with row-level lock + escrow hold
 * ------------------------------------------------------------------ */
async function placeBid(ws, id, payload, ctx) {
  const { auctionId, amount } = payload;
  // The bidder is always the logged-in identity on this socket
  // (ctx.actorId, set by handleLogin); a client-supplied bidderId
  // would let one socket debit another user's wallet.
  const bidderId = ctx && ctx.actorId;

  // Amount is money: coerce to a finite number and round to cents so
  // the DECIMAL(12,2) column never sees float drift.
  const amt = Math.round(Number(amount) * 100) / 100;
  if (!auctionId || !bidderId || !Number.isFinite(amt) || !(amt > 0)) {
    return err(ws, id, 4000, 'login required; auctionId and finite amount > 0');
  }

  let result;
  await tx(async (c) => {
    // 1. Row-level lock the auction (blocks concurrent bid writes).
    const [aRows] = await c.query(
      'SELECT * FROM auctions WHERE id = ? FOR UPDATE',
      [auctionId]
    );
    const auction = aRows[0];
    if (!auction) return void (result = { err: 4040, msg: 'Auction not found' });
    // SNIPE_HOLD is still live (engine is just holding the clock);
    // both ACTIVE and SNIPE_HOLD accept bids.
    if (auction.status !== AUCTION.ACTIVE && auction.status !== AUCTION.SNIPE_HOLD)
      return void (result = { err: 4090, msg: `Auction is not live (status ${auction.status})` });

    // 2. Fetch item rules (increment, anti-snipe window, reserve).
    const [iRows] = await c.query(
      'SELECT starting_bid, min_increment, anti_snipe_win, reserve_price FROM items WHERE id = ?',
      [auction.item_id]
    );
    const item = iRows[0];
    if (!item) return void (result = { err: 4041, msg: 'Item not found' });

    // 2b. Clock check first: a bid must land before the effective end
    //    (ends_at or any snipe extension). Runs before amount
    //    validation so a late bid gets 4002, not a confusing 4001.
    const nowMs = Date.now();
    const endsMs = dbTimeToMs(auction.ends_at) ?? 0;
    const extMs = auction.extended_until ? (dbTimeToMs(auction.extended_until) || 0) : 0;
    const effectiveEndMs = Math.max(endsMs, extMs);
    if (nowMs >= effectiveEndMs)
      return void (result = { err: 4002, msg: 'Auction has ended' });

    // 3. Validate amount against current bid + increment.
    //    First bid (no winner yet) may open at exactly starting_bid;
    //    later bids must exceed the current bid by at least the
    //    increment. All money is rounded to cents so float drift
    //    (e.g. 1.10 + 0.20 = 1.3000000000000003) can't reject a
    //    valid bid.
    const hasWinner = auction.highest_bidder != null;
    const current = Math.round(Number(auction.current_bid) * 100) / 100;
    const inc = Math.round(Number(item.min_increment) * 100) / 100;
    const minNext = Math.round((hasWinner ? current + inc : Number(item.starting_bid)) * 100) / 100;
    if (amt < minNext)
      return void (result = { err: 4001, msg: `Bid must be >= ${minNext.toFixed(2)}` });

    // 3b. Reserve price (hidden floor): reject bids below it so the
    //    lot cannot settle below the seller's minimum. The response
    //    deliberately does NOT disclose the reserve amount.
    if (item.reserve_price != null && amt < Number(item.reserve_price))
      return void (result = { err: 4005, msg: 'Bid rejected' });

    // 4. Verify bidder is not the seller.
    if (Number(bidderId) === Number(auction.seller_id))
      return void (result = { err: 4003, msg: 'Seller cannot bid on own lot' });

    // 5. Wallet pre-check. If the bidder already holds an escrow on
    //    this auction, only the top-up delta must come out of the
    //    wallet; the already-held portion is not re-charged.
    const [ePre] = await c.query(
      `SELECT id, amount FROM escrow_accounts
        WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
      [auctionId, bidderId]
    );
    const existingHold = ePre.length > 0 ? Number(ePre[0].amount) : 0;
    const walletNeeded = Math.max(0, amt - existingHold);

    const [uRows] = await c.query(
      'SELECT wallet_balance FROM users WHERE id = ? FOR UPDATE',
      [bidderId]
    );
    const user = uRows[0];
    if (!user) return void (result = { err: 4042, msg: 'Bidder not found' });
    if (Number(user.wallet_balance) < walletNeeded)
      return void (result = { err: 4004, msg: 'Insufficient wallet balance' });

    // 6. Anti-snipe: if we're inside the snipe window, extend the
    //    effective end. The extension anchors to extended_until when
    //    a previous snipe already pushed the clock back; otherwise
    //    it anchors to ends_at. effectiveEndMs was computed in 2b.
    const snipeWinMs = Number(item.anti_snipe_win) * 1000;
    const extendedUntil = (nowMs > effectiveEndMs - snipeWinMs)
      ? msToDbTime(effectiveEndMs + snipeWinMs * 2)
      : null;

    // 7. Insert the new bid; mark the previous active one as overridden.
    let eIns = null;
    const ins = await c.query(
      `INSERT INTO bids (auction_id, bidder_id, amount, status, version)
       VALUES (?, ?, ?, 0, 1)`,
      [auctionId, bidderId, amt]
    );
    const newBidId = ins[0].insertId;
    await c.query(
      'UPDATE bids SET status = 1 WHERE auction_id = ? AND status = 0 AND id != ?',
      [auctionId, newBidId]
    );

    // 8. Update auction.
    await c.query(
      `UPDATE auctions
          SET current_bid = ?, highest_bidder = ?,
              extended_until = IFNULL(?, extended_until)
        WHERE id = ?`,
      [amt, bidderId, extendedUntil, auctionId]
    );

    // 9. Open / update the escrow hold for this bidder.
    if (existingHold === 0) {
      eIns = await c.query(
        `INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status)
         VALUES (?, ?, ?, ?, 0)`,
        [auctionId, bidderId, auction.seller_id, amt]
      );
      await c.query(
        `UPDATE users SET wallet_balance = wallet_balance - ? WHERE id = ?`,
        [amt, bidderId]
      );
      const escrowId = eIns[0].insertId;
      await c.query(
        `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
         VALUES (?, ?, ?, ?, 0)`,
        [escrowId, auctionId, bidderId, -amt]
      );
    } else if (amt > existingHold) {
      // Existing hold: top up only the delta.
      const delta = amt - existingHold;
      await c.query(
        `UPDATE users SET wallet_balance = wallet_balance - ? WHERE id = ?`,
        [delta, bidderId]
      );
      await c.query(
        `UPDATE escrow_accounts SET amount = ? WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
        [amt, auctionId, bidderId]
      );
      await c.query(
        `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
         SELECT id, ?, ?, ?, 0 FROM escrow_accounts
          WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
        [auctionId, bidderId, -delta, auctionId, bidderId]
      );
    }

    // 10. Outbid notification to previous highest bidder.
    if (auction.highest_bidder && Number(auction.highest_bidder) !== Number(bidderId)) {
      await c.query(
        `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
         VALUES (?, ?, 'bid_outbid', ?)`,
        [auction.highest_bidder, auctionId,
         JSON.stringify({ newBidderId: bidderId, newAmount: amt })]
      );
    }

    // 11. Event log (carry the real prev_status for audit).
    await c.query(
      `INSERT INTO auction_events (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
       VALUES (?, 'bid', ?, ?, ?, ?)`,
      [auctionId, bidderId, auction.status, auction.status,
       JSON.stringify({ bidId: newBidId, amount: amt, extendedUntil })]
    );

    result = {
      auctionId,
      bidId: newBidId,
      amount: amt,
      highestBidderId: Number(bidderId),
      extendedUntil: extendedUntil,
      escrowId: existingHold > 0
        ? Number(ePre[0].id ?? 0) || undefined
        : (eIns ? eIns[0].insertId : null),
    };
  });

  if (result && result.err) return err(ws, id, result.err, result.msg);
  ok(ws, id, result);
  // Push the new state to every watcher of this auction.
  ctx.engine && ctx.engine.pushAuctionState(ctx, auctionId);
}

/* ------------------------------------------------------------------
 * Action handlers
 * ------------------------------------------------------------------ */

async function handlePing(ws, id) {
  ok(ws, id, { pong: Date.now() });
}

async function handleWatch(ws, id, payload, ctx) {
  const { auctionId } = payload;
  const userId = ctx && ctx.actorId;
  if (!userId) return err(ws, id, 4000, 'login required');
  if (!auctionId) return err(ws, id, 4000, 'auctionId required');
  await query(
    `INSERT IGNORE INTO auction_watchers (user_id, auction_id) VALUES (?, ?)`,
    [userId, auctionId]
  );
  ok(ws, id, { watched: true, auctionId });
}

async function handleUnwatch(ws, id, payload, ctx) {
  const { auctionId } = payload;
  const userId = ctx && ctx.actorId;
  if (!userId) return err(ws, id, 4000, 'login required');
  if (!auctionId) return err(ws, id, 4000, 'auctionId required');
  await query(
    `DELETE FROM auction_watchers WHERE user_id = ? AND auction_id = ?`,
    [userId, auctionId]
  );
  ok(ws, id, { unwatched: true, auctionId });
}

async function handleBids(ws, id, payload, ctx) {
  const { auctionId } = payload;
  if (!auctionId) return err(ws, id, 4000, 'auctionId required');
  const [rows] = await query(
    `SELECT b.id, b.amount, b.status, b.created_at, u.username AS bidder_name
       FROM bids b JOIN users u ON u.id = b.bidder_id
      WHERE b.auction_id = ? AND b.status = 0
      ORDER BY b.amount DESC LIMIT 50`,
    [auctionId]
  );
  ok(ws, id, { bids: rows });
}

async function handleItem(ws, id, payload, ctx) {
  const { itemId } = payload;
  if (!itemId) return err(ws, id, 4000, 'itemId required');
  // Select item columns explicitly (not i.*) so the hidden
  // reserve_price floor never reaches the client.
  const [iRows] = await query(
    `SELECT i.id, i.seller_id, i.title, i.description, i.item_type,
            i.media_url, i.starting_bid, i.min_increment, i.duration_sec,
            i.anti_snipe_win, i.is_active, i.created_at,
            a.id AS auction_id, a.status AS auction_status,
            a.current_bid, a.highest_bidder, a.ends_at, a.extended_until
       FROM items i LEFT JOIN auctions a ON a.item_id = i.id AND a.status IN (0,1,2)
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

async function handleListAuctions(ws, id, payload, ctx) {
  const VALID = Object.values(AUCTION);
  const status = VALID.includes(payload.status) ? payload.status : AUCTION.ACTIVE;
  const limit = Math.min(
    Math.max(Math.trunc(Number(payload.limit) || 50), 1),
    200
  );
  const [rows] = await query(
    `SELECT a.*, i.title AS item_title, i.item_type,
            i.starting_bid, i.min_increment
       FROM auctions a JOIN items i ON i.id = a.item_id
      WHERE a.status = ?
      ORDER BY a.ends_at ASC
      LIMIT ?`,
    [status, limit]
  );
  ok(ws, id, { auctions: rows });
}

async function handleEscrowStatus(ws, id, payload, ctx) {
  const { auctionId } = payload;
  const userId = ctx && ctx.actorId;
  if (!auctionId) return err(ws, id, 4000, 'auctionId required');
  if (!userId) return err(ws, id, 4000, 'login required');
  // A user may inspect escrow state only for lots they participate in
  // (as bidder or as the lot's seller); admin may inspect any lot.
  // The identity is the socket's logged-in user, not client-supplied.
  let allowed = false;
  {
    const [me] = await query('SELECT role FROM users WHERE id = ?', [userId]);
    if (me[0] && me[0].role === 'admin') {
      allowed = true;
    } else {
      const [rows] = await query(
        `SELECT 1 FROM users u
          WHERE u.id = ? AND (
            u.id = (SELECT seller_id FROM auctions WHERE id = ?)
            OR EXISTS (SELECT 1 FROM escrow_accounts
                        WHERE auction_id = ? AND buyer_id = u.id)
          ) LIMIT 1`,
        [userId, auctionId, auctionId]
      );
      allowed = rows.length > 0;
    }
  }
  if (!allowed) return err(ws, id, 4003, 'Not authorized to inspect this escrow');
  const [escrows] = await query(
    `SELECT e.*, u.username AS buyer_name, s.username AS seller_name
       FROM escrow_accounts e
       JOIN users u ON u.id = e.buyer_id
       JOIN users s ON s.id = e.seller_id
      WHERE e.auction_id = ? AND e.status = 0`,
    [auctionId]
  );
  ok(ws, id, { escrows });
}

async function handleNotifyRead(ws, id, payload, ctx) {
  const userId = ctx && ctx.actorId;
  if (!userId) return err(ws, id, 4000, 'login required');
  let { notifIds } = payload || {};
  if (notifIds != null) {
    // Cap the batch and keep only numeric ids so the IN-list can't
    // be weaponised with a huge or malformed array.
    const clean = Array.isArray(notifIds)
      ? notifIds.map(Number).filter((n) => Number.isInteger(n) && n > 0)
      : [];
    notifIds = clean.slice(0, 100);
  }
  if (notifIds && notifIds.length > 0) {
    const placeholders = notifIds.map(() => '?').join(',');
    await query(
      `UPDATE notifications SET is_read = 1 WHERE user_id = ? AND id IN (${placeholders})`,
      [userId, ...notifIds]
    );
  } else {
    await query(
      `UPDATE notifications SET is_read = 1 WHERE user_id = ? AND is_read = 0`,
      [userId]
    );
  }
  ok(ws, id, { read: true });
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
  try {
    await handler(ws, msg.id ?? null, msg.payload || {}, ctx);
  } catch (e) {
    // FK / deadlock errors -> surface as 5000 but do NOT crash the loop.
    const code = e.errno === 1213 ? 5001 : 5000; // 1213 = ER_LOCK_DEADLOCK
    err(ws, msg.id ?? null, code, e.message);
    ctx.log && ctx.log.warn(`dispatch[${msg.action}]`, e.message);
  }
}

module.exports = { dispatch, placeBid, broadcastToUser, AUCTION };
