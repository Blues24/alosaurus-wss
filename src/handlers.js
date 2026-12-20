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
  ws.send(JSON.stringify({ action: 'ok', id, data }));
}
function err(ws, id, code, message) {
  ws.send(JSON.stringify({ action: 'err', id, error: { code, message } }));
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
  const { auctionId, bidderId, amount } = payload;

  if (!auctionId || !bidderId || amount == null || !(amount > 0)) {
    return err(ws, id, 4000, 'auctionId, bidderId, and amount > 0 required');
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
    if (auction.status !== AUCTION.ACTIVE)
      return void (result = { err: 4090, msg: `Auction is not active (status ${auction.status})` });

    // 2. Fetch item rules (increment, anti-snipe window).
    const [iRows] = await c.query(
      'SELECT starting_bid, min_increment, anti_snipe_win FROM items WHERE id = ?',
      [auction.item_id]
    );
    const item = iRows[0];
    if (!item) return void (result = { err: 4041, msg: 'Item not found' });

    // 3. Validate amount against current bid + increment.
    const current = Number(auction.current_bid);
    const minNext = Math.max(current + Number(item.min_increment), Number(item.starting_bid));
    if (Number(amount) < minNext)
      return void (result = { err: 4001, msg: `Bid must be >= ${minNext.toFixed(2)}` });

    // 4. Verify bidder is not the seller.
    if (Number(bidderId) === Number(auction.seller_id))
      return void (result = { err: 4003, msg: 'Seller cannot bid on own lot' });

    // 5. Ensure bidder wallet covers the amount (escrow pre-check).
    const [uRows] = await c.query(
      'SELECT wallet_balance FROM users WHERE id = ? FOR UPDATE',
      [bidderId]
    );
    const user = uRows[0];
    if (!user) return void (result = { err: 4042, msg: 'Bidder not found' });
    if (Number(user.wallet_balance) < Number(amount))
      return void (result = { err: 4004, msg: 'Insufficient wallet balance' });

    // 6. Anti-snipe: if we're inside the snipe window, extend ends_at.
    const now = new Date();
    const endsMs = new Date(auction.ends_at).getTime();
    const snipeWinMs = Number(item.anti_snipe_win) * 1000;
    // SQLite driver rejects Date objects; always store as ISO string.
    const extendedUntil = (now.getTime() > endsMs - snipeWinMs)
      ? new Date(endsMs + snipeWinMs * 2).toISOString()
      : null;

    // 7. Insert the new bid; mark the previous active one as overridden.
    let eIns = null;
    const ins = await c.query(
      `INSERT INTO bids (auction_id, bidder_id, amount, status, version)
       VALUES (?, ?, ?, 0, 1)`,
      [auctionId, bidderId, amount]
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
      [amount, bidderId, extendedUntil, auctionId]
    );

    // 9. Open / update the escrow hold for this bidder.
    const [eRows] = await c.query(
      `SELECT id, status, amount FROM escrow_accounts
        WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
      [auctionId, bidderId]
    );
    if (eRows.length === 0) {
      eIns = await c.query(
        `INSERT INTO escrow_accounts (auction_id, buyer_id, seller_id, amount, status)
         VALUES (?, ?, ?, ?, 0)`,
        [auctionId, bidderId, auction.seller_id, amount]
      );
      await c.query(
        `UPDATE users SET wallet_balance = wallet_balance - ? WHERE id = ?`,
        [amount, bidderId]
      );
      const [esRows] = await c.query(
        `SELECT id FROM escrow_accounts WHERE auction_id = ? AND buyer_id = ? AND status = 0`,
        [auctionId, bidderId]
      );
      const escrowId = esRows[0]?.id ?? eIns[0].insertId;
      await c.query(
        `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
         VALUES (?, ?, ?, ?, 0)`,
        [escrowId, auctionId, bidderId, -Number(amount)]
      );
    } else {
      // Existing hold: move funds to the new amount (top-up or release).
      const oldAmt = Number(eRows[0].amount);
      if (Number(amount) > oldAmt) {
        const delta = Number(amount) - oldAmt;
        await c.query(
          `UPDATE users SET wallet_balance = wallet_balance - ? WHERE id = ?`,
          [delta, bidderId]
        );
        await c.query(
          `UPDATE escrow_accounts SET amount = ? WHERE id = ?`,
          [amount, eRows[0].id]
        );
        await c.query(
          `INSERT INTO settlement_ledger (escrow_id, auction_id, user_id, delta, type)
           VALUES (?, ?, ?, ?, 0)`,
          [eRows[0].id, auctionId, bidderId, -delta]
        );
      }
    }
    // 10. Outbid notification to previous highest bidder.
    if (auction.highest_bidder && Number(auction.highest_bidder) !== Number(bidderId)) {
      await c.query(
        `INSERT INTO notifications (user_id, auction_id, ntype, payload_json)
         VALUES (?, ?, 'bid_outbid', ?)`,
        [auction.highest_bidder, auctionId,
         JSON.stringify({ newBidderId: bidderId, newAmount: Number(amount) })]
      );
    }

    // 11. Event log.
    await c.query(
      `INSERT INTO auction_events (auction_id, event_type, actor_id, prev_status, new_status, detail_json)
       VALUES (?, 'bid', ?, 0, 0, ?)`,
      [auctionId, bidderId,
       JSON.stringify({ bidId: newBidId, amount: Number(amount), extendedUntil })]
    );

    result = {
      auctionId,
      bidId: newBidId,
      amount: Number(amount),
      highestBidderId: Number(bidderId),
      extendedUntil: extendedUntil,
      escrowId: eRows.length ? eRows[0].id : (eIns ? eIns[0].insertId : null),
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
  const { userId, auctionId } = payload;
  if (!userId || !auctionId) return err(ws, id, 4000, 'userId and auctionId required');
  await query(
    `INSERT IGNORE INTO auction_watchers (user_id, auction_id) VALUES (?, ?)`,
    [userId, auctionId]
  );
  ok(ws, id, { watched: true, auctionId });
}

async function handleUnwatch(ws, id, payload, ctx) {
  const { userId, auctionId } = payload;
  if (!userId || !auctionId) return err(ws, id, 4000, 'userId and auctionId required');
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
  const [iRows] = await query(
    `SELECT i.*, a.id AS auction_id, a.status AS auction_status,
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
  const [rows] = await query(
    `SELECT a.*, i.title AS item_title, i.item_type,
            i.starting_bid, i.min_increment
       FROM auctions a JOIN items i ON i.id = a.item_id
      WHERE a.status = ?
      ORDER BY a.ends_at ASC`,
    [payload.status ?? AUCTION.ACTIVE]
  );
  ok(ws, id, { auctions: rows });
}

async function handleEscrowStatus(ws, id, payload, ctx) {
  const { auctionId } = payload;
  if (!auctionId) return err(ws, id, 4000, 'auctionId required');
  const [rows] = await query(
    `SELECT e.*, u.username AS buyer_name, s.username AS seller_name
       FROM escrow_accounts e
       JOIN users u ON u.id = e.buyer_id
       JOIN users s ON s.id = e.seller_id
      WHERE e.auction_id = ? AND e.status = 0`,
    [auctionId]
  );
  ok(ws, id, { escrows: rows });
}

async function handleNotifyRead(ws, id, payload, ctx) {
  const { userId, notifIds } = payload;
  if (!userId) return err(ws, id, 4000, 'userId required');
  if (Array.isArray(notifIds) && notifIds.length > 0) {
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
const ROUTES = {
  ping:          handlePing,
  watch:         handleWatch,
  unwatch:       handleUnwatch,
  bids:          handleBids,
  bid:           placeBid,
  item:          handleItem,
  list_auctions: handleListAuctions,
  escrow_status: handleEscrowStatus,
  notify:        handleNotifyRead,
};

/**
 * Dispatch one parsed WS message.
 * @param {import('ws').WebSocket} ws
 * @param {object} msg — parsed JSON
 * @param {object} ctx — { userRegistry, engine }
 */
async function dispatch(ws, msg, ctx) {
  const handler = ROUTES[msg.action];
  if (!handler) return err(ws, msg.id ?? null, 4040, `Unknown action: ${msg.action}`);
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
