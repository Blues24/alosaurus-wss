-- ============================================================
-- ALOSARUS: Auction Live Online System
-- Data Tier: MariaDB/MySQL InnoDB DDL + seed data (12 tables)
--
-- Usage:
--   CREATE DATABASE alosaurus CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
--   USE alosaurus;
--   SOURCE schema.sql;
--
-- Design notes:
--   * All monetary values use DECIMAL(12,2). No floats.
--   * InnoDB only; foreign keys enabled where enforcement matters.
--   * `version` column on bids implements optimistic locking for
--     anti-snipe tie-breaks in concurrent bid streams.
--   * Status codes are TINYINT + a lookup note in the comment
--     (avoids string-compare hot paths on the 1s engine loop).
-- ============================================================

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- ------------------------------------------------------------
-- 1. users
--    Auth identity. The Java client handles login separately;
--    this table only persists the roster the engine needs.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
  id            INT UNSIGNED    NOT NULL AUTO_INCREMENT,
  username      VARCHAR(32)     NOT NULL,
  email         VARCHAR(255)    NULL,
  display_name  VARCHAR(64)     NULL,
  role          ENUM('buyer','seller','admin') NOT NULL DEFAULT 'buyer',
  wallet_balance DECIMAL(12,2)  NOT NULL DEFAULT 0.00,
  is_active     TINYINT(1)      NOT NULL DEFAULT 1,
  created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_username (username)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 2. items
--    The asset being auctioned: gaming account, rare item, voucher.
--    item_type ENUM drives which settlement rules the engine applies.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS items (
  id            INT UNSIGNED    NOT NULL AUTO_INCREMENT,
  seller_id     INT UNSIGNED    NOT NULL,
  title         VARCHAR(255)    NOT NULL,
  description   TEXT            NULL,
  item_type     ENUM('game_account','rare_item','voucher') NOT NULL,
  media_url     VARCHAR(512)    NULL,
  starting_bid  DECIMAL(12,2)   NOT NULL,
  min_increment DECIMAL(12,2)   NOT NULL DEFAULT 1.00,
  reserve_price DECIMAL(12,2)   NULL,          -- optional hidden reserve
  duration_sec  INT UNSIGNED    NOT NULL DEFAULT 30,   -- seconds for this lot
  anti_snipe_win INT UNSIGNED   NOT NULL DEFAULT 5,    -- bid-accepted window (s)
  is_active     TINYINT(1)      NOT NULL DEFAULT 1,
  created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_seller (seller_id),
  CONSTRAINT fk_items_seller FOREIGN KEY (seller_id) REFERENCES users (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 3. auctions
--    One auction row per live lot. The engine ticks this table.
--    status: 0=active 1=sniped_hold 2=escrow 3=settled 4=cancelled 5=expired
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS auctions (
  id              INT UNSIGNED  NOT NULL AUTO_INCREMENT,
  item_id         INT UNSIGNED  NOT NULL,
  seller_id       INT UNSIGNED  NOT NULL,
  highest_bidder  INT UNSIGNED  NULL,           -- current highest bidder (live)
  current_bid     DECIMAL(12,2) NOT NULL,
  status          TINYINT       NOT NULL DEFAULT 0,
  started_at      DATETIME      NOT NULL,
  ends_at         DATETIME      NOT NULL,
  extended_until  DATETIME      NULL,           -- anti-snipe extension (set when bid lands in window)
  escrow_ref      VARCHAR(64)   NULL,
  settled_at      DATETIME      NULL,
  created_at      DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_item (item_id),
  KEY idx_ends_status (status, ends_at),
  CONSTRAINT fk_auctions_item FOREIGN KEY (item_id) REFERENCES items (id),
  CONSTRAINT fk_auctions_seller FOREIGN KEY (seller_id) REFERENCES users (id),
  CONSTRAINT fk_auctions_highbidder FOREIGN KEY (highest_bidder) REFERENCES users (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 4. bids
--    Row-level locked during bid placement (SELECT ... FOR UPDATE).
--    version increments on every accepted bid -> client can detect
--    a stale snapshot before it renders the price.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bids (
  id            INT UNSIGNED   NOT NULL AUTO_INCREMENT,
  auction_id    INT UNSIGNED   NOT NULL,
  bidder_id     INT UNSIGNED   NOT NULL,
  amount        DECIMAL(12,2)   NOT NULL,
  status        TINYINT        NOT NULL DEFAULT 0,  -- 0=active 1=overridden 2=rejected
  version       INT UNSIGNED   NOT NULL DEFAULT 1,
  created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_auction_active (auction_id, status),
  CONSTRAINT fk_bids_auction FOREIGN KEY (auction_id) REFERENCES auctions (id),
  CONSTRAINT fk_bids_bidder  FOREIGN KEY (bidder_id)  REFERENCES users (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 5. escrow_accounts
--    One per live auction that has a committed bid. Holds funds in
--    limbo until settlement. status: 0=holding 1=released 2=refunded
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS escrow_accounts (
  id            INT UNSIGNED  NOT NULL AUTO_INCREMENT,
  auction_id    INT UNSIGNED  NOT NULL,
  buyer_id      INT UNSIGNED  NOT NULL,
  seller_id     INT UNSIGNED  NOT NULL,
  amount        DECIMAL(12,2)  NOT NULL,
  status        TINYINT      NOT NULL DEFAULT 0,  -- 0=holding 1=released 2=refunded
  locked_at     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  released_at   DATETIME     NULL,
  -- Non-null only while status=0 (holding) so UNIQUE enforces at most
  -- one active hold per (auction, buyer) while allowing unlimited
  -- released (1) and refunded (2) history rows in both MySQL and SQLite.
  active_key    TINYINT GENERATED ALWAYS AS (CASE WHEN status = 0 THEN 1 ELSE NULL END) STORED,
  PRIMARY KEY (id),
  UNIQUE KEY uq_escrow_active (auction_id, buyer_id, active_key),
  KEY idx_escrow_auction (auction_id),
  CONSTRAINT fk_escrow_auction FOREIGN KEY (auction_id) REFERENCES auctions (id),
  CONSTRAINT fk_escrow_buyer   FOREIGN KEY (buyer_id)   REFERENCES users (id),
  CONSTRAINT fk_escrow_seller  FOREIGN KEY (seller_id)  REFERENCES users (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 6. settlement_ledger
--    Immutable audit trail of every escrow state transition.
--    type: 0=hold 1=release 2=refund
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS settlement_ledger (
  id            INT UNSIGNED   NOT NULL AUTO_INCREMENT,
  escrow_id     INT UNSIGNED   NOT NULL,
  auction_id    INT UNSIGNED   NOT NULL,
  user_id       INT UNSIGNED   NOT NULL,
  delta         DECIMAL(12,2)   NOT NULL,   -- signed: -amount on hold, +amount on release
  type          TINYINT        NOT NULL,    -- 0=hold 1=release 2=refund
  ref           VARCHAR(64)    NULL,
  created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_ledger_escrow (escrow_id),
  KEY idx_ledger_user (user_id),
  CONSTRAINT fk_ledger_escrow FOREIGN KEY (escrow_id) REFERENCES escrow_accounts (id),
  CONSTRAINT fk_ledger_user   FOREIGN KEY (user_id)   REFERENCES users (id),
  CONSTRAINT fk_ledger_auction FOREIGN KEY (auction_id) REFERENCES auctions (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 7. item_variants
--    Condition / edition / serial for rare items. Null-safe for
--    game accounts and vouchers that don't carry variants.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS item_variants (
  id            INT UNSIGNED   NOT NULL AUTO_INCREMENT,
  item_id       INT UNSIGNED   NOT NULL,
  variant_key   VARCHAR(64)    NOT NULL,   -- e.g. "serial", "edition", "level"
  variant_value VARCHAR(255)   NULL,
  created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_item_variant (item_id, variant_key),
  CONSTRAINT fk_variant_item FOREIGN KEY (item_id) REFERENCES items (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 8. auction_watchers
--    Denormalized "is this user subscribed to this lot?" so the
--    engine can fan out ticks to only interested clients without
--    a JOIN on every heartbeat.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS auction_watchers (
  user_id       INT UNSIGNED   NOT NULL,
  auction_id    INT UNSIGNED   NOT NULL,
  created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (user_id, auction_id),
  KEY idx_auction (auction_id),
  CONSTRAINT fk_watch_user FOREIGN KEY (user_id)    REFERENCES users (id),
  CONSTRAINT fk_watch_auction FOREIGN KEY (auction_id) REFERENCES auctions (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 9. notifications
--    Server -> client push queue. The engine writes here; clients
--    drain via WS `push` action or poll.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS notifications (
  id            INT UNSIGNED   NOT NULL AUTO_INCREMENT,
  user_id       INT UNSIGNED   NOT NULL,
  auction_id    INT UNSIGNED   NULL,
  ntype         ENUM('bid_outbid','won','lost','escrow_opened','escrow_released','escrow_refunded','sniped_hold','extension') NOT NULL,
  payload_json  JSON           NULL,
  is_read       TINYINT(1)     NOT NULL DEFAULT 0,
  created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_notif_user_unread (user_id, is_read, created_at),
  CONSTRAINT fk_notif_user    FOREIGN KEY (user_id)    REFERENCES users (id),
  CONSTRAINT fk_notif_auction FOREIGN KEY (auction_id) REFERENCES auctions (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 10. system_config
--    Hot-reloadable knobs the engine reads at boot.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS system_config (
  config_key    VARCHAR(64)    NOT NULL,
  value         VARCHAR(255)   NOT NULL,
  description   VARCHAR(255)   NULL,
  updated_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (config_key)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 11. bid_history_archive
--    Overridden / rejected bids move here after 24h so the hot
--    bids table stays small and fast for the 1s engine.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bid_history_archive (
  id            INT UNSIGNED   NOT NULL,
  auction_id    INT UNSIGNED   NOT NULL,
  bidder_id     INT UNSIGNED   NOT NULL,
  amount        DECIMAL(12,2)   NOT NULL,
  status        TINYINT        NOT NULL,
  version       INT UNSIGNED   NOT NULL,
  created_at    DATETIME       NOT NULL,
  archived_at   DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
) ENGINE=InnoDB;

-- ------------------------------------------------------------
-- 12. auction_events
--    Append-only event log. Every state transition the engine
--    makes is journaled here for replay / audit / analytics.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS auction_events (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  auction_id    INT UNSIGNED   NOT NULL,
  event_type    VARCHAR(32)    NOT NULL,  -- 'started','bid','snipe_hold','extended','escrow_opened','settled','cancelled','expired'
  actor_id      INT UNSIGNED   NULL,
  prev_status   TINYINT       NULL,
  new_status    TINYINT       NULL,
  detail_json   JSON          NULL,
  created_at    DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  KEY idx_auction_type (auction_id, event_type),
  KEY idx_created (created_at),
  CONSTRAINT fk_evt_auction FOREIGN KEY (auction_id) REFERENCES auctions (id),
  CONSTRAINT fk_evt_actor   FOREIGN KEY (actor_id)   REFERENCES users (id)
) ENGINE=InnoDB;

SET FOREIGN_KEY_CHECKS = 1;

-- ============================================================
-- Seed data
-- ============================================================

-- system_config defaults
INSERT IGNORE INTO system_config (config_key, value, description) VALUES
  ('auction_duration_sec',   '30',   'Default duration for new lots'),
  ('anti_snipe_window_sec',  '5',    'Bids in this window extend the lot'),
  ('settlement_grace_sec',   '10',   'Escrow auto-settles after this grace'),
  ('heartbeat_interval_sec', '15',   'WS ping interval'),
  ('max_bid_per_user',       '100',  'Rate limit: bids per user per minute'),
  ('min_bid_increments',     '1.00', 'Minimum increment for any bid');

-- demo users (id 1-4)
INSERT IGNORE INTO users (id, username, email, display_name, role, wallet_balance) VALUES
  (1, 'admin',    'admin@alosaurus.local',   'Admin',        'admin',  0.00),
  (2, 'seller1',  's1@alosaurus.local',      'Seller One',   'seller', 5000.00),
  (3, 'buyer1',   'b1@alosaurus.local',      'Buyer One',    'buyer',  2000.00),
  (4, 'buyer2',   'b2@alosaurus.local',      'Buyer Two',    'buyer',  1500.00);

-- demo items
INSERT IGNORE INTO items (id, seller_id, title, description, item_type, starting_bid, min_increment, duration_sec, anti_snipe_win) VALUES
  (1, 2, 'Genshin Impact alt account', 'Lv80 Zhongli main, 400k mora, all 5-stars', 'game_account', 10.00, 1.00, 30, 5),
  (2, 2, 'Rare item: Excalibur (Mythic)', 'Unique serial, level 999, full enchant',  'rare_item',   50.00, 5.00, 30, 5),
  (3, 2, 'Steam Wallet $25 voucher',    'Digital code, region: global',              'voucher',      5.00, 1.00, 30, 5);

-- demo item variants
INSERT IGNORE INTO item_variants (item_id, variant_key, variant_value) VALUES
  (2, 'serial', 'EXC-00999'),
  (2, 'level',  '999');

-- demo live auctions (status=0, ending in AUCTION_DURATION sec from NOW)
INSERT IGNORE INTO auctions (id, item_id, seller_id, current_bid, status, started_at, ends_at) VALUES
  (1, 1, 2, 10.00, 0, NOW(), NOW() + INTERVAL 30 SECOND),
  (2, 2, 2, 50.00, 0, NOW(), NOW() + INTERVAL 30 SECOND),
  (3, 3, 2,  5.00, 0, NOW(), NOW() + INTERVAL 30 SECOND);

SET FOREIGN_KEY_CHECKS = 1;
