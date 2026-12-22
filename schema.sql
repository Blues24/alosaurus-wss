-- ============================================================
-- ALOSAURUS: Auction Live Online System
-- Data Tier: MariaDB/MySQL InnoDB DDL + seed data
--
-- Schema terdiri dari 2 bagian:
--   A. 13 tabel kanonik (diselaraskan persis dengan alosaurus-db
--      / alosaurus_full_500k.sql & alosaurus-application-tier)
--   B. 7 tabel khusus WSS (belum ada di alosaurus-db; untuk
--      ditambahkan oleh tim ke repo alosaurus-db)
--
-- Usage:
--   SOURCE schema.sql;
--
-- Design notes:
--   * Semua nominal uang di tabel kanonik menggunakan BIGINT (Rupiah bulat).
--   * Status sesi_lelang menggunakan string: 'Menunggu' | 'Aktif' | 'Selesai' | 'Dibatalkan'.
--   * PK di tabel kanonik memakai INT (signed); semua FK di tabel WSS
--     juga menggunakan INT (signed) agar kompatibel dengan InnoDB FK.
--   * Open-hold invariant: hanya pemenang sementara (id_pemenang_sementara)
--     yang memiliki saldo tertahan sebesar harga_saat_ini di bidder.saldo_tertahan.
-- ============================================================

CREATE DATABASE IF NOT EXISTS alosaurus_db;
USE alosaurus_db;

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- ============================================================
-- A. TABEL KANONIK (selaras dengan alosaurus-db)
-- ============================================================

CREATE TABLE IF NOT EXISTS kategori (
    id INT PRIMARY KEY,
    nama_kategori VARCHAR(50) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS rarity (
    id INT PRIMARY KEY,
    nama_rarity VARCHAR(30) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS platform (
    id INT PRIMARY KEY,
    nama_platform VARCHAR(50) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS jalur_penjualan (
    id INT PRIMARY KEY,
    nama_jalur VARCHAR(50) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS metode_pembayaran (
    id INT PRIMARY KEY,
    nama_metode VARCHAR(60) NOT NULL,
    kategori_metode VARCHAR(40) NOT NULL,
    biaya_layanan_tetap BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS jenis_pajak (
    id INT PRIMARY KEY,
    kode_pajak VARCHAR(30) NOT NULL UNIQUE,
    nama_pajak VARCHAR(100) NOT NULL,
    persentase_tarif DECIMAL(5,2) NOT NULL,
    dasar_pengenaan VARCHAR(30) NOT NULL,
    status VARCHAR(20) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS seller (
    id INT PRIMARY KEY,
    nama_seller VARCHAR(100) NOT NULL,
    kontak VARCHAR(100) NOT NULL,
    status_verifikasi VARCHAR(30) NOT NULL,
    rating DECIMAL(3,1) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS bidder (
    id INT PRIMARY KEY,
    nama_bidder VARCHAR(100) NOT NULL,
    email VARCHAR(100) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    role ENUM('bidder', 'operator', 'admin') NOT NULL DEFAULT 'bidder',
    saldo_tersedia BIGINT NOT NULL DEFAULT 0,
    saldo_tertahan BIGINT NOT NULL DEFAULT 0,
    status_akun VARCHAR(20) NOT NULL,
    UNIQUE KEY uq_bidder_email (email)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS item (
    id INT PRIMARY KEY,
    kode_item VARCHAR(30) NOT NULL UNIQUE,
    id_seller INT NOT NULL,
    id_kategori INT NOT NULL,
    id_platform INT NOT NULL,
    id_rarity INT NOT NULL,
    nama_item VARCHAR(150) NOT NULL,
    harga_dasar BIGINT NOT NULL,
    stok INT NOT NULL,
    status VARCHAR(20) NOT NULL,
    CONSTRAINT fk_item_seller FOREIGN KEY (id_seller) REFERENCES seller(id),
    CONSTRAINT fk_item_kategori FOREIGN KEY (id_kategori) REFERENCES kategori(id),
    CONSTRAINT fk_item_platform FOREIGN KEY (id_platform) REFERENCES platform(id),
    CONSTRAINT fk_item_rarity FOREIGN KEY (id_rarity) REFERENCES rarity(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS kurasi_lot (
    id INT PRIMARY KEY,
    id_item INT NOT NULL,
    id_jalur_penjualan INT NOT NULL,
    status_kurasi VARCHAR(30) NOT NULL,
    status_lot VARCHAR(30) NOT NULL,
    catatan_kurator TEXT,
    CONSTRAINT fk_kurasi_item FOREIGN KEY (id_item) REFERENCES item(id),
    CONSTRAINT fk_kurasi_jalur FOREIGN KEY (id_jalur_penjualan) REFERENCES jalur_penjualan(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sesi_lelang (
    id INT PRIMARY KEY,
    id_kurasi_lot INT NOT NULL,
    waktu_mulai TIMESTAMP NOT NULL,
    waktu_selesai TIMESTAMP NOT NULL,
    kelipatan_bid BIGINT NOT NULL,
    harga_saat_ini BIGINT NOT NULL,
    id_pemenang_sementara INT NULL,
    status_sesi VARCHAR(30) NOT NULL,
    CONSTRAINT fk_sesi_kurasi FOREIGN KEY (id_kurasi_lot) REFERENCES kurasi_lot(id),
    CONSTRAINT fk_sesi_pemenang FOREIGN KEY (id_pemenang_sementara) REFERENCES bidder(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS riwayat_bid (
    id INT AUTO_INCREMENT PRIMARY KEY,
    id_sesi_lelang INT NOT NULL,
    id_bidder INT NOT NULL,
    nominal_bid BIGINT NOT NULL,
    waktu_bid TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_sesi (id_sesi_lelang),
    INDEX idx_bidder (id_bidder),
    CONSTRAINT fk_riwayat_bid_sesi FOREIGN KEY (id_sesi_lelang) REFERENCES sesi_lelang(id),
    CONSTRAINT fk_riwayat_bid_bidder FOREIGN KEY (id_bidder) REFERENCES bidder(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS transaksi_escrow (
    id INT AUTO_INCREMENT PRIMARY KEY,
    kode_transaksi VARCHAR(50) NOT NULL UNIQUE,
    id_sesi_lelang INT NOT NULL,
    id_bidder INT NOT NULL,
    id_metode_pembayaran INT NOT NULL,
    id_jenis_pajak INT NOT NULL,
    harga_terbentuk BIGINT NOT NULL,
    biaya_aplikasi BIGINT NOT NULL,
    nominal_pajak BIGINT NOT NULL,
    total_bayar_bidder BIGINT NOT NULL,
    dana_bersih_seller BIGINT NOT NULL,
    waktu_transaksi TIMESTAMP NOT NULL,
    status_serah_terima ENUM(
        'Selesai - Dana Cair ke Seller',
        'Menunggu Serah Terima Aset',
        'Dalam Verifikasi Kurator'
    ) NOT NULL,
    catatan_transaksi TEXT,
    UNIQUE KEY uq_escrow_sesi (id_sesi_lelang),
    CONSTRAINT fk_escrow_sesi FOREIGN KEY (id_sesi_lelang) REFERENCES sesi_lelang(id),
    CONSTRAINT fk_escrow_bidder FOREIGN KEY (id_bidder) REFERENCES bidder(id),
    CONSTRAINT fk_escrow_metode FOREIGN KEY (id_metode_pembayaran) REFERENCES metode_pembayaran(id),
    CONSTRAINT fk_escrow_pajak FOREIGN KEY (id_jenis_pajak) REFERENCES jenis_pajak(id)
) ENGINE=InnoDB;

-- ============================================================
-- B. TABEL KHUSUS WSS (BELUM ADA DI alosaurus-db)
--    Minta tim DB untuk menambahkan tabel-tabel ini agar seluruh
--    fitur realtime WS (watchers, notifikasi, config, audit) aktif.
--    FK sudah disesuaikan ke PK bertipe INT pada tabel kanonik.
-- ============================================================

-- 1. settlement_ledger
--    Audit trail setiap perubahan hold/release/settle.
--    escrow_id NULL selama sesi masih berlangsung; diisi id transaksi_escrow saat settle.
CREATE TABLE IF NOT EXISTS settlement_ledger (
    id            INT            NOT NULL AUTO_INCREMENT,
    escrow_id     INT            NULL,
    auction_id    INT            NOT NULL,
    user_id       INT            NOT NULL,
    delta         BIGINT         NOT NULL,   -- signed: -amount on hold/settle, +amount on release
    type          TINYINT        NOT NULL,   -- 0=hold 1=settle 2=release/refund
    ref           VARCHAR(64)    NULL,
    created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_ledger_escrow (escrow_id),
    KEY idx_ledger_user (user_id),
    CONSTRAINT fk_ledger_escrow  FOREIGN KEY (escrow_id)  REFERENCES transaksi_escrow (id),
    CONSTRAINT fk_ledger_user    FOREIGN KEY (user_id)    REFERENCES bidder (id),
    CONSTRAINT fk_ledger_auction FOREIGN KEY (auction_id) REFERENCES sesi_lelang (id)
) ENGINE=InnoDB;

-- 2. item_variants
--    Atribut tambahan opsional (serial, edition, level) untuk item.
CREATE TABLE IF NOT EXISTS item_variants (
    id            INT            NOT NULL AUTO_INCREMENT,
    item_id       INT            NOT NULL,
    variant_key   VARCHAR(64)    NOT NULL,
    variant_value VARCHAR(255)   NULL,
    created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_item_variant (item_id, variant_key),
    CONSTRAINT fk_variant_item FOREIGN KEY (item_id) REFERENCES item (id)
) ENGINE=InnoDB;

-- 3. auction_watchers
--    Langganan user ke sesi_lelang tertentu untuk fanout update realtime.
CREATE TABLE IF NOT EXISTS auction_watchers (
    user_id       INT            NOT NULL,
    auction_id    INT            NOT NULL,
    created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, auction_id),
    KEY idx_auction (auction_id),
    CONSTRAINT fk_watch_user    FOREIGN KEY (user_id)    REFERENCES bidder (id),
    CONSTRAINT fk_watch_auction FOREIGN KEY (auction_id) REFERENCES sesi_lelang (id)
) ENGINE=InnoDB;

-- 4. notifications
--    Antrean push notifikasi server -> client.
CREATE TABLE IF NOT EXISTS notifications (
    id            INT            NOT NULL AUTO_INCREMENT,
    user_id       INT            NOT NULL,
    auction_id    INT            NULL,
    ntype         ENUM('bid_outbid','won','lost','escrow_opened','escrow_released','escrow_refunded','sniped_hold','extension') NOT NULL,
    payload_json  JSON           NULL,
    is_read       TINYINT(1)     NOT NULL DEFAULT 0,
    created_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_notif_user_unread (user_id, is_read, created_at),
    CONSTRAINT fk_notif_user    FOREIGN KEY (user_id)    REFERENCES bidder (id),
    CONSTRAINT fk_notif_auction FOREIGN KEY (auction_id) REFERENCES sesi_lelang (id)
) ENGINE=InnoDB;

-- 5. system_config
--    Konfigurasi runtime yang dibaca engine (hot-reloadable).
CREATE TABLE IF NOT EXISTS system_config (
    config_key    VARCHAR(64)    NOT NULL,
    value         VARCHAR(255)   NOT NULL,
    description   VARCHAR(255)   NULL,
    updated_at    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (config_key)
) ENGINE=InnoDB;

-- 6. bid_history_archive
--    Arsip riwayat bid lama (>24 jam) jika tim ingin memisahkan data panas/dingin.
CREATE TABLE IF NOT EXISTS bid_history_archive (
    id            INT            NOT NULL,
    auction_id    INT            NOT NULL,
    bidder_id     INT            NOT NULL,
    amount        BIGINT         NOT NULL,
    created_at    DATETIME       NOT NULL,
    archived_at   DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id)
) ENGINE=InnoDB;

-- 7. auction_events
--    Log event append-only untuk audit/replay transisi state sesi_lelang.
CREATE TABLE IF NOT EXISTS auction_events (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    auction_id    INT             NOT NULL,
    event_type    VARCHAR(32)     NOT NULL,  -- 'started','bid','extended','settled','cancelled','expired'
    actor_id      INT             NULL,
    prev_status   VARCHAR(30)     NULL,
    new_status    VARCHAR(30)     NULL,
    detail_json   JSON            NULL,
    created_at    DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_auction_type (auction_id, event_type),
    KEY idx_created (created_at),
    CONSTRAINT fk_evt_auction FOREIGN KEY (auction_id) REFERENCES sesi_lelang (id),
    CONSTRAINT fk_evt_actor   FOREIGN KEY (actor_id)   REFERENCES bidder (id)
) ENGINE=InnoDB;

SET FOREIGN_KEY_CHECKS = 1;

-- ============================================================
-- Seed data minimal (untuk dev lokal / SQLite test fixture)
-- ============================================================

-- Master referensi (selaras dengan generate_dummy_data.py)
INSERT IGNORE INTO kategori (id, nama_kategori) VALUES
    (1, 'Akun Game'),
    (2, 'Utilitas'),
    (3, 'Item Langka');

INSERT IGNORE INTO rarity (id, nama_rarity) VALUES
    (1, 'Common'),
    (2, 'Rare'),
    (3, 'Epic'),
    (4, 'Legendary'),
    (5, 'Mythic');

INSERT IGNORE INTO platform (id, nama_platform) VALUES
    (1, 'PC / Steam'),
    (2, 'Mobile'),
    (3, 'Console'),
    (4, 'Cross-Platform'),
    (5, 'Web / Digital');

INSERT IGNORE INTO jalur_penjualan (id, nama_jalur) VALUES
    (1, 'Lelang Langsung'),
    (2, 'Kurasi Premium');

INSERT IGNORE INTO metode_pembayaran (id, nama_metode, kategori_metode, biaya_layanan_tetap, status) VALUES
    (1, 'Saldo Dompet ALOSAURUS', 'Internal Wallet', 0, 'Aktif'),
    (2, 'QRIS Instant', 'E-Wallet / QR', 1500, 'Aktif'),
    (3, 'BCA Virtual Account', 'Transfer Bank', 4000, 'Aktif');

INSERT IGNORE INTO jenis_pajak (id, kode_pajak, nama_pajak, persentase_tarif, dasar_pengenaan, status) VALUES
    (1, 'PPN-JASA-11', 'PPN Jasa Platform Digital (11%)', 11.00, 'biaya_aplikasi', 'Nonaktif'),
    (2, 'PPN-JASA-12', 'PPN Jasa Platform Digital (12%)', 12.00, 'biaya_aplikasi', 'Aktif'),
    (3, 'PPN-PMSE-12', 'PPN Perdagangan Melalui Sistem Elektronik (12%)', 12.00, 'harga_terbentuk', 'Aktif'),
    (4, 'BEBAS-PAJAK', 'Transaksi Bebas Pajak / Promo Subsidi', 0.00, 'harga_terbentuk', 'Aktif');

-- system_config defaults (WSS-only table)
INSERT IGNORE INTO system_config (config_key, value, description) VALUES
    ('auction_duration_sec',   '30',   'Default duration for new lots'),
    ('anti_snipe_window_sec',  '30',   'Bids in this window extend waktu_selesai'),
    ('settlement_grace_sec',   '10',   'Delay before auto-settling expired sessions'),
    ('heartbeat_interval_sec', '15',   'WS ping interval'),
    ('max_bid_per_user',       '100',  'Rate limit: bids per user per minute'),
    ('min_bid_increments',     '50000', 'Default minimum bid increment (IDR)');

-- demo sellers (id >= 101 agar tidak bentrok dengan bidder id 1..30)
INSERT IGNORE INTO seller (id, nama_seller, kontak, status_verifikasi, rating) VALUES
    (101, 'Demo Gaming Store #101', 'seller101@alosaurus.local', 'Terverifikasi', 4.9);

-- demo bidders (selaras dengan konvensi alosaurus-db: 1=admin, 2=operator, 3=demo bidder)
INSERT IGNORE INTO bidder (id, nama_bidder, email, password_hash, role, saldo_tersedia, saldo_tertahan, status_akun) VALUES
    (1, 'Admin ALOSAURUS',    'admin@alosaurus.local',       '$2a$10$seedplaceholderhashnotreal000000000000000000000000000', 'admin',    50000000, 0, 'Aktif'),
    (2, 'Operator ALOSAURUS', 'operator@alosaurus.local',    '$2a$10$seedplaceholderhashnotreal000000000000000000000000000', 'operator', 50000000, 0, 'Aktif'),
    (3, 'Demo Bidder',        'bidder.demo@alosaurus.local', '$2a$10$seedplaceholderhashnotreal000000000000000000000000000', 'bidder',   50000000, 0, 'Aktif'),
    (4, 'Buyer Two',          'buyer2@alosaurus.local',      '$2a$10$seedplaceholderhashnotreal000000000000000000000000000', 'bidder',   50000000, 0, 'Aktif'),
    (5, 'Buyer Three',        'buyer3@alosaurus.local',      '$2a$10$seedplaceholderhashnotreal000000000000000000000000000', 'bidder',   50000000, 0, 'Aktif');

-- demo items
INSERT IGNORE INTO item (id, kode_item, id_seller, id_kategori, id_platform, id_rarity, nama_item, harga_dasar, stok, status) VALUES
    (1, 'ALO-ITM-000001', 101, 1, 1, 4, 'Genshin Impact alt account',    1000000, 1, 'Tersedia'),
    (2, 'ALO-ITM-000002', 101, 3, 1, 5, 'Rare item: Excalibur (Mythic)', 5000000, 1, 'Tersedia'),
    (3, 'ALO-ITM-000003', 101, 2, 5, 2, 'Steam Wallet Voucher',           500000, 1, 'Tersedia');

-- demo kurasi_lot
INSERT IGNORE INTO kurasi_lot (id, id_item, id_jalur_penjualan, status_kurasi, status_lot, catatan_kurator) VALUES
    (1, 1, 1, 'Disetujui', 'Siap Tayang', 'Lolos verifikasi kurator'),
    (2, 2, 2, 'Disetujui', 'Siap Tayang', 'Lolos verifikasi kurator'),
    (3, 3, 2, 'Disetujui', 'Siap Tayang', 'Lolos verifikasi kurator');

-- demo item_variants (WSS-only table)
INSERT IGNORE INTO item_variants (item_id, variant_key, variant_value) VALUES
    (2, 'serial', 'EXC-00999'),
    (2, 'level',  '999');

-- demo live sesi_lelang
INSERT IGNORE INTO sesi_lelang (id, id_kurasi_lot, waktu_mulai, waktu_selesai, kelipatan_bid, harga_saat_ini, id_pemenang_sementara, status_sesi) VALUES
    (1, 1, NOW() - INTERVAL 10 MINUTE, NOW() + INTERVAL 60 SECOND,  50000, 1000000, NULL, 'Aktif'),
    (2, 2, NOW() - INTERVAL 10 MINUTE, NOW() + INTERVAL 60 SECOND, 250000, 5000000, NULL, 'Aktif'),
    (3, 3, NOW() - INTERVAL 10 MINUTE, NOW() + INTERVAL 60 SECOND,  50000,  500000, NULL, 'Aktif');
