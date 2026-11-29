"""SQLite storage (one local file)."""
import json
import sqlite3
import threading
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS tokens (
    mint TEXT PRIMARY KEY,
    symbol TEXT, name TEXT, image TEXT, url TEXT,
    pair_address TEXT, dex_id TEXT,
    source TEXT,
    discovered_at REAL,
    pair_created_at REAL,
    status TEXT DEFAULT 'active',     -- active | dropped
    reason TEXT,
    bootstrapped INTEGER DEFAULT 0,
    safety TEXT,
    last_polled_at REAL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS samples (
    mint TEXT, ts REAL, price REAL, mcap REAL, liq REAL,
    vol_m5 REAL, buys_m5 INTEGER, sells_m5 INTEGER,
    PRIMARY KEY (mint, ts)
);

CREATE TABLE IF NOT EXISTS hist (       -- past 5-minute candles (GeckoTerminal, USD)
    mint TEXT, ts INTEGER, o REAL, h REAL, l REAL, c REAL, v REAL,
    PRIMARY KEY (mint, ts)
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, mint TEXT, symbol TEXT, level INTEGER, episode INTEGER,
    price REAL, mcap REAL, metrics TEXT,
    max_price_1h REAL, price_15m REAL, price_1h REAL, price_4h REAL, max_price_4h REAL,
    sent_telegram INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS alerts_ts ON alerts(ts);

CREATE TABLE IF NOT EXISTS filtered (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, mint TEXT, symbol TEXT, would_be INTEGER, reason TEXT, mcap REAL
);

CREATE TABLE IF NOT EXISTS gm_reads (     -- every GMGN read (last-minute volume), for later analysis
    mint TEXT, ts REAL, tier TEXT, price REAL, vol_1m REAL, buy_vol_1m REAL, sell_vol_1m REAL,
    buys_1m INTEGER, sells_1m INTEGER, vol_5m REAL,
    PRIMARY KEY (mint, ts)
);

CREATE TABLE IF NOT EXISTS gm_rank (       -- GMGN 1-min trending snapshots (radar, data only)
    ts REAL, mint TEXT, pos INTEGER, symbol TEXT, volume REAL, swaps INTEGER, mcap REAL, liq REAL,
    chg1m REAL, smart INTEGER, bundler REAL, rug REAL, wash INTEGER, holders INTEGER, raw TEXT
);
CREATE INDEX IF NOT EXISTS gm_rank_mint_ts ON gm_rank(mint, ts);

CREATE TABLE IF NOT EXISTS pool_vaults (pool TEXT PRIMARY KEY, vault TEXT);

CREATE TABLE IF NOT EXISTS flows (        -- real-time SOL flow per block (stream recorder)
    mint TEXT, ts REAL, slot INTEGER, reserve REAL, delta REAL
);
CREATE INDEX IF NOT EXISTS flows_mint_ts ON flows(mint, ts);

CREATE TABLE IF NOT EXISTS shadow_calls (   -- SHADOW MODE: calls the stream trigger WOULD make (never sent)
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    profile TEXT, ts REAL, mint TEXT, symbol TEXT, price REAL, mcap REAL,
    net_usd_60s REAL, normal_minute_usd REAL, buy_blocks INTEGER, runup15 REAL, bounce REAL,
    UNIQUE (profile, mint)
);

CREATE TABLE IF NOT EXISTS posts (         -- a call posted in an extra destination (premium, free channel)
    alert_id INTEGER, dest TEXT, chat_id TEXT, msg_id INTEGER,
    mode TEXT,                                -- full | locked | revealed
    PRIMARY KEY (alert_id, dest)
);

CREATE TABLE IF NOT EXISTS feed_events (   -- website live feed (teaser of the free channel)
    alert_id INTEGER, type TEXT,              -- locked | free_daily | reveal | milestone
    step INTEGER DEFAULT 0,                   -- milestone % (0 for the others)
    ts REAL, mcap REAL, multiple REAL,
    PRIMARY KEY (alert_id, type, step)
);

CREATE TABLE IF NOT EXISTS exit_warnings (  -- 🚨 liquidity-drop warning sent after a call (one per call)
    alert_id INTEGER PRIMARY KEY, ts REAL, drop_pct REAL, multiple REAL
);

CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
"""


class DB:
    def __init__(self, path: str):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        # One connection shared by the engine (event loop) and the dashboard (FastAPI thread pool):
        # SQLite fails with "bad parameter or other API misuse" on concurrent use, so every access
        # goes through this lock.
        self.lock = threading.RLock()
        self.conn.executescript(SCHEMA)
        for table, new_cols in (("filtered", ("price REAL", "bounce REAL")),
                                ("alerts", ("milestone INTEGER", "tg_msg_id INTEGER", "best_price REAL",
                                            "best_mcap REAL", "best_ts REAL")),
                                ("pool_vaults", ("money_mint TEXT",)),
                                ("flows", ("money_mint TEXT", "delta_usd REAL"))):
            cols = {r[1] for r in self.conn.execute(f"PRAGMA table_info({table})")}
            for col in new_cols:
                if col.split()[0] not in cols:
                    self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col}")

    def execute(self, sql: str, params=()):
        with self.lock:
            cur = self.conn.execute(sql, params)
            self.conn.commit()
            return cur

    def executemany(self, sql: str, rows):
        with self.lock:
            self.conn.executemany(sql, rows)
            self.conn.commit()

    def all(self, sql: str, params=()) -> list[dict]:
        with self.lock:
            return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def one(self, sql: str, params=()) -> dict | None:
        with self.lock:
            r = self.conn.execute(sql, params).fetchone()
        return dict(r) if r else None

    def get(self, k: str, default=None):
        r = self.one("SELECT v FROM kv WHERE k = ?", (k,))
        return json.loads(r["v"]) if r else default

    def set(self, k: str, v):
        self.execute("INSERT INTO kv (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                     (k, json.dumps(v)))

    def prune(self, keep_days: float):
        cut = time.time() - keep_days * 86400
        self.execute("DELETE FROM samples WHERE ts < ?", (cut,))
        self.execute("DELETE FROM hist WHERE ts < ?", (cut,))
        self.execute("DELETE FROM filtered WHERE ts < ?", (cut,))
        self.execute("DELETE FROM gm_reads WHERE ts < ?", (cut,))
        self.execute("DELETE FROM flows WHERE ts < ?", (cut,))
        self.execute("DELETE FROM gm_rank WHERE ts < ?", (cut,))
