"""The engine: finds new pairs, polls them, runs the detector, sends alerts.

Workers (all asyncio tasks):
  - PumpPortal websocket   live Pump.fun migrations
  - discovery              GeckoTerminal new / trending pools + DexScreener profiles
  - poll                   DexScreener every 30 s (hot) / 120 s (cold), 30 tokens per call
  - bootstrap              past 5-min candles for tokens found late (to know their high)
  - enrich                 GeckoTerminal unique buyers for tokens close to an alert
  - score                  price 15 min / 1 h / 4 h after every alert
  - housekeeping           drop old / dead tokens, prune the database
  - telegram               commands (/status, /pause...)
"""
import asyncio
import base64
import json
import logging
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import base58

from vbot import cards, pnl
from vbot.db import DB
from vbot.gmgn import GMGN
from vbot.stream import PUMPSWAP_PROGRAM, PoolStream, parse_pool
from vbot.detector import LEVEL_NAMES, W, Sample, Series, default_ref, evaluate, fake_distribution
from vbot.sources import DexScreener, GeckoTerminal, Health, PumpPortal, SolanaRpc
from vbot.telegram import Telegram, esc

log = logging.getLogger("engine")

LEVEL_ICONS = {1: "🟡", 2: "🟢", 3: "🔥"}
LEVEL_TITLES = {1: "VOLUME WAKE", 2: "VOLUME CONFIRMED", 3: "VOLUME ACCELERATION"}


@dataclass
class Token:
    mint: str
    info: dict
    series: Series = field(default_factory=Series)
    last_poll: float = 0
    last_eval: dict | None = None
    episode: dict | None = None        # {"id", "ref", "level", "active", "call_*"}
    call: dict | None = None           # last 🟡 call sent: {"id", "ts", "price", "mcap", "milestone", "msg_id"}
    last_alert_ts: float = 0
    dead_since: float | None = None
    missing_since: float | None = None
    filtered_logged: float = 0
    safety_pending: bool = False
    busy: bool = False                 # one check at a time (DexScreener poll and GMGN read can overlap)
    calls: int = 0                     # 🟡 calls already made on this token
    dev: dict | None = None            # {"creator", "txs", "ts"}: dev wallet activity, fetched in the background


def fmt_usd(v) -> str:
    if v is None:
        return "–"
    v = float(v)
    if abs(v) >= 1e6:
        return f"${v / 1e6:.2f}M"
    if abs(v) >= 1e3:
        return f"${v / 1e3:.1f}k"
    return f"${v:.0f}"


def fmt_age(hours) -> str:
    if hours is None:
        return "–"
    h = int(hours)
    return f"{h}h{int((hours - h) * 60):02d}" if h else f"{int(hours * 60)} min"


class Engine:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.db = DB(cfg["database"]["path"])
        self.health = Health()
        self.dex = DexScreener(cfg, self.health)
        self.gecko = GeckoTerminal(cfg, self.health)
        self.pump = PumpPortal(cfg, self.health)
        self.rpc = SolanaRpc(cfg, self.health)
        # separate, slow client for background lookups (dev wallets): never queues in front of a call
        self.rpc_bg = SolanaRpc(dict(cfg, sources=dict(cfg["sources"], rpc_rps=1)), Health())
        self.tg = Telegram(cfg, self.health)
        self.gmgn = GMGN(cfg, self.health)
        self.stream = PoolStream(cfg, self.health, self.rpc, self.db)
        self.tokens: dict[str, Token] = {}
        self.started_at = time.time()
        self.tasks: list[asyncio.Task] = []
        self.paused = self.db.get("paused", False)
        self.min_level = self.db.get("min_level", cfg["telegram"]["min_level"])
        self.migrations: list[float] = []
        self.refreshed: dict[tuple, float] = {}      # (chat, message) -> last 🔄 refresh
        self.pool_vaults: dict[str, tuple] = {}      # pool -> (token vault, money vault, money mint) / () if not PumpSwap
        self.onchain_cache: dict[str, tuple] = {}    # mint -> (time, on-chain USD price)
        tcfg = cfg["telegram"]
        self.dests = {name: d for name, d in (tcfg.get("destinations") or {}).items() if d.get("chat_id")}
        self.free_cfg = tcfg["free"]
        self.tg.extra_chats = {str(d["chat_id"]) for d in self.dests.values()}
        cards.configure(tcfg.get("referral"), self.free_cfg["utc_offset_hours"], self.free_cfg.get("footer", ""))

    # ------------------------------------------------------------------ lifecycle
    async def start(self):
        self._load()
        # factories (not coroutines) so that a crashed worker can be started again
        workers = {"pumpportal": lambda: self.pump.run(self.on_migration), "discovery": self._discovery,
                   "poll": self._poll, "bootstrap": self._bootstrap, "enrich": self._enrich, "score": self._score,
                   "housekeeping": self._housekeeping,
                   "telegram": lambda: self.tg.run(self.on_command, self.on_callback),
                   "recap": self._recap_loop, "best_posts": self._best_posts_loop, "dev_scan": self._dev_scan,
                   "public_leaderboard": self._public_leaderboard_loop}
        if self.gmgn.enabled:
            workers["gmgn"] = self._gmgn_loop
        if self.stream.enabled:
            workers["stream"] = self.stream.run
            workers["stream_targets"] = self._stream_loop
        self.tasks = [asyncio.create_task(self._guard(name, f)) for name, f in workers.items()]
        log.info("engine started: %d tokens restored", len(self.tokens))

    async def _guard(self, name: str, factory):
        """Runs a worker forever: if it crashes (2026-10-17: an SSL error killed the GMGN loop for
        24 h and with it every call), it is restarted after a short pause."""
        backoff = 5
        while True:
            started = time.time()
            try:
                await factory()
                return                      # a worker that ends on its own (e.g. Telegram not configured)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("worker %s crashed, restarting in %d s", name, backoff)
                self.health.error("Engine", f"{name} crashed, restarted")
            backoff = 5 if time.time() - started > 300 else min(backoff * 2, 120)
            await asyncio.sleep(backoff)

    async def stop(self):
        for t in self.tasks:
            t.cancel()
        for c in (self.dex, self.gecko, self.rpc, self.rpc_bg, self.tg, self.gmgn):
            await c.close()

    def _load(self):
        since = time.time() - 26 * 3600
        follow = time.time() - self.cfg["alerts"]["milestone_hours"] * 3600
        for row in self.db.all("SELECT * FROM tokens WHERE status = 'active' OR mint IN "
                               "(SELECT mint FROM alerts WHERE id = episode AND ts > ?)", (follow,)):
            t = Token(row["mint"], row)
            t.series.pair_created_at = row["pair_created_at"]
            t.series.safety = json.loads(row["safety"]) if row["safety"] else None
            self.tokens[t.mint] = t
        for r in self.db.all("SELECT * FROM samples WHERE ts > ? ORDER BY ts", (since,)):
            if r["mint"] in self.tokens:
                self.tokens[r["mint"]].series.samples.append(Sample(
                    r["ts"], r["price"], r["mcap"], r["liq"], r["vol_m5"], r["buys_m5"], r["sells_m5"]))
        for r in self.db.all("SELECT * FROM hist ORDER BY ts"):
            if r["mint"] in self.tokens:
                self.tokens[r["mint"]].series.hist.append((r["ts"], r["o"], r["h"], r["l"], r["c"], r["v"]))
        # Restore cooldowns and open episodes so a restart never re-sends an alert.
        end = self.cfg["alerts"]["episode_end_minutes"] * 60
        for a in self.db.all("SELECT a.mint, a.episode, MAX(a.level) AS level, MAX(a.ts) AS ts, "
                             "f.metrics, f.price AS call_price, f.mcap AS call_mcap, f.ts AS call_ts "
                             "FROM alerts a JOIN alerts f ON f.id = a.episode GROUP BY a.mint, a.episode"):
            t = self.tokens.get(a["mint"])
            if not t or a["ts"] < t.last_alert_ts:
                continue
            t.last_alert_ts = a["ts"]
            if time.time() - a["ts"] < end:
                ref = json.loads(a["metrics"] or "{}").get("ref_ts", a["ts"] - 2 * W)
                t.episode = {"id": a["episode"], "ref": ref, "level": a["level"], "active": a["ts"],
                             "call_price": a["call_price"], "call_mcap": a["call_mcap"], "call_ts": a["call_ts"]}
        for r in self.db.all("SELECT mint, COUNT(*) AS n FROM alerts WHERE id = episode GROUP BY mint"):
            if r["mint"] in self.tokens:
                self.tokens[r["mint"]].calls = r["n"]
        # Best price since each call BEFORE restoring the calls: restoring first made every call start
        # from "+0 %" and the next poll overwrote the real record (2026-10-18: Gato 26.6x -> 10.4x).
        self._backfill_best()
        # Restore the calls still watched for 🚀 milestones (latest call of each token).
        since_call = time.time() - self.cfg["alerts"]["milestone_hours"] * 3600
        for a in self.db.all("SELECT * FROM alerts WHERE id = episode AND level = 1 AND sent_telegram = 1 "
                             "AND ts > ? ORDER BY ts", (since_call,)):
            t = self.tokens.get(a["mint"])
            if not t:
                continue
            milestone = a["milestone"]
            if milestone is None:   # call made before milestones existed: never announce old news
                top = max([s.price for s in t.series.samples if s.ts >= a["ts"]] or [a["price"]])
                milestone = self._milestone_for((top / a["price"] - 1) * 100)
                self.db.execute("UPDATE alerts SET milestone = ? WHERE id = ?", (milestone, a["id"]))
            t.call = {"id": a["id"], "ts": a["ts"], "price": a["price"], "mcap": a["mcap"],
                      "milestone": milestone, "msg_id": a["tg_msg_id"],
                      "best_price": a["best_price"] or a["price"],
                      # already past the reveal multiple before this restart: its feed "reveal" happened then
                      "feed_revealed": (a["best_price"] or 0) >= self.free_cfg["reveal_multiple"] * a["price"],
                      "posts": {p["dest"]: p for p in self.db.all("SELECT * FROM posts WHERE alert_id = ?", (a["id"],))},
                      "exit_warned": bool(self.db.one("SELECT 1 AS x FROM exit_warnings WHERE alert_id = ?", (a["id"],)))}

    # ------------------------------------------------------------------ discovery
    async def on_migration(self, mint: str):
        self.migrations.append(time.time())
        self.add_token(mint, "migration")

    def add_token(self, mint: str, source: str):
        if mint in self.tokens or len(self.tokens) >= self.cfg["tracking"]["max_tokens"]:
            return
        row = self.db.one("SELECT status FROM tokens WHERE mint = ?", (mint,))
        if row and row["status"] == "dropped":
            return
        info = {"mint": mint, "source": source, "discovered_at": time.time(), "symbol": None,
                "pair_address": None, "pair_created_at": None, "bootstrapped": 0}
        self.tokens[mint] = Token(mint, info)
        self.db.execute("INSERT OR IGNORE INTO tokens (mint, source, discovered_at) VALUES (?,?,?)",
                        (mint, source, info["discovered_at"]))

    async def _discovery(self):
        s = self.cfg["sources"]
        next_gecko = next_dex = 0
        while True:
            now = time.time()
            if now >= next_dex:
                next_dex = now + s["dex_profiles_seconds"]
                for mint in await self.dex.latest_profiles():
                    self.add_token(mint, "dexscreener")
            if now >= next_gecko:
                next_gecko = now + s["gecko_discovery_seconds"]
                for mint in await self.gecko.discover():
                    self.add_token(mint, "geckoterminal")
            await asyncio.sleep(5)

    # ------------------------------------------------------------------ polling
    def _is_hot(self, t: Token) -> bool:
        tr = self.cfg["tracking"]
        last = t.series.samples[-1] if t.series.samples else None
        if last is None or t.episode:
            return True
        if t.series.pair_created_at and time.time() - t.series.pair_created_at < 3600:
            return True
        return (last.mcap or 0) >= tr["hot_min_market_cap_usd"]

    def _poll_every(self, t: Token) -> float:
        tr = self.cfg["tracking"]
        if t.episode or (t.last_eval or {}).get("gate"):   # corrected: the 3-minute wake needs dense polls
            return tr["candidate_poll_seconds"]
        return tr["hot_poll_seconds"] if self._is_hot(t) else tr["cold_poll_seconds"]

    async def _poll(self):
        tr = self.cfg["tracking"]
        while True:
            now = time.time()
            due = [t for t in self.tokens.values() if now - t.last_poll >= self._poll_every(t)]
            due.sort(key=lambda t: t.last_poll)
            batches = [due[i:i + 30] for i in range(0, min(len(due), 30 * 20), 30)]
            await asyncio.gather(*(self._poll_batch(b) for b in batches))
            await asyncio.sleep(3)

    async def _poll_batch(self, batch: list[Token]):
        pinned = {t.mint: t.info.get("pair_address") for t in batch if t.info.get("pair_address")}
        data = await self.dex.tokens([t.mint for t in batch], pinned)
        if data is None:
            return
        now = time.time()
        rows = []
        for t in batch:
            t.last_poll = now
            p = data.get(t.mint)
            if p is None:
                t.missing_since = t.missing_since or now
                continue
            t.missing_since = None
            if not await self._plausible(t, p):
                continue
            self._update_info(t, p)
            smp = Sample(now, p["price_usd"], p["market_cap"], p["liquidity_usd"], p["vol_m5"],
                         p["buys_m5"], p["sells_m5"])
            prev = t.series.samples[-1] if t.series.samples else None
            t.series.samples.append(smp)
            rows.append((t.mint, now, smp.price, smp.mcap, smp.liq, smp.vol_m5, smp.buys_m5, smp.sells_m5))
            # Double confirmation (2026-10-25: single DexScreener ticks at x7.2 / x7.9 between x5 readings):
            # records, milestones and reveals use the LOWER of the last two polls, so an isolated spike never counts.
            if prev and prev.price:
                confirmed = prev if prev.price < smp.price else smp
                # a NEW high (record, milestone, reveal) is also checked against the pool on-chain (Helius)
                new_high = t.call and confirmed.price > (t.call.get("best_price") or 0)
                if not new_high or await self._onchain_ok(t, confirmed):
                    self.update_best(t, confirmed)
                    await self.check_milestone(t, confirmed, now)
            await self._check_exit(t, smp, now)
            await self.check(t, now)
        if rows:
            self.db.executemany("INSERT OR IGNORE INTO samples VALUES (?,?,?,?,?,?,?,?)", rows)

    async def _plausible(self, t: Token, p: dict) -> bool:
        """Glitch guard. 2026-10-24 DexScreener served another pool's figures for SAM and TRUTH for ~45 min
        (liquidity 15K -> 250K, market cap 40K -> 1M): fake x17 / x12 records and milestones. A poll where
        the price jumps more than 3x AND the liquidity more than 4x since the last sample is only accepted
        once the liquidity is confirmed on-chain (money reserve of our pool) or by a fresh GMGN read."""
        prev = t.series.samples[-1] if t.series.samples else None
        price, liq = p.get("price_usd") or 0, p.get("liquidity_usd") or 0
        if not prev or not prev.price or not prev.liq or price <= 3 * prev.price or liq <= 4 * prev.liq:
            return True
        g = t.series.gm[-1] if t.series.gm else None
        if g and time.time() - g["ts"] < 180 and g.get("price") and 0.5 <= price / g["price"] <= 2:
            return True
        onchain = await self._onchain_liquidity(t)
        if onchain and liq <= 2.5 * onchain:
            return True
        log.warning("GLITCH ignored %s: price x%.1f, liquidity $%.0f -> $%.0f (on-chain %s)", t.info.get("symbol"),
                    price / prev.price, prev.liq, liq, f"${onchain:.0f}" if onchain else "unknown")
        return False

    async def _onchain_liquidity(self, t: Token) -> float | None:
        """Liquidity of the tracked PumpSwap pool from the chain: 2 x money reserve in USD."""
        pool = t.info.get("pair_address")
        if not pool:
            return None
        vault, money = self.stream.vault_of.get(pool, (None, None))
        if not vault:
            acc = await self.rpc.call("getAccountInfo", [pool, {"encoding": "base64"}])
            value = (acc or {}).get("value")
            if not value or value.get("owner") != PUMPSWAP_PROGRAM:
                return None
            vault, money = parse_pool(base64.b64decode(value["data"][0]), t.mint)
        usd = self.stream.prices.get(money)
        if not vault or not usd:
            return None
        bal = await self.rpc.call("getTokenAccountBalance", [vault])
        amount = ((bal or {}).get("value") or {}).get("uiAmount")
        return 2 * amount * usd if amount else None

    async def _onchain_price(self, t: Token) -> float | None:
        """Real USD price of the token from its PumpSwap pool reserves (money reserve x money price /
        token reserve). None when it can't be read (other DEX, RPC down, money price unknown)."""
        pool = t.info.get("pair_address")
        if not pool:
            return None
        v = self.pool_vaults.get(pool)
        if v is None:
            acc = await self.rpc.call("getAccountInfo", [pool, {"encoding": "base64"}])
            value = (acc or {}).get("value")
            if not value or value.get("owner") != PUMPSWAP_PROGRAM:
                self.pool_vaults[pool] = ()
                return None
            data = base64.b64decode(value["data"][0])
            if len(data) < 203:
                return None
            b58 = lambda o: base58.b58encode(data[o:o + 32]).decode()  # noqa: E731
            base_mint, quote_mint, base_vault, quote_vault = b58(43), b58(75), b58(139), b58(171)
            if base_mint == t.mint:
                v = (base_vault, quote_vault, quote_mint)
            elif quote_mint == t.mint:
                v = (quote_vault, base_vault, base_mint)
            else:
                v = ()
            self.pool_vaults[pool] = v
        if not v:
            return None
        token_vault, money_vault, money = v
        usd = self.stream.prices.get(money)
        if not usd:
            return None
        res = await self.rpc.call("getMultipleAccounts", [[token_vault, money_vault], {"encoding": "jsonParsed"}])
        try:
            tok, mon = [a["data"]["parsed"]["info"]["tokenAmount"]["uiAmount"] for a in res["value"]]
        except (TypeError, KeyError, IndexError):
            return None
        return mon * usd / tok if tok else None

    async def _check_exit(self, t: Token, smp: Sample, now: float):
        """🚨 Exit warning (backtest 28/10: 5 of 7 rugs warned, 0 false alarm on 30 normal calls): in the 24 h after a
        call, the liquidity falls 35 % below its highest point of the last 5 minutes. Once per call."""
        c = t.call
        if not c or c.get("exit_warned") or now - c["ts"] > 86400 or not smp.liq:
            return
        recent = [s.liq for s in t.series.samples if s.ts >= now - 300 and s.liq]
        top = max(recent) if recent else 0
        if not top or smp.liq > 0.65 * top:
            return
        c["exit_warned"] = True
        drop = (1 - smp.liq / top) * 100
        x = smp.price / c["price"] if c["price"] else 0
        self.db.execute("INSERT OR IGNORE INTO exit_warnings (alert_id, ts, drop_pct, multiple) VALUES (?,?,?,?)",
                        (c["id"], now, drop, x))
        log.warning("EXIT WARNING %s liquidity -%.0f%% in 5 min (x%.2f since the call)", t.info.get("symbol"), drop, x)
        if self.paused:
            return
        text, buttons = cards.exit_card(self._info(t), drop, c["mcap"], smp.mcap, x, now - c["ts"])
        await self.tg.send(text, buttons, reply_to=c["msg_id"])
        for name, p in c.get("posts", {}).items():
            if p["mode"] != "locked":
                try:
                    await self.tg.send(text, buttons, chat_id=p["chat_id"], reply_to=p["msg_id"])
                except Exception:
                    log.exception("exit warning to %s failed", name)

    async def _dev_scan(self):
        """Dev wallet activity, fetched in the BACKGROUND for the tokens that could be called (corrected and calm),
        so the call itself never waits for it. Burner wallet (few transactions) = warning on the card."""
        while True:
            try:
                todo = [t for t in self.tokens.values() if not t.dev and not t.calls and t.info.get("pair_address")
                        and (t.last_eval or {}).get("gate")]
                todo.sort(key=lambda t: -(((t.last_eval or {}).get("m") or {}).get("mult") or [0])[0])
                for t in todo[:10]:
                    t.dev = await self._fetch_dev(t)
            except Exception:
                log.exception("dev scan failed")
            await asyncio.sleep(15)

    async def _fetch_dev(self, t: Token) -> dict:
        pool = t.info.get("pair_address")
        acc = await self.rpc_bg.call("getAccountInfo", [pool, {"encoding": "base64"}])
        value = (acc or {}).get("value")
        if not value or value.get("owner") != PUMPSWAP_PROGRAM:
            return {"creator": None, "txs": None, "ts": time.time()}
        data = base64.b64decode(value["data"][0])
        creator = base58.b58encode(data[211:243]).decode() if len(data) >= 243 else None
        if not creator or creator == "11111111111111111111111111111111":
            return {"creator": None, "txs": None, "ts": time.time()}
        sigs = await self.rpc_bg.call("getSignaturesForAddress", [creator, {"limit": 100}])
        return {"creator": creator, "txs": len(sigs) if sigs is not None else None, "ts": time.time()}

    async def _onchain_ok(self, t: Token, smp: Sample) -> bool:
        """Soft on-chain check of a new record. Measured 25/10 on 21 recent tokens: DexScreener (last trade)
        and the pool reserves agree within ~10 % when the token trades, but drift 15-55 % on quiet tokens and
        far more on dead ones. So a record is only refused when the token is actively traded (>= $1,000 of
        volume in 5 min) AND DexScreener is more than 60 % above the pool. Chain unreadable: kept."""
        if (smp.vol_m5 or 0) < 1000:
            return True
        price = smp.price
        cached = self.onchain_cache.get(t.mint)
        if cached and time.time() - cached[0] < 20:
            onchain = cached[1]
        else:
            onchain = await self._onchain_price(t)
            self.onchain_cache[t.mint] = (time.time(), onchain)
        if not onchain:
            return True
        if price <= 1.6 * onchain:
            return True
        log.warning("ONCHAIN mismatch %s: DexScreener $%.10f vs pool $%.10f (%+.0f%%), record ignored",
                    t.info.get("symbol"), price, onchain, (price / onchain - 1) * 100)
        return False

    def _update_info(self, t: Token, p: dict):
        changed = t.info.get("pair_address") != p["pair_address"] or not t.info.get("symbol")
        if t.info.get("pair_address") and t.info["pair_address"] != p["pair_address"]:
            t.series.hist = []          # other pool: past candles no longer match
            t.info["bootstrapped"] = 0
        for k in ("symbol", "name", "image", "url", "pair_address", "dex_id", "pair_created_at"):
            t.info[k] = p[k]
        t.series.pair_created_at = p["pair_created_at"]
        if changed:
            self.db.execute("UPDATE tokens SET symbol=?, name=?, image=?, url=?, pair_address=?, dex_id=?, "
                            "pair_created_at=?, bootstrapped=? WHERE mint=?",
                            (p["symbol"], p["name"], p["image"], p["url"], p["pair_address"], p["dex_id"],
                             p["pair_created_at"], t.info.get("bootstrapped", 0), t.mint))

    # ------------------------------------------------------------------ detection
    async def check(self, t: Token, now: float):
        if t.busy:
            return
        t.busy = True
        try:
            await self._check(t, now)
        finally:
            t.busy = False

    def gmgn_live(self, now: float) -> bool:
        """GMGN usable: key set, not paused by a rate-limit ban, its last call did not fail, and it
        answered in the last 90 s (it is read ~2x per second with the warm rotation, so silence means
        the loop is down): otherwise the DexScreener trigger takes over, the bot never goes mute."""
        if not self.gmgn.enabled or now < self.gmgn.banned_until:
            return False
        ok, err = self.health.ok.get("GMGN"), self.health.err.get("GMGN")
        if err and (ok is None or err[0] > ok):
            return False
        return ok is not None and now - ok < 90

    async def _check(self, t: Token, now: float):
        t.series.gm_live = self.gmgn_live(now)
        ep = t.episode
        res = evaluate(t.series, now, self.cfg, ep["ref"] if ep else None)
        level = res["level"] or res.get("would_be", 0)
        heating = res["gate"] and (res["m"].get("mult") or [0])[0] >= 2
        # Safety (authorities, top 10) is checked once, as soon as a call is in sight,
        # so it never delays the call itself.
        if (level or heating) and t.series.safety is None and not t.safety_pending:
            t.safety_pending = True
            safety = await self.rpc.token_safety(t.mint, t.info.get("pair_address"))
            t.safety_pending = False
            if safety is not None:
                t.series.safety = safety
                self.db.execute("UPDATE tokens SET safety=? WHERE mint=?", (json.dumps(safety), t.mint))
                res = evaluate(t.series, now, self.cfg, ep["ref"] if ep else None)
        # GMGN risk (dev / bundlers / snipers) must be fresh before a new call can go out.
        if (res["level"] or res.get("would_be")) and not ep and self.gmgn.enabled:
            g = t.series.gm[-1] if t.series.gm else None
            if g is None or now - g["ts"] > self.cfg["gmgn"]["risk_max_age_minutes"] * 60:
                if await self._gmgn_read(t) is not None:
                    res = evaluate(t.series, now, self.cfg, None)
        t.last_eval = res

        if res["filtered"] and now - t.filtered_logged > 1800:
            t.filtered_logged = now
            self.db.execute("INSERT INTO filtered (ts, mint, symbol, would_be, reason, mcap, price, bounce) "
                            "VALUES (?,?,?,?,?,?,?,?)",
                            (now, t.mint, t.info.get("symbol"), res.get("would_be"), res["filtered"],
                             res["m"].get("mcap"), res["m"].get("price"), res["m"].get("bounce_pct")))

        a = self.cfg["alerts"]
        if ep and now - ep["active"] > a["episode_end_minutes"] * 60:
            t.episode = ep = None
        if not res["level"]:
            return
        if ep is None:
            if t.calls >= a["max_calls_per_token"]:
                if now - t.filtered_logged > 1800:   # visible in "Filtered out", once per 30 min
                    t.filtered_logged = now
                    self.db.execute("INSERT INTO filtered (ts, mint, symbol, would_be, reason, mcap, price, bounce) "
                                    "VALUES (?,?,?,?,?,?,?,?)",
                                    (now, t.mint, t.info.get("symbol"), 1, "already called (1 call per token)",
                                     res["m"].get("mcap"), res["m"].get("price"), res["m"].get("bounce_pct")))
                return
            if now - t.last_alert_ts < a["cooldown_minutes"] * 60:
                return
            ep = t.episode = {"id": None, "ref": default_ref(self.cfg, now), "level": 0, "active": now,
                              "call_price": res["m"]["price"], "call_mcap": res["m"]["mcap"], "call_ts": now}
        ep["active"] = now
        if ep["level"] and now - t.last_alert_ts < a["min_followup_minutes"] * 60:
            return   # follow-ups (🟢 / 🔥) never pile up right after the call
        if res["level"] > ep["level"]:
            ep["level"] = res["level"]
            await self.fire(t, res, ep, now)

    async def fire(self, t: Token, res: dict, ep: dict, now: float):
        if self.gmgn.enabled:
            g = t.series.gm[-1] if t.series.gm else None
            if g is not None and now - g["ts"] > self.cfg["gmgn"]["risk_max_age_minutes"] * 60:
                g = None
            if g is None:
                res["m"]["risk"] = {"unknown": True}
            else:
                res["m"]["risk"] = {k: g[k] for k in ("dev_hold", "dev_sold", "bundlers", "rats", "snipers_hold",
                                                       "sniper_wallets", "fresh", "bots", "smart_wallets")}
        m = dict(res["m"], ref_ts=ep["ref"], pair=t.info.get("pair_address"),
                 runup15=self._runup15(t, res["m"]["price"], now))
        if t.dev and t.dev.get("txs") is not None:     # pre-fetched in the background: never delays the call
            m.update(dev_txs=t.dev["txs"], dev_fresh=t.dev["txs"] <= self.cfg["detector"]["filters"]["fresh_dev_max_txs"])
        if res["level"] > 1 and ep.get("call_price"):
            since = [x.price for x in t.series.samples if x.ts >= ep["call_ts"]]
            m.update(call_mcap=ep["call_mcap"], call_ago_min=round((now - ep["call_ts"]) / 60),
                     since_call_pct=round((m["price"] / ep["call_price"] - 1) * 100, 1),
                     max_since_call_pct=round((max(since) / ep["call_price"] - 1) * 100, 1) if since else None)
        cur = self.db.execute(
            "INSERT INTO alerts (ts, mint, symbol, level, episode, price, mcap, metrics) VALUES (?,?,?,?,?,?,?,?)",
            (now, t.mint, t.info.get("symbol"), res["level"], ep["id"], m["price"], m["mcap"], json.dumps(m)))
        if ep["id"] is None:
            ep["id"] = cur.lastrowid
            t.calls += 1
            self.db.execute("UPDATE alerts SET episode = ? WHERE id = ?", (ep["id"], cur.lastrowid))
        t.last_alert_ts = now
        log.info("ALERT %s %s level %d", t.info.get("symbol"), t.mint, res["level"])
        if res["level"] == 1:
            self.db.execute("UPDATE alerts SET best_price = ?, best_mcap = ?, best_ts = ? WHERE id = ?",
                            (m["price"], m["mcap"], now, cur.lastrowid))
        if not self.paused and res["level"] >= self.min_level:
            live = None
            if res["level"] > 1 and ep.get("call_price"):
                live = {"now_pct": m["since_call_pct"], "best_pct": m.get("max_since_call_pct") or m["since_call_pct"],
                        "call_mcap": ep["call_mcap"], "now_mcap": m["mcap"], "ago_s": now - ep["call_ts"],
                        "updated": now}
            text, buttons = cards.call_card(self._info(t), res["level"], m, cur.lastrowid, live)
            msg = await self.tg.send(text, buttons)
            msg_id = msg.get("message_id") if isinstance(msg, dict) else None
            if msg:
                self.db.execute("UPDATE alerts SET sent_telegram = 1, tg_msg_id = ?, milestone = 0 WHERE id = ?",
                                (msg_id, cur.lastrowid))
            if res["level"] == 1:   # a new call: watch it for 🚀 milestones
                t.call = {"id": cur.lastrowid, "ts": now, "price": m["price"], "mcap": m["mcap"],
                          "milestone": 0, "msg_id": msg_id, "best_price": m["price"], "posts": {}}
                if not msg:
                    self.db.execute("UPDATE alerts SET milestone = 0 WHERE id = ?", (cur.lastrowid,))
            await self._post_extra(t, res["level"], text, buttons, m, cur.lastrowid, now)

    # ------------------------------------------------------------------ premium group / free channel
    def _free_call_now(self, now: float) -> bool:
        """True for the first call after today's random time (one free call a day, local time)."""
        day = cards.local(now, "%Y-%m-%d")
        fd = self.db.get("free_day") or {}
        if fd.get("date") != day:
            start = now - (now + self.free_cfg["utc_offset_hours"] * 3600) % 86400
            fd = {"date": day, "at": start + random.uniform(0, self.free_cfg["free_call_window_hours"] * 3600),
                  "used": False}
            self.db.set("free_day", fd)
        if fd["used"] or now < fd["at"]:
            return False
        fd["used"] = True
        self.db.set("free_day", fd)
        return True

    def _save_post(self, call: dict, alert_id: int, dest: str, chat_id: str, msg, mode: str):
        msg_id = msg.get("message_id") if isinstance(msg, dict) else None
        p = {"alert_id": alert_id, "dest": dest, "chat_id": chat_id, "msg_id": msg_id, "mode": mode}
        call["posts"][dest] = p
        self.db.execute("INSERT OR REPLACE INTO posts (alert_id, dest, chat_id, msg_id, mode) VALUES (?,?,?,?,?)",
                        (alert_id, dest, chat_id, msg_id, mode))

    async def _post_extra(self, t: Token, level: int, text: str, buttons, m: dict, alert_id: int, now: float):
        """The call (or its 🟢 / 🔥 follow-up) in the premium group and the free channel."""
        for name, d in self.dests.items():
            chat = str(d["chat_id"])
            try:
                if level == 1 and t.call and t.call["id"] == alert_id:
                    if d.get("mode") == "free":
                        if self._free_call_now(now):
                            msg = await self.tg.send(cards.free_call_card(text), buttons, chat_id=chat)
                            self._save_post(t.call, alert_id, name, chat, msg, "full")
                            self._feed(alert_id, "free_daily", now, m["mcap"], 1.0)
                        else:
                            msg = await self.tg.send(cards.locked_card(m["mcap"], now, self.free_cfg["reveal_multiple"]),
                                                     chat_id=chat)
                            self._save_post(t.call, alert_id, name, chat, msg, "locked")
                            self._feed(alert_id, "locked", now, m["mcap"], 1.0)
                    else:
                        msg = await self.tg.send(text, buttons, chat_id=chat)
                        self._save_post(t.call, alert_id, name, chat, msg, "full")
                elif level > 1 and t.call:
                    p = t.call.get("posts", {}).get(name)
                    if p and p["mode"] != "locked":     # follow-ups: never for a call still locked
                        await self.tg.send(text, buttons, chat_id=chat, reply_to=p["msg_id"])
            except Exception:
                log.exception("post to %s failed", name)

    def _free_post(self, call: dict) -> dict | None:
        """This call's post in the free channel (None if it was never posted there)."""
        for name, p in call.get("posts", {}).items():
            if (self.dests.get(name) or {}).get("mode") == "free":
                return p
        return None

    def _feed(self, alert_id: int, kind: str, ts: float, mcap, multiple: float, step: int = 0):
        """Website live feed event (teaser of the free channel). One per (alert, type, milestone step)."""
        self.db.execute("INSERT OR IGNORE INTO feed_events (alert_id, type, step, ts, mcap, multiple) VALUES (?,?,?,?,?,?)",
                        (alert_id, kind, step, ts, mcap, multiple))

    def _feed_json(self, now: float) -> list[dict]:
        iso = lambda ts: datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
        out = []
        for e in self.db.all("SELECT f.*, a.symbol, a.mint, a.ts AS alert_ts, a.mcap AS alert_mcap FROM feed_events f "
                             "JOIN alerts a ON a.id = f.alert_id WHERE f.ts > ? ORDER BY f.ts DESC LIMIT 20",
                             (now - 86400,)):
            ev = {"type": e["type"], "ts": iso(e["ts"]), "alert_id": e["alert_id"]}
            if e["type"] == "locked":
                ev["alert_mcap"] = round(e["alert_mcap"] or 0)
            elif e["type"] in ("reveal", "milestone"):
                ev.update(symbol=(e["symbol"] or "?").lstrip("$"), mint=e["mint"], alert_ts=iso(e["alert_ts"]),
                          alert_mcap=round(e["alert_mcap"] or 0), now_mcap=round(e["mcap"] or 0),
                          multiple=round(e["multiple"], 1))
            out.append(ev)
        return out

    async def _check_reveal(self, t: Token, smp: Sample, now: float):
        """Free channel: a locked call is unlocked (token + CA) once it reaches the reveal multiple."""
        c = t.call
        x = smp.price / c["price"]
        if x < self.free_cfg["reveal_multiple"]:
            return
        if not c.get("feed_revealed") and self._free_post(c):
            c["feed_revealed"] = True
            # website feed: the free call of the day is shown in full on Telegram only, so on the site it is
            # "revealed" at the same multiple as the locked ones (INSERT OR IGNORE: once per alert)
            self._feed(c["id"], "reveal", now, smp.mcap, x)
        for name, p in list(c.get("posts", {}).items()):
            if p["mode"] != "locked":
                continue
            p["mode"] = "revealed"
            self.db.execute("UPDATE posts SET mode = 'revealed' WHERE alert_id = ? AND dest = ?", (c["id"], name))
            log.info("REVEAL %s x%.1f in %s", t.info.get("symbol"), x, name)
            if not self.paused:
                text, buttons = cards.reveal_card(self._info(t), c["mcap"], smp.mcap, x, now - c["ts"])
                await self.tg.send(text, buttons, chat_id=p["chat_id"], reply_to=p["msg_id"])

    async def _best_posts_loop(self):
        """/best leaderboard posted in the premium group and the free channel at fixed local hours."""
        bp = self.cfg["telegram"]["best_posts"]
        if not bp.get("hours") or not self.dests:
            return
        while True:
            now = time.time()
            slot = cards.local(now, "%Y-%m-%d %H")
            if int(cards.local(now, "%H")) in bp["hours"] and self.db.get("best_post_slot") != slot:
                self.db.set("best_post_slot", slot)
                if not self.paused:
                    text, buttons = self.best_calls(bp.get("window", "1w"))
                    for name, d in self.dests.items():
                        try:
                            await self.tg.send(text, buttons, chat_id=str(d["chat_id"]))
                        except Exception:
                            log.exception("best post to %s failed", name)
            await asyncio.sleep(60)

    async def _recap_loop(self):
        """Free channel: daily recap of the last 24 h at recap_hour (local time)."""
        free = [d for d in self.dests.values() if d.get("mode") == "free"]
        if not free:
            return
        while True:
            now = time.time()
            day = cards.local(now, "%Y-%m-%d")
            if int(cards.local(now, "%H")) >= self.free_cfg["recap_hour"] and self.db.get("recap_day") != day:
                self.db.set("recap_day", day)
                if not self.paused:
                    raw = self.cfg["alerts"].get("stats_since")
                    since = datetime.fromisoformat(raw).timestamp() if raw else 0
                    rows = self._call_rows("AND a.ts >= ?", (max(since, now - 86400),),
                                           order="(COALESCE(a.best_price, a.price) / a.price) DESC", limit=100000)
                    text = cards.recap_card(rows, cards.local(now, "%d/%m"))
                    for d in free:
                        await self.tg.send(text, chat_id=str(d["chat_id"]))
            await asyncio.sleep(60)

    # ------------------------------------------------------------------ 🚀 milestones
    def _milestone_for(self, gain_pct: float) -> int:
        """Highest milestone reached by this gain (0 = none)."""
        a = self.cfg["alerts"]
        steps = sorted(a["milestones_pct"])
        if not steps or gain_pct < steps[0]:
            return 0
        if gain_pct < steps[-1]:
            return max(s for s in steps if s <= gain_pct)
        step = a["milestone_step_after_pct"]
        return int(steps[-1] + (gain_pct - steps[-1]) // step * step)

    async def check_milestone(self, t: Token, smp: Sample, now: float):
        c = t.call
        if not c or not c["price"] or now - c["ts"] > self.cfg["alerts"]["milestone_hours"] * 3600:
            return
        await self._check_reveal(t, smp, now)
        gain = (smp.price / c["price"] - 1) * 100
        reached = self._milestone_for(gain)
        if reached <= c["milestone"]:
            return
        c["milestone"] = reached
        self.db.execute("UPDATE alerts SET milestone = ? WHERE id = ?", (reached, c["id"]))
        log.info("MILESTONE %s +%d%%", t.info.get("symbol"), reached)
        if (self._free_post(c) or {}).get("mode") in ("full", "revealed"):
            self._feed(c["id"], "milestone", now, smp.mcap, smp.price / c["price"], step=reached)
        if self.paused:
            return
        text, buttons = cards.milestone_card(self._info(t), c["mcap"], smp.mcap, smp.price / c["price"], now - c["ts"])
        await self.tg.send(text, buttons, reply_to=c["msg_id"])
        for name, p in c.get("posts", {}).items():
            if p["mode"] != "locked":
                try:
                    await self.tg.send(text, buttons, chat_id=p["chat_id"], reply_to=p["msg_id"])
                except Exception:
                    log.exception("milestone to %s failed", name)

    # ------------------------------------------------------------------ best price since each call
    def update_best(self, t: Token, smp: Sample):
        c = t.call
        if c and smp.price and smp.price > (c.get("best_price") or 0):
            c["best_price"] = smp.price
            # the WHERE guard makes it impossible to ever lower a stored record
            self.db.execute("UPDATE alerts SET best_price = ?, best_mcap = ?, best_ts = ? "
                            "WHERE id = ? AND (best_price IS NULL OR best_price < ?)",
                            (smp.price, smp.mcap, smp.ts, c["id"], smp.price))

    def _backfill_best(self):
        """Calls made before best_price existed: best from the samples still stored (3 days),
        else from the 1 h / 4 h maxima kept in the alert row."""
        # every call: NULL records are filled, records lower than a stored sample are raised
        for a in self.db.all("SELECT * FROM alerts WHERE id = episode"):
            # double confirmation, like the live polls: best of min(two consecutive samples)
            smp = self.db.all("SELECT price, mcap, ts FROM samples WHERE mint = ? AND ts >= ? ORDER BY ts",
                              (a["mint"], a["ts"]))
            pairs = [s if s["price"] < n["price"] else n for s, n in zip(smp, smp[1:])]
            r = max(pairs, key=lambda s: s["price"] or 0) if pairs else None
            cand = [(a["price"], a["mcap"], a["ts"])]
            if r:
                cand.append((r["price"], r["mcap"], r["ts"]))
            for col in ("max_price_4h", "max_price_1h"):
                if a[col] and a[col] > 0 and a["price"]:
                    cand.append((a[col], (a["mcap"] or 0) * a[col] / a["price"], a["ts"]))
            if a["best_price"]:
                cand.append((a["best_price"], a["best_mcap"], a["best_ts"]))
            p, mc, ts = max(cand, key=lambda x: x[0] or 0)
            if p != a["best_price"]:
                self.db.execute("UPDATE alerts SET best_price = ?, best_mcap = ?, best_ts = ? WHERE id = ?",
                                (p, mc, ts, a["id"]))

    def _info(self, t: Token) -> dict:
        return {"mint": t.mint, "symbol": t.info.get("symbol"), "name": t.info.get("name"),
                "url": t.info.get("url"), "dex_id": t.info.get("dex_id")}

    def _call_rows(self, where: str = "", params: tuple = (), order: str = "a.ts DESC", limit: int = 10) -> list[dict]:
        rows = self.db.all("SELECT a.*, (SELECT MAX(level) FROM alerts f WHERE f.episode = a.id) AS top_level "
                           f"FROM alerts a WHERE a.id = a.episode {where} ORDER BY {order} LIMIT ?", (*params, limit))
        out = []
        for r in rows:
            best = r["best_price"] or r["price"]
            out.append({"id": r["id"], "ts": r["ts"], "sym": (r["symbol"] or "?").lstrip("$"), "mint": r["mint"],
                        "gain": (best / r["price"] - 1) * 100 if r["price"] else 0,
                        "mcap": r["mcap"], "best_mcap": r["best_mcap"] or r["mcap"], "top_level": r["top_level"]})
        return out

    def best_calls(self, window: str):
        """/best: stats + top 10 of the window, never before alerts.stats_since (current call criteria)."""
        w = window if window in cards.WINDOWS else "1d"
        rows, since = self._window_rows(w)
        return cards.best_card(rows, w, since)

    def _window_rows(self, w: str) -> tuple[list[dict], float]:
        """Every call of a /best window (best first), never before alerts.stats_since."""
        span = cards.WINDOWS[w][1]
        raw = self.cfg["alerts"].get("stats_since")
        since = datetime.fromisoformat(raw).timestamp() if raw else 0
        start = max(since, time.time() - span) if span else since
        rows = self._call_rows("AND a.ts >= ?", (start,), order="(COALESCE(a.best_price, a.price) / a.price) DESC",
                               limit=100000)
        return rows, since

    def public_leaderboard(self) -> dict:
        """The /best windows as JSON (e.g. for a website leaderboard), same figures as Telegram."""
        iso = lambda ts: datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
        windows = {}
        for w, (label, _) in cards.WINDOWS.items():
            rows, _since = self._window_rows(w)
            xs = sorted(1 + r["gain"] / 100 for r in rows)
            n = len(xs)
            median = (xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2) if n else 0
            windows[w] = {
                "label": label,
                "stats": {"alerts": n,
                          "hit_x2_pct": round(sum(x >= 2 for x in xs) * 100 / n) if n else 0,
                          "hit_20_pct": round(sum(x >= 1.2 for x in xs) * 100 / n) if n else 0,
                          "median_x": round(median, 1), "total_x": round(sum(xs), 1),
                          "avg_x": round(sum(xs) / n, 1) if n else 0},
                "top": [{"rank": i, "symbol": r["sym"], "mint": r["mint"], "alert_mcap": round(r["mcap"] or 0),
                         "peak_mcap": round(r["best_mcap"] or 0), "multiple": round(1 + r["gain"] / 100, 1),
                         "alert_ts": iso(r["ts"])} for i, r in enumerate(rows[:10], 1)]}
        out = {"updated_at": iso(time.time()), "windows": windows}
        try:
            out["feed"] = self._feed_json(time.time())
        except Exception:                      # the leaderboard must never be blocked by the feed
            log.exception("feed failed")
        return out

    async def _public_leaderboard_loop(self):
        """Writes the public leaderboard file every minute (public_leaderboard.path), e.g. served by a web server."""
        path = (self.cfg.get("public_leaderboard") or {}).get("path")
        if not path:
            return
        while True:
            try:
                data = json.dumps(self.public_leaderboard(), separators=(",", ":"))
                tmp = path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(data)
                os.chmod(tmp, 0o644)
                os.replace(tmp, path)          # atomic: the site never reads a half-written file
            except Exception:
                log.exception("public leaderboard failed")
            await asyncio.sleep(60)

    async def pnl_card(self, query: str):
        """/ppnl <ticker or CA>: PNL card image of our call (the latest one for that ticker),
        best multiplier since the call, like Phanes."""
        q = query.strip().lstrip("$")
        if not q:
            return "Usage: /ppnl &lt;ticker or CA&gt;"
        a = self.db.one("SELECT * FROM alerts WHERE id = episode AND (mint = ? OR LOWER(LTRIM(symbol, '$')) = LOWER(?)) "
                        "ORDER BY ts DESC LIMIT 1", (q, q))
        if not a or not a["price"]:
            return f"No Buys Per Minute Volume Scanner call found for {esc(q)}."
        x = max(a["best_price"] or a["price"], a["price"]) / a["price"]
        sym = (a["symbol"] or "?").lstrip("$")
        peak = a["best_mcap"] if a["best_price"] and a["best_price"] > a["price"] else None
        photo = await asyncio.to_thread(pnl.render, sym, x, a["mcap"], time.time() - a["ts"], peak)
        link = f"https://dexscreener.com/solana/{a['mint']}"
        return {"photo": photo, "caption": f"<b>${esc(sym)}</b> · <b>{cards.mult(x)}</b> since the call · "
                                           f"<a href=\"{link}\">DexScreener</a>"}

    async def refresh_call(self, alert_id: int) -> dict | None:
        """🔄 Refresh: rebuilds the call card with the progress since the 🟡 call."""
        a = self.db.one("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        if not a:
            return {"toast": "Call not found"}
        call = self.db.one("SELECT * FROM alerts WHERE id = ?", (a["episode"] or a["id"],)) or a
        tok = self.db.one("SELECT * FROM tokens WHERE mint = ?", (a["mint"],)) or {"mint": a["mint"]}
        info = {k: tok.get(k) for k in ("symbol", "name", "url", "dex_id")} | {"mint": a["mint"]}
        now = time.time()
        t = self.tokens.get(a["mint"])
        price = mcap = None
        if t and t.series.samples and now - t.series.samples[-1].ts < 180:
            price, mcap = t.series.samples[-1].price, t.series.samples[-1].mcap
        else:   # not followed any more: ask DexScreener directly
            pair = tok.get("pair_address")
            data = await self.dex.tokens([a["mint"]], {a["mint"]: pair} if pair else {})
            p = (data or {}).get(a["mint"])
            if p:
                price, mcap = p["price_usd"], p["market_cap"]
        if not price or not call["price"]:
            return {"toast": "No fresh price right now, try again in a minute"}
        best = max(call["best_price"] or call["price"], price)
        live = {"now_pct": (price / call["price"] - 1) * 100, "best_pct": (best / call["price"] - 1) * 100,
                "call_mcap": call["mcap"], "now_mcap": mcap, "ago_s": now - call["ts"], "updated": now}
        text, buttons = cards.call_card(info, a["level"], json.loads(a["metrics"]), a["id"], live)
        return {"text": text, "buttons": buttons, "toast": f"{live['now_pct']:+.0f}% since the call"}

    async def on_callback(self, data: str, is_owner: bool) -> dict | None:
        kind, _, arg = data.partition(":")
        if kind == "rf" and arg.isdigit():
            key = ("rf", arg)
            if time.time() - self.refreshed.get(key, 0) < 8:
                return {"toast": "Just refreshed, wait a few seconds"}
            self.refreshed[key] = time.time()
            return await self.refresh_call(int(arg))
        if kind == "best":
            text, buttons = self.best_calls(arg)
            return {"text": text, "buttons": buttons}
        return None

    # ------------------------------------------------------------------ GMGN shortlist
    def _gmgn_targets(self) -> list[tuple[Token, str]]:
        """Who GMGN reads this cycle.
        HOT  (every cycle): DexScreener volume >= 1.5x, or last GMGN minute >= 3x.
        WARM (in turn): the most active other corrected tokens, so a sudden start is seen within ~50 s
             even before DexScreener moves (half of the good spikes start without any warning).
        Tokens already called are skipped: one call per token, follow-ups only need DexScreener."""
        g = self.cfg["gmgn"]
        hot, warm = [], []
        for t in self.tokens.values():
            e = t.last_eval or {}
            if t.calls or not e.get("gate"):
                continue
            m = e.get("m", {})
            mult = (m.get("mult") or [0])[0]
            mult1m = m.get("mult1m") or 0
            if mult >= 1.5 or mult1m >= 3:
                hot.append((0, max(mult, mult1m / 5), t))
            elif (m.get("mcap") or 0) >= g["warm_min_market_cap_usd"]:
                warm.append((mult, t))
        hot.sort(key=lambda x: -x[1])
        warm.sort(key=lambda x: -x[0])
        pool = [t for _, t in warm[: g["warm_pool"]]]
        pool.sort(key=lambda t: t.series.gm[-1]["ts"] if t.series.gm else 0)   # least recently read first
        hot = [t for _, _, t in hot[: g["hot_max"]]]
        spare = g["hot_max"] - len(hot)          # unused hot slots go to the warm rotation
        return [(t, "hot") for t in hot] + [(t, "warm") for t in pool[: g["warm_per_cycle"] + spare]]

    async def _gmgn_read(self, t: Token, tier: str = "call") -> dict | None:
        g = await self.gmgn.token_info(t.mint)
        if g is not None:
            t.series.gm.append(g)
            t.series.gm = t.series.gm[-20:]
            self.db.execute("INSERT OR IGNORE INTO gm_reads VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (t.mint, g["ts"], tier, g["price"], g["vol_1m"], g["buy_vol_1m"], g["sell_vol_1m"],
                             g["buys_1m"], g["sells_1m"], g["vol_5m"]))
        return g

    async def _gmgn_rank(self):
        """Radar (data only): GMGN 1-min trending in our range, stored in gm_rank."""
        d, g = self.cfg["detector"], self.cfg["gmgn"]
        items = await self.gmgn.rank_1m(d["min_market_cap_usd"], 5_000_000, d["min_liquidity_usd"], g["rank_limit"])
        if not items:
            return
        now = time.time()
        f = lambda v: float(v) if v not in (None, "") else None  # noqa: E731
        rows = []
        for pos, it in enumerate(items):
            mint = it.get("address")
            if not mint:
                continue
            rows.append((now, mint, pos, it.get("symbol"), f(it.get("volume")), it.get("swaps"), f(it.get("market_cap")),
                         f(it.get("liquidity")), f(it.get("price_change_percent1m")), it.get("smart_degen_count"),
                         f(it.get("bundler_rate")), f(it.get("rug_ratio")), int(bool(it.get("is_wash_trading"))),
                         it.get("holder_count"), json.dumps(it) if pos < 20 else None))   # full raw for the top 20 (analysis)
            if mint not in self.tokens:
                self.add_token(mint, "gmgn_rank")      # a token we did not know yet: start tracking it
        self.db.executemany("INSERT INTO gm_rank VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)

    async def _gmgn_loop(self):
        g = self.cfg["gmgn"]
        every = g["cycle_seconds"]
        next_rank = 0
        while True:
            start = time.time()
            budget = int(g["rps"] * every)
            if g.get("rank_every_seconds") and start >= next_rank:
                next_rank = start + g["rank_every_seconds"]
                budget -= 3
                try:
                    await self._gmgn_rank()
                except Exception:
                    log.exception("GMGN rank failed")
            for t, tier in self._gmgn_targets()[:max(0, budget)]:
                if await self._gmgn_read(t, tier) is not None and t.series.samples:
                    await self.check(t, time.time())   # the fast path can fire between two DexScreener polls
            await asyncio.sleep(max(0.5, every - (time.time() - start)))

    # ------------------------------------------------------------------ stream recorder (no alert)
    def _stream_targets(self, now: float) -> dict[str, str]:
        """PumpSwap pools to record: corrected tokens not called yet, and called tokens for an hour."""
        s = self.cfg["stream"]
        scored = []
        for t in self.tokens.values():
            if t.info.get("dex_id") != "pumpswap" or not t.info.get("pair_address"):
                continue
            e = t.last_eval or {}
            recent_call = t.call and now - t.call["ts"] < s["after_call_minutes"] * 60
            if recent_call:
                scored.append((2, 0, t))
            elif e.get("gate") and not t.calls and (e.get("m", {}).get("mcap") or 0) >= s["min_market_cap_usd"]:
                scored.append((1, (e["m"].get("mult") or [0])[0], t))
        scored.sort(key=lambda x: (-x[0], -x[1]))   # called first, then the most active
        return {t.info["pair_address"]: t.mint for _, _, t in scored[: s["max_pools"]]}

    async def _stream_loop(self):
        next_targets = next_prices = 0
        while True:
            now = time.time()
            if now >= next_targets:
                next_targets = now + self.cfg["stream"]["targets_seconds"]
                try:
                    await self.stream.set_targets(self._stream_targets(now))
                except Exception:
                    log.exception("stream targets failed")
            if now >= next_prices:                     # USD price of the money tokens (SOL, PUMP, USDC...)
                next_prices = now + 60
                try:
                    mints = sorted(self.stream.money_mints())
                    for i in range(0, len(mints), 30):
                        data = await self.dex.tokens(mints[i:i + 30]) or {}
                        for m, p in data.items():
                            if p.get("price_usd"):
                                self.stream.prices[m] = p["price_usd"]
                except Exception:
                    log.exception("money prices failed")
            self.stream.flush()
            if self.cfg["shadow"]["enabled"]:
                dirty, self.stream.dirty = self.stream.dirty, set()
                for mint in dirty:
                    t = self.tokens.get(mint)
                    if t:
                        try:
                            hit = self._shadow_check(t, now)
                            live = self.cfg["shadow"].get("live_profile")
                            if hit and live in hit["profiles"] and not t.busy and not t.calls and not t.episode:
                                asyncio.create_task(self._stream_call(t, hit, now))
                        except Exception:
                            log.exception("shadow check failed")
            await asyncio.sleep(2)

    # ------------------------------------------------------------------ SHADOW MODE (recorded, never sent)
    def _runup15(self, t: Token, price: float, now: float) -> float | None:
        lows = [s.price for s in t.series.samples if s.ts >= now - 900]
        return (price / min(lows) - 1) * 100 if lows else None

    def _shadow_check(self, t: Token, now: float):
        """Would the live stream call this token now? Same gate and filters as the real call
        (taken from the last evaluation), plus the 15-min run-up cap. One shadow call per profile and token."""
        sh = self.cfg["shadow"]
        if t.calls:                                     # already called for real: the shadow would only be late
            return
        e = t.last_eval or {}
        if not e.get("gate") or not t.series.samples:
            return
        q = self.stream.recent.get(t.mint)
        if not q:
            return
        win = [x for x in q if x[0] >= now - sh["window_seconds"]]
        if any(x[3] is None for x in win):
            return                                      # money price unknown yet
        net = sum(x[3] for x in win)
        blocks = len({x[1] for x in win if x[3] > 0})
        m, d, f = e["m"], self.cfg["detector"], self.cfg["detector"]["filters"]
        minute = (m.get("baseline") or 0) / 5
        last = t.series.samples[-1]
        before = [x for x in q if x[0] <= last.ts]      # money reserve at the last DexScreener poll
        r_poll = before[-1][2] if before else q[0][2]
        price = last.price * (q[-1][2] / r_poll) ** 2 if r_poll else last.price
        mcap = (last.mcap or 0) * price / last.price
        bounce = (price / m["low"] - 1) * 100 if m.get("low") else None
        runup = self._runup15(t, price, now)
        sf = t.series.safety or {}
        g = t.series.gm[-1] if t.series.gm and now - t.series.gm[-1]["ts"] < 600 else None
        if (mcap < d["min_market_cap_usd"] or (last.liq or 0) < d["min_liquidity_usd"]
                or bounce is None or bounce > d["wake"]["max_bounce_pct"]
                or (runup is not None and runup > sh["max_runup_15m_pct"])
                or (sf.get("top10_pct") or 0) > f["max_top10_pct"] or sf.get("mint_authority") or sf.get("freeze_authority")
                or (m.get("avg_trade") is not None and m["avg_trade"] < f["min_avg_trade_usd"])
                or (g and ((g.get("dev_hold") or 0) * 100 > f["max_dev_hold_pct"]
                           or (g.get("bundlers") or 0) * 100 > f["max_bundler_pct"]
                           or (g.get("snipers_hold") or 0) * 100 > f["max_sniper_hold_pct"]))):
            return
        hits = []
        for name, p in sh["profiles"].items():
            if blocks >= p["min_buy_blocks"] and net >= max(p["min_net_usd"], p["minute_mult"] * minute):
                hits.append(name)
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO shadow_calls (profile, ts, mint, symbol, price, mcap, net_usd_60s, "
                    "normal_minute_usd, buy_blocks, runup15, bounce) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (name, now, t.mint, t.info.get("symbol"), price, mcap, net, minute, blocks, runup, bounce))
                if cur.rowcount:
                    log.info("SHADOW %s %s net $%.0f in 60 s (%d blocks)", name, t.info.get("symbol"), net, blocks)
        if hits:
            return {"profiles": hits, "price": price, "mcap": mcap, "net": net, "blocks": blocks,
                    "bounce": bounce, "runup": runup}
        return None

    async def _stream_call(self, t: Token, hit: dict, now: float):
        """LIVE on-chain trigger (profile shadow.live_profile): 60 s of net buying
        read straight from the pool, in addition to the GMGN trigger (whichever comes first calls, one call
        per token). Before calling: same safety checks as the GMGN path (authorities + top 10, fresh GMGN
        dev / bundlers / snipers)."""
        if t.busy or t.calls or t.episode:
            return
        t.busy = True
        try:
            f = self.cfg["detector"]["filters"]
            if t.series.safety is None:
                safety = await self.rpc.token_safety(t.mint, t.info.get("pair_address"))
                if safety is not None:
                    t.series.safety = safety
                    self.db.execute("UPDATE tokens SET safety=? WHERE mint=?", (json.dumps(safety), t.mint))
            sf = t.series.safety or {}
            if sf.get("mint_authority") or sf.get("freeze_authority") or (sf.get("top10_pct") or 0) > f["max_top10_pct"]:
                return
            if fake_distribution(sf, t.series.samples[-1].buys_m5 if t.series.samples else 0, f):
                log.info("STREAM CALL skipped %s: fake distribution", t.info.get("symbol"))
                return
            if self.gmgn.enabled:
                g = t.series.gm[-1] if t.series.gm else None
                if g is None or time.time() - g["ts"] > self.cfg["gmgn"]["risk_max_age_minutes"] * 60:
                    g = await self._gmgn_read(t)
                if g and ((g.get("dev_hold") or 0) * 100 > f["max_dev_hold_pct"]
                          or (g.get("bundlers") or 0) * 100 > f["max_bundler_pct"]
                          or (g.get("snipers_hold") or 0) * 100 > f["max_sniper_hold_pct"]):
                    return
            if t.calls or t.episode:                     # the GMGN path called it in the meantime
                return
            m = dict((t.last_eval or {}).get("m") or {}, price=hit["price"], mcap=hit["mcap"], trigger="onchain 60s",
                     net_usd_60s=round(hit["net"]), buy_blocks=hit["blocks"])
            if hit.get("bounce") is not None:
                m["bounce_pct"] = round(hit["bounce"], 1)
            ep = t.episode = {"id": None, "ref": default_ref(self.cfg, now), "level": 0, "active": now,
                              "call_price": hit["price"], "call_mcap": hit["mcap"], "call_ts": now}
            ep["level"] = 1
            log.info("STREAM CALL %s net $%.0f in 60 s (%d blocks)", t.info.get("symbol"), hit["net"], hit["blocks"])
            await self.fire(t, {"level": 1, "m": m}, ep, now)
        finally:
            t.busy = False

    # ------------------------------------------------------------------ bootstrap & enrich
    def _needs_bootstrap(self, t: Token) -> bool:
        if t.info.get("bootstrapped") or not t.info.get("pair_address") or not t.series.samples:
            return False
        created = t.series.pair_created_at or 0
        late = t.series.samples[0].ts - created > 600
        return late and (t.series.samples[-1].mcap or 0) >= self.cfg["tracking"]["bootstrap_min_market_cap_usd"]

    async def _bootstrap(self):
        while True:
            todo = [t for t in self.tokens.values() if self._needs_bootstrap(t)]
            if not todo:
                await asyncio.sleep(10)
                continue
            # Tokens already in a correction first, then the biggest.
            t = max(todo, key=lambda t: (bool((t.last_eval or {}).get("m", {}).get("correction_pct", 0) >= 40),
                                         t.series.samples[-1].mcap or 0))
            candles = await self.gecko.candles_5m(t.info["pair_address"])
            if candles is None:
                await asyncio.sleep(5)
                continue
            t.series.hist = candles
            t.info["bootstrapped"] = 1
            self.db.executemany("INSERT OR IGNORE INTO hist VALUES (?,?,?,?,?,?,?)",
                                [(t.mint, *c) for c in candles])
            self.db.execute("UPDATE tokens SET bootstrapped = 1 WHERE mint = ?", (t.mint,))

    async def _enrich(self):
        while True:
            await asyncio.sleep(60)
            close = [t for t in self.tokens.values() if t.info.get("pair_address") and (
                t.episode or ((t.last_eval or {}).get("gate") and max((t.last_eval["m"].get("mult") or [0])[:2]) >= 1.5))]
            close.sort(key=lambda t: -(t.episode["level"] if t.episode else 0))
            for i in range(0, min(len(close), 60), 30):
                batch = close[i:i + 30]
                stats = await self.gecko.pools_stats([t.info["pair_address"] for t in batch])
                for t in batch:
                    if stats and t.info["pair_address"] in stats:
                        t.series.stats = stats[t.info["pair_address"]]

    # ------------------------------------------------------------------ scoring
    def _price_at(self, mint: str, ts: float) -> float | None:
        r = self.db.one("SELECT price FROM samples WHERE mint = ? AND ts BETWEEN ? AND ? "
                        "ORDER BY ABS(ts - ?) LIMIT 1", (mint, ts - 180, ts + 180, ts))
        return r["price"] if r else None

    async def _score(self):
        while True:
            await asyncio.sleep(60)
            now = time.time()
            for a in self.db.all("SELECT * FROM alerts WHERE price_4h IS NULL AND ts > ?", (now - 6 * 3600,)):
                upd = {}
                for col, delay in (("price_15m", 900), ("price_1h", 3600), ("price_4h", 4 * 3600)):
                    if a[col] is None and now >= a["ts"] + delay:
                        upd[col] = self._price_at(a["mint"], a["ts"] + delay) or -1  # -1 = no data
                for col, span in (("max_price_1h", 3600), ("max_price_4h", 4 * 3600)):
                    r = self.db.one("SELECT MAX(price) AS p FROM samples WHERE mint = ? AND ts BETWEEN ? AND ?",
                                    (a["mint"], a["ts"], min(now, a["ts"] + span)))
                    if r and r["p"]:
                        upd[col] = r["p"]
                if upd:
                    sets = ", ".join(f"{k} = ?" for k in upd)
                    self.db.execute(f"UPDATE alerts SET {sets} WHERE id = ?", (*upd.values(), a["id"]))

    # ------------------------------------------------------------------ housekeeping
    async def _housekeeping(self):
        tr = self.cfg["tracking"]
        while True:
            await asyncio.sleep(120)
            now = time.time()
            self.migrations = [x for x in self.migrations if x > now - 3600]
            for t in list(self.tokens.values()):
                last = t.series.samples[-1] if t.series.samples else None
                if last and (last.mcap or 0) < tr["drop_market_cap_usd"]:
                    t.dead_since = t.dead_since or now
                else:
                    t.dead_since = None
                age = now - (t.series.pair_created_at or t.info["discovered_at"])
                recently_alerted = (now - t.last_alert_ts < tr["keep_after_alert_hours"] * 3600
                                    or (t.call and now - t.call["ts"] < self.cfg["alerts"]["milestone_hours"] * 3600))
                reason = None
                if age > tr["max_pair_age_hours"] * 3600 and not recently_alerted and not t.episode:
                    reason = "pair older than 24 h"
                elif t.dead_since and now - t.dead_since > 1800 and not recently_alerted:
                    reason = "dead (market cap)"
                elif t.missing_since and now - t.missing_since > 1800:
                    reason = "no AMM pair on DexScreener"
                if reason:
                    del self.tokens[t.mint]
                    self.db.execute("UPDATE tokens SET status = 'dropped', reason = ? WHERE mint = ?", (reason, t.mint))
                else:  # keep 26 h in memory
                    t.series.samples = [s for s in t.series.samples if s.ts > now - 26 * 3600]
            if int(now) % 3600 < 120:
                self.db.prune(self.cfg["database"]["keep_days"])

    # ------------------------------------------------------------------ state / commands
    def status(self) -> dict:
        now = time.time()
        day = self.db.all("SELECT level, COUNT(*) AS n FROM alerts WHERE ts > ? GROUP BY level", (now - 86400,))
        return {
            "uptime_s": now - self.started_at,
            "tokens": len(self.tokens),
            "hot": sum(1 for t in self.tokens.values() if self._is_hot(t)),
            "corrected": sum(1 for t in self.tokens.values() if (t.last_eval or {}).get("gate")),
            "episodes": sum(1 for t in self.tokens.values() if t.episode),
            "migrations_1h": len([x for x in self.migrations if x > now - 3600]),
            "alerts_24h": {str(r["level"]): r["n"] for r in day},
            "paused": self.paused,
            "min_level": self.min_level,
            "telegram": {"configured": self.tg.enabled, "linked": bool(self.tg.chat_id),
                         "username": self.tg.username, "error": self.tg.error,
                         "group": self.tg.chat_title if self.tg.in_group else None,
                         "topic": bool(self.tg.thread_id)},
            "rpc": self.rpc.name,
            "sources": {name: {"ok": self.health.ok.get(name), "err": self.health.err.get(name),
                               "calls": self.health.calls.get(name, 0)}
                        for name in ("PumpPortal", "DexScreener", "GeckoTerminal", "GMGN", "Stream", "RPC", "Telegram")
                        if (name != "GMGN" or self.gmgn.enabled) and (name != "Stream" or self.stream.enabled)},
            "stream": {"pools": len(self.stream.subs), "mb": round(self.stream.bytes / 1e6, 1),
                       "credits_est": round(self.stream.bytes / 1e6 * 20)},
        }

    def set_paused(self, v: bool):
        self.paused = v
        self.db.set("paused", v)

    def set_min_level(self, v: int):
        self.min_level = v
        self.db.set("min_level", v)

    def scoreboard(self, n: int = 10) -> str:
        """/alerts: the last calls, ranked by the best price since the call."""
        return cards.scoreboard_card(self._call_rows(limit=n))

    async def on_command(self, name: str, args: list[str], is_owner: bool = True) -> str | None:
        if name in ("start", "use"):
            d = self.cfg["detector"]
            return ("<b>Buys Per Minute Volume Scanner</b> — volume-spike alerts on new Solana pairs, "
                    f"after a correction of {d['min_correction_pct']:g} %+, "
                    f"market cap ≥ {cards.usd(d['min_market_cap_usd'])}.\n\n"
                    "🟡 <b>Wake</b> = the call (one per token): volume wakes up well above its normal level "
                    "with buyers in front, price not already far above its low\n"
                    "🟢 <b>Confirmed</b>: follow-up, 15 min sustained, with the % since the call\n"
                    "🔥 <b>Acceleration</b>: follow-up, 30–60 min sustained, new highs\n"
                    "🚀 Milestones since the call (followed 7 days)\n"
                    "Holder, dev, bundler and sniper filters (see config).\n\n"
                    "/best · /alerts · /status · /ppnl &lt;ticker&gt;"
                    + (" · /level 1|2|3 · /pause · /resume · /here · /private" if is_owner else "") + "\n"
                    f"Alerts now: level ≥ {self.min_level}{' (PAUSED)' if self.paused else ''}")
        if name == "status":
            s = self.status()
            a = s["alerts_24h"]
            return (f"<b>Status</b> {'⏸ paused' if s['paused'] else '▶️ running'} · level ≥ {s['min_level']}\n"
                    f"Up {int(s['uptime_s'] // 3600)}h{int(s['uptime_s'] % 3600 // 60):02d}\n"
                    f"Tokens watched: {s['tokens']} ({s['corrected']} corrected ≥50%)\n"
                    f"Pump.fun migrations last hour: {s['migrations_1h']}\n"
                    f"Alerts 24h: 🟡 {a.get('1', 0)} · 🟢 {a.get('2', 0)} · 🔥 {a.get('3', 0)}")
        if name == "alerts":
            return self.scoreboard()
        if name == "best":
            return self.best_calls(args[0].lower() if args else "1d")
        if name == "ppnl":
            return await self.pnl_card(args[0] if args else "")
        if name == "level":
            if args and args[0] in ("1", "2", "3"):
                self.set_min_level(int(args[0]))
                return f"OK: alerts level ≥ {self.min_level} ({LEVEL_NAMES[self.min_level]})."
            return "Usage: /level 1 (all), /level 2 (confirmed +), /level 3 (acceleration only)"
        if name == "pause":
            self.set_paused(True)
            return "⏸ Alerts paused. /resume to restart."
        if name == "resume":
            self.set_paused(False)
            return "▶️ Alerts resumed."
        return "Unknown command. /use"
