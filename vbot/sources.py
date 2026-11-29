"""Free data sources: DexScreener, GeckoTerminal, PumpPortal, Solana RPC.

Checked on 2026-10-11:
  - DexScreener /tokens/v1: up to 30 addresses per call, 300 requests/min, no key.
    Pair fields: volume m5/h1/h6/h24, txns m5/h1 (buys, sells), marketCap, liquidity.
    Profiles / boosts: 60 requests/min.
  - GeckoTerminal keyless API: about 6-8 calls/min before 429 (measured).
    /pools/multi (30 pools per call) gives UNIQUE buyers / sellers on m5, m15, m30, h1.
    /ohlcv/minute?aggregate=5&currency=usd gives past 5-minute candles in USD.
  - PumpPortal websocket: subscribeMigration is free and needs no key
    (trade streams are paid: 0.01 SOL per 10,000 messages — not used).
"""
import asyncio
import json
import logging
import time

import httpx
import websockets

from vbot.ratelimit import RateLimiter

log = logging.getLogger("sources")
logging.getLogger("httpx").setLevel(logging.WARNING)  # never log URLs (RPC / Telegram keys)

SYSTEM_PROGRAM = "11111111111111111111111111111111"


class Health:
    """Last success / error per source, shown in the dashboard header."""

    def __init__(self):
        self.ok: dict[str, float] = {}
        self.err: dict[str, tuple[float, str]] = {}
        self.calls: dict[str, int] = {}

    def success(self, name: str):
        self.ok[name] = time.time()
        self.calls[name] = self.calls.get(name, 0) + 1

    def error(self, name: str, msg: str):
        self.err[name] = (time.time(), msg[:200])


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_pair(p: dict) -> dict:
    liq = p.get("liquidity") or {}
    txns = p.get("txns") or {}
    vol = p.get("volume") or {}
    info = p.get("info") or {}
    base = p.get("baseToken") or {}
    return {
        "mint": base.get("address"),
        "symbol": base.get("symbol"),
        "name": base.get("name"),
        "pair_address": p.get("pairAddress"),
        "dex_id": p.get("dexId"),
        "url": p.get("url"),
        "image": info.get("imageUrl"),
        "price_usd": _num(p.get("priceUsd")),
        # Bonding-curve pairs (Pump.fun before migration...) have no liquidity field.
        "liquidity_usd": _num(liq.get("usd")),
        "market_cap": _num(p.get("marketCap")) or _num(p.get("fdv")),
        "vol_m5": _num(vol.get("m5")),
        "vol_h1": _num(vol.get("h1")),
        "buys_m5": (txns.get("m5") or {}).get("buys", 0),
        "sells_m5": (txns.get("m5") or {}).get("sells", 0),
        "pair_created_at": (p["pairCreatedAt"] / 1000) if p.get("pairCreatedAt") else None,
    }


class DexScreener:
    def __init__(self, cfg: dict, health: Health):
        self.base = cfg["sources"]["dexscreener"]
        self.limiter = RateLimiter(cfg["sources"]["dexscreener_rps"])
        self.http = httpx.AsyncClient(timeout=20)
        self.health = health

    async def _get(self, path: str):
        for attempt in range(4):
            await self.limiter.wait()
            try:
                r = await self.http.get(self.base + path)
            except httpx.HTTPError as e:
                self.health.error("DexScreener", str(e) or "network error")
                await asyncio.sleep(2 * (attempt + 1))
                continue
            if r.status_code == 429:
                self.health.error("DexScreener", "rate limited (429)")
                self.limiter.pause(10)
                continue
            if r.status_code >= 500:
                await asyncio.sleep(2 * (attempt + 1))
                continue
            if r.status_code != 200:
                self.health.error("DexScreener", f"HTTP {r.status_code}")
                return None
            self.health.success("DexScreener")
            return r.json()
        return None

    async def tokens(self, mints: list[str], pinned: dict[str, str] | None = None) -> dict[str, dict] | None:
        """One AMM pair per token: the pinned pair if still listed, else the most liquid.
        Bonding-curve pairs are ignored. None if the call failed."""
        pinned = pinned or {}
        data = await self._get("/tokens/v1/solana/" + ",".join(mints[:30]))
        if data is None:
            return None
        best: dict[str, dict] = {}
        for p in data:
            parsed = parse_pair(p)
            mint = parsed["mint"]
            if mint not in mints or parsed["liquidity_usd"] is None or parsed["price_usd"] is None:
                continue
            if pinned.get(mint) == parsed["pair_address"]:
                best[mint] = parsed | {"_pinned": True}
                continue
            cur = best.get(mint)
            if cur is None or (not cur.get("_pinned") and parsed["liquidity_usd"] > cur["liquidity_usd"]):
                best[mint] = parsed
        return best

    async def latest_profiles(self) -> list[str]:
        mints = []
        for path in ("/token-profiles/latest/v1", "/token-boosts/latest/v1"):
            data = await self._get(path) or []
            mints += [d["tokenAddress"] for d in data
                      if d.get("chainId") == "solana" and d.get("tokenAddress")]
        return list(dict.fromkeys(mints))

    async def close(self):
        await self.http.aclose()


class GeckoTerminal:
    HEADERS = {"Accept": "application/json;version=20230302"}
    # Bonding-curve "pools" (not tradable on an AMM yet): ignored at discovery.
    SKIP_DEXES = {"pump-fun", "meteora-dbc", "raydium-launchlab", "bonk-fun", "moonshot", "believe"}

    def __init__(self, cfg: dict, health: Health):
        self.base = cfg["sources"]["geckoterminal"]
        self.limiter = RateLimiter(1 / cfg["sources"]["geckoterminal_seconds_per_call"])
        self.http = httpx.AsyncClient(timeout=30, headers=self.HEADERS)
        self.health = health

    async def _get(self, path: str):
        for attempt in range(3):
            await self.limiter.wait()
            try:
                r = await self.http.get(self.base + path)
            except httpx.HTTPError as e:
                self.health.error("GeckoTerminal", str(e) or "network error")
                continue
            if r.status_code == 429:
                self.health.error("GeckoTerminal", "rate limited (429), waiting 60 s")
                self.limiter.pause(60)
                continue
            if r.status_code == 404:
                return {}
            if r.status_code != 200:
                self.health.error("GeckoTerminal", f"HTTP {r.status_code}")
                continue
            self.health.success("GeckoTerminal")
            return r.json()
        return None

    async def discover(self) -> list[str]:
        """Token mints of new and trending Solana AMM pools."""
        mints: list[str] = []
        for path in ("/networks/solana/new_pools?page=1",
                     "/networks/solana/trending_pools?page=1&duration=5m",
                     "/networks/solana/trending_pools?page=1&duration=1h"):
            data = await self._get(path) or {}
            for pool in data.get("data", []):
                rel = pool.get("relationships", {})
                dex = rel.get("dex", {}).get("data", {}).get("id", "")
                base = rel.get("base_token", {}).get("data", {}).get("id", "")
                if dex in self.SKIP_DEXES or not base.startswith("solana_"):
                    continue
                mints.append(base.removeprefix("solana_"))
        return list(dict.fromkeys(mints))

    async def candles_5m(self, pool: str) -> list[tuple] | None:
        """Past 5-minute candles in USD: (start_ts, o, h, l, c, volume_usd), oldest first."""
        data = await self._get(f"/networks/solana/pools/{pool}/ohlcv/minute"
                               f"?aggregate=5&limit=300&currency=usd")
        if data is None:
            return None
        rows = (data.get("data") or {}).get("attributes", {}).get("ohlcv_list", [])
        out = [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]))
               for r in rows if r[2] and r[3]]
        return sorted(out)

    async def pools_stats(self, pools: list[str]) -> dict[str, dict] | None:
        """Unique buyers / sellers per pool (up to 30 pools per call)."""
        data = await self._get("/networks/solana/pools/multi/" + ",".join(pools[:30]))
        if data is None:
            return None
        out = {}
        for p in data.get("data", []):
            a = p.get("attributes", {})
            tx = a.get("transactions", {})
            vol = a.get("volume_usd", {})
            out[a.get("address")] = {
                "buyers_m5": (tx.get("m5") or {}).get("buyers"),
                "sellers_m5": (tx.get("m5") or {}).get("sellers"),
                "buyers_m15": (tx.get("m15") or {}).get("buyers"),
                "sellers_m15": (tx.get("m15") or {}).get("sellers"),
                "buys_m15": (tx.get("m15") or {}).get("buys"),
                "sells_m15": (tx.get("m15") or {}).get("sells"),
                "buyers_h1": (tx.get("h1") or {}).get("buyers"),
                "vol_m15": _num(vol.get("m15")),
                "ts": time.time(),
            }
        return out

    async def close(self):
        await self.http.aclose()


class PumpPortal:
    """Live Pump.fun migrations (token finished its bonding curve and got an AMM pool)."""

    def __init__(self, cfg: dict, health: Health):
        self.url = cfg["sources"]["pumpportal_ws"]
        self.health = health
        self.connected = False

    async def run(self, on_migration):
        backoff = 2
        while True:
            try:
                # One single connection (PumpPortal bans multiple connections).
                async with websockets.connect(self.url, ping_interval=20, ping_timeout=20) as ws:
                    await ws.send(json.dumps({"method": "subscribeMigration"}))
                    self.connected = True
                    backoff = 2
                    async for raw in ws:
                        msg = json.loads(raw)
                        self.health.success("PumpPortal")
                        if msg.get("txType") == "migrate" and msg.get("mint"):
                            await on_migration(msg["mint"])
            except asyncio.CancelledError:
                raise
            except Exception as e:  # network drop, server restart...
                self.health.error("PumpPortal", f"disconnected: {e}")
            self.connected = False
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


class SolanaRpc:
    def __init__(self, cfg: dict, health: Health):
        self.url = cfg["sources"]["rpc_url"]
        self.name = cfg["sources"]["rpc_name"]
        self.limiter = RateLimiter(cfg["sources"]["rpc_rps"])
        self.http = httpx.AsyncClient(timeout=30)
        self.health = health

    async def call(self, method: str, params: list):
        for attempt in range(4):
            await self.limiter.wait()
            try:
                r = await self.http.post(self.url, json={
                    "jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            except httpx.HTTPError:
                self.health.error("RPC", f"{method}: network error")
                await asyncio.sleep(2 * (attempt + 1))
                continue
            if r.status_code == 429 or r.status_code >= 500:
                self.health.error("RPC", f"{method}: HTTP {r.status_code}")
                self.limiter.pause(3 * (attempt + 1))
                continue
            body = r.json()
            if "error" in body:
                self.health.error("RPC", f"{method}: {body['error'].get('message', '')}")
                return None
            self.health.success("RPC")
            return body.get("result")
        return None

    async def token_safety(self, mint: str, pair_address: str | None) -> dict | None:
        """Mint / freeze authority + share of the top 10 holders (pools excluded). 4 calls."""
        info = await self.call("getAccountInfo", [mint, {"encoding": "jsonParsed"}])
        value = (info or {}).get("value")
        if not value or not isinstance(value.get("data"), dict):
            return None
        m = value["data"]["parsed"]["info"]
        out = {"mint_authority": m.get("mintAuthority") is not None,
               "freeze_authority": m.get("freezeAuthority") is not None,
               "top10_pct": None}
        supply = int(m["supply"])
        largest = await self.call("getTokenLargestAccounts", [mint])
        accounts = (largest or {}).get("value") or []
        if not accounts or not supply:
            return out
        parsed = await self.call("getMultipleAccounts", [[a["address"] for a in accounts],
                                                         {"encoding": "jsonParsed"}])
        owners = []
        for acc, data in zip(accounts, (parsed or {}).get("value") or []):
            try:
                owners.append((data["data"]["parsed"]["info"]["owner"], int(acc["amount"])))
            except (TypeError, KeyError):
                continue
        kinds = await self.call("getMultipleAccounts", [[o for o, _ in owners], {
            "encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}])
        holders = []
        for (owner, amount), kind in zip(owners, (kinds or {}).get("value") or []):
            # Pools and lockers are owned by a program, real wallets by the System Program.
            if owner == pair_address or (kind is not None and kind.get("owner") != SYSTEM_PROGRAM):
                continue
            holders.append(amount / supply * 100)
        out["top10_pct"] = round(sum(holders[:10]), 1)
        return out

    async def close(self):
        await self.http.aclose()
