"""GMGN OpenAPI (read-only key, checked 2026-10-12).

  - Host https://openapi.gmgn.ai, header X-APIKEY, query timestamp + client_id (uuid) on every call.
  - IPv4 only (GMGN rejects IPv6): the HTTP client binds to 0.0.0.0.
  - Free tier: documented 5 requests/s, but bursts get the IP banned (measured 2026-10-12):
    we stay at a smooth 2 requests/s, ONE token per call (no batch) -> only used on a shortlist.
  - /v1/token/info gives in one call:
      price.*_1m  last-minute volume, buy / sell volume (USD), buys / sells   -> fast trigger
      stat.* / dev.* / wallet_tags_stat.*  dev holdings, bundlers, snipers... -> risk line
"""
import asyncio
import logging
import time
import uuid

import httpx

from vbot.ratelimit import RateLimiter

log = logging.getLogger("gmgn")


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_info(d: dict) -> dict:
    p = d.get("price") or {}
    s = d.get("stat") or {}
    dev = d.get("dev") or {}
    tags = d.get("wallet_tags_stat") or {}
    status = str(dev.get("creator_token_status") or "")
    return {
        "ts": time.time(),
        "price": _f(p.get("price")),
        "vol_1m": _f(p.get("volume_1m")) or 0.0,
        "buy_vol_1m": _f(p.get("buy_volume_1m")) or 0.0,
        "sell_vol_1m": _f(p.get("sell_volume_1m")) or 0.0,
        "buys_1m": int(p.get("buys_1m") or 0),
        "sells_1m": int(p.get("sells_1m") or 0),
        "vol_5m": _f(p.get("volume_5m")),
        # risk (rates are 0-1 fractions in the live output)
        # the dev team rate already includes the creator wallet (same value seen live): take the max
        "dev_hold": max(_f(s.get("creator_hold_rate")) or 0, _f(s.get("dev_team_hold_rate")) or 0),
        "dev_sold": status in ("sell", "creator_close"),
        "bundlers": _f(s.get("top_bundler_trader_percentage")),
        "rats": _f(s.get("top_rat_trader_percentage")),
        "snipers_hold": _f(s.get("top70_sniper_hold_rate")),
        "sniper_wallets": tags.get("sniper_wallets"),
        "fresh": _f(s.get("fresh_wallet_rate")),
        "bots": _f(s.get("bot_degen_rate")),
        "smart_wallets": tags.get("smart_wallets"),
        "top10": _f(s.get("top_10_holder_rate")),
    }


class GMGN:
    HOST = "https://openapi.gmgn.ai"

    def __init__(self, cfg: dict, health):
        g = cfg["gmgn"]
        self.key = g["api_key"]
        self.limiter = RateLimiter(g["rps"])
        self.http = httpx.AsyncClient(timeout=10, transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0"))
        self.health = health
        self.banned_until = 0.0

    @property
    def enabled(self) -> bool:
        return bool(self.key)

    async def token_info(self, mint: str) -> dict | None:
        if time.time() < self.banned_until:
            return None
        for attempt in range(2):
            await self.limiter.wait()
            params = {"chain": "sol", "address": mint, "timestamp": int(time.time()), "client_id": str(uuid.uuid4())}
            try:
                r = await self.http.get(self.HOST + "/v1/token/info", params=params, headers={"X-APIKEY": self.key})
                body = r.json()
            except Exception as e:   # httpx errors, but also ssl.SSLError / OSError that are not httpx errors
                self.health.error("GMGN", f"network error: {type(e).__name__}")
                await asyncio.sleep(1)
                continue
            if r.status_code == 429:
                # GMGN bans the IP after repeated violations and every retry extends the ban:
                # wait until the reset time it gives, never retry right away.
                try:
                    reset = float(r.headers.get("x-ratelimit-reset") or 0)
                except ValueError:
                    reset = 0
                wait = max(10.0, reset - time.time() + 2)
                self.banned_until = time.time() + wait
                self.health.error("GMGN", f"rate limited, paused {wait:.0f} s")
                log.warning("GMGN rate limit: paused %.0f s", wait)
                return None
            if r.status_code != 200 or body.get("code") != 0:
                self.health.error("GMGN", f"HTTP {r.status_code}: {str(body.get('message') or body.get('msg'))[:80]}")
                return None
            self.health.success("GMGN")
            return parse_info(body.get("data") or {})
        return None

    async def rank_1m(self, min_mcap: float, max_mcap: float, min_liq: float, limit: int) -> list[dict] | None:
        """1-minute trending (GET /v1/market/rank, weight 3), server-side filtered on our range."""
        if time.time() < self.banned_until:
            return None
        for _ in range(3):                      # weight 3 = three slots of our smooth budget
            await self.limiter.wait()
        params = [("chain", "sol"), ("interval", "1m"), ("limit", limit), ("order_by", "volume"),
                  ("min_marketcap", int(min_mcap)), ("max_marketcap", int(max_mcap)), ("min_liquidity", int(min_liq)),
                  ("timestamp", int(time.time())), ("client_id", str(uuid.uuid4()))]
        try:
            r = await self.http.get(self.HOST + "/v1/market/rank", params=params, headers={"X-APIKEY": self.key})
            body = r.json()
        except Exception as e:
            self.health.error("GMGN", f"rank: network error: {type(e).__name__}")
            return None
        if r.status_code == 429:
            try:
                reset = float(r.headers.get("x-ratelimit-reset") or 0)
            except ValueError:
                reset = 0
            wait = max(10.0, reset - time.time() + 2)
            self.banned_until = time.time() + wait
            self.health.error("GMGN", f"rank rate limited, paused {wait:.0f} s")
            return None
        if body.get("code") != 0:
            self.health.error("GMGN", f"rank: {str(body.get('message'))[:80]}")
            return None
        self.health.success("GMGN")
        # the list sits a few levels down depending on the API version: find it
        d = body.get("data")
        for _ in range(3):
            if isinstance(d, list):
                return d
            if isinstance(d, dict):
                d = d.get("rank") if "rank" in d else d.get("data")
        return []

    async def close(self):
        await self.http.aclose()
