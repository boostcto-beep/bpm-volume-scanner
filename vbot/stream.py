"""Real-time money flow of PumpSwap pools (Helius standard websockets, free plan).

For every watched pool we subscribe to its MONEY vault: the token account of the side that is not
the token itself (WSOL for most pools, but also PUMP, USDC... — 2026-10-19: 15 % of the pools, incl.
Gato and onboard, are quoted in PUMP and were invisible when only SOL pools were read).
accountSubscribe + dataSlice: only the 8 bytes of the amount. Each notification = the money reserve
after a block (0.4 s): the change is the net money bought (+) or sold (-) in that block, converted to
USD with the money token's price. On a constant-product pool the token price ~ money reserve².

Measured 2026-10-13: 53 pools -> 2.2 MB / 15 min (~4,300 Helius credits / day, websocket data costs
~20 credits per MB). Listening to the full trade logs instead cost ~85,000 credits / day.

Pool account layout (official pump_amm IDL): discriminator 8 | pool_bump 1 | index 2 | creator 32 |
base_mint 32 | quote_mint 32 | lp_mint 32 | pool_base_token_account 32 | pool_quote_token_account 32
"""
import asyncio
import base64
import collections
import json
import logging
import struct
import time

import base58
import websockets

log = logging.getLogger("stream")
WSOL = "So11111111111111111111111111111111111111112"
PUMPSWAP_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"


def parse_pool(data: bytes, token_mint: str) -> tuple[str | None, str | None]:
    """(money vault, money mint) of a PumpSwap pool: the side that is not the token."""
    if len(data) < 203:
        return None, None
    b58 = lambda o: base58.b58encode(data[o:o + 32]).decode()  # noqa: E731
    base_mint, quote_mint, base_vault, quote_vault = b58(43), b58(75), b58(139), b58(171)
    if base_mint == token_mint:
        return quote_vault, quote_mint
    if quote_mint == token_mint:
        return base_vault, base_mint
    # token not found in the pool (should not happen): fall back to the SOL side if any
    if base_mint == WSOL:
        return base_vault, WSOL
    if quote_mint == WSOL:
        return quote_vault, WSOL
    return None, None


class PoolStream:
    def __init__(self, cfg: dict, health, rpc, db):
        self.url = cfg["sources"]["rpc_url"].replace("https://", "wss://")
        self.enabled = cfg["sources"]["rpc_name"] == "Helius" and cfg["stream"]["enabled"]
        self.max_pools = cfg["stream"]["max_pools"]
        self.health, self.rpc, self.db = health, rpc, db
        self.vault_of: dict[str, tuple] = {}         # pool -> (money vault, money mint) / (None, None)
        self.wanted: dict[str, str] = {}             # vault -> token mint
        self.money: dict[str, str] = {}              # vault -> money mint
        self.decimals: dict[str, int] = {WSOL: 9}    # money mint -> decimals
        self.prices: dict[str, float] = {}           # money mint -> USD (set by the engine)
        self.subs: dict[str, int] = {}               # vault -> subscription id
        self.sub_vault: dict[int, str] = {}          # subscription id -> vault
        self.pending: dict[int, str] = {}            # request id -> vault
        self.last: dict[str, float] = {}             # vault -> last money reserve
        self.recent: dict[str, collections.deque] = collections.defaultdict(collections.deque)
        self.dirty: set[str] = set()                 # mints with new flow since the last shadow check
        self.rows: list[tuple] = []
        self.ws = None
        self.req = 0
        self.bytes = 0
        self.connected = False
        for r in db.all("SELECT pool, vault, money_mint FROM pool_vaults"):
            if r["vault"]:                            # unresolved pools (old SOL-only logic) are retried
                self.vault_of[r["pool"]] = (r["vault"], r["money_mint"] or WSOL)

    # ---------------------------------------------------------------- which pools
    async def set_targets(self, pools: dict[str, str]):
        """pools: {pool address: token mint}. Resolves unknown vaults (1 RPC call per 100 pools), then (un)subscribes."""
        unknown = [p for p in pools if p not in self.vault_of]
        for i in range(0, len(unknown), 100):
            chunk = unknown[i:i + 100]
            res = await self.rpc.call("getMultipleAccounts", [chunk, {"encoding": "base64"}])
            if res is None:
                continue                              # RPC down: retry next time
            for p, acc in zip(chunk, res.get("value") or []):
                vault, money = (parse_pool(base64.b64decode(acc["data"][0]), pools[p])
                                if acc and acc.get("owner") == PUMPSWAP_PROGRAM else (None, None))
                self.vault_of[p] = (vault, money)
                self.db.execute("INSERT OR REPLACE INTO pool_vaults (pool, vault, money_mint) VALUES (?, ?, ?)",
                                (p, vault, money))
        for money in {m for _, m in self.vault_of.values() if m and m not in self.decimals}:
            info = await self.rpc.call("getAccountInfo", [money, {"encoding": "jsonParsed"}])
            try:
                self.decimals[money] = int(info["value"]["data"]["parsed"]["info"]["decimals"])
            except (TypeError, KeyError):
                pass
        wanted, money_of = {}, {}
        for p, mint in pools.items():
            vault, money = self.vault_of.get(p, (None, None))
            if vault and money in self.decimals and len(wanted) < self.max_pools:
                wanted[vault], money_of[vault] = mint, money
        self.wanted, self.money = wanted, money_of
        if self.ws is not None and self.connected:
            await self._sync()

    def money_mints(self) -> set[str]:
        return set(self.money.values()) | {WSOL}

    async def _sync(self):
        for vault in [v for v in self.subs if v not in self.wanted]:
            sub = self.subs.pop(vault)
            self.sub_vault.pop(sub, None)
            await self._send("accountUnsubscribe", [sub])
        for vault in [v for v in self.wanted if v not in self.subs and v not in self.pending.values()]:
            self.pending[await self._send("accountSubscribe", [vault, {
                "encoding": "base64", "commitment": "processed", "dataSlice": {"offset": 64, "length": 8}}])] = vault

    async def _send(self, method: str, params: list) -> int:
        self.req += 1
        await self.ws.send(json.dumps({"jsonrpc": "2.0", "id": self.req, "method": method, "params": params}))
        return self.req

    # ---------------------------------------------------------------- the connection
    async def run(self):
        backoff = 2
        while True:
            try:
                async with websockets.connect(self.url, max_size=None, ping_interval=20, ping_timeout=20) as ws:
                    self.ws, self.connected = ws, True
                    self.subs.clear(); self.sub_vault.clear(); self.pending.clear(); self.last.clear()
                    await self._sync()
                    backoff = 2
                    async for raw in ws:
                        self.bytes += len(raw)
                        self._on_message(json.loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # network drop, server restart...
                self.health.error("Stream", f"disconnected: {str(e)[:80]}")
            self.connected = False
            self.ws = None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    def _on_message(self, msg: dict):
        if "id" in msg:                              # answer to (un)subscribe
            vault = self.pending.pop(msg["id"], None)
            if vault and "result" in msg:
                self.subs[vault] = msg["result"]
                self.sub_vault[msg["result"]] = vault
            elif vault:
                self.health.error("Stream", str(msg.get("error"))[:80])
            return
        if msg.get("method") != "accountNotification":
            return
        p = msg["params"]
        vault = self.sub_vault.get(p["subscription"])
        if not vault or vault not in self.wanted:
            return
        res = p["result"]
        money = self.money.get(vault, WSOL)
        amount = struct.unpack_from("<Q", base64.b64decode(res["value"]["data"][0]), 0)[0] / 10 ** self.decimals.get(money, 9)
        prev = self.last.get(vault)
        self.last[vault] = amount
        self.health.success("Stream")
        if prev is None or amount == prev:
            return
        mint, now, slot = self.wanted[vault], time.time(), res["context"]["slot"]
        usd = self.prices.get(money)
        delta_usd = (amount - prev) * usd if usd else None
        self.rows.append((mint, now, slot, amount, amount - prev, money, delta_usd))
        q = self.recent[mint]
        q.append((now, slot, amount, delta_usd))
        while q and q[0][0] < now - 2400:            # keep 40 min in memory (shadow trigger)
            q.popleft()
        self.dirty.add(mint)

    def flush(self):
        """Writes the recorded flows (called every few seconds by the engine)."""
        if self.rows:
            rows, self.rows = self.rows, []
            self.db.executemany("INSERT INTO flows (mint, ts, slot, reserve, delta, money_mint, delta_usd) "
                                "VALUES (?,?,?,?,?,?,?)", rows)
