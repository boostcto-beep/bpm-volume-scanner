"""Local dashboard API (FastAPI) + static files."""
import json
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from vbot.config import ROOT
from vbot.detector import W, price_points, window_at
from vbot.engine import Engine


class LevelIn(BaseModel):
    level: int


def _alert_row(r: dict) -> dict:
    r = dict(r)
    r["metrics"] = json.loads(r["metrics"] or "{}")
    p = r["price"]
    for col in ("price_15m", "price_1h", "price_4h", "max_price_1h", "max_price_4h"):
        v = r.get(col)
        r[col.replace("price", "ret")] = round((v / p - 1) * 100, 1) if v and v > 0 and p else None
    return r


def create_app(cfg: dict) -> FastAPI:
    engine = Engine(cfg)

    @asynccontextmanager
    async def lifespan(app):
        await engine.start()
        yield
        await engine.stop()

    app = FastAPI(lifespan=lifespan)
    app.state.engine = engine
    app.mount("/static", StaticFiles(directory=ROOT / "web"), name="static")

    @app.get("/")
    def index():
        return FileResponse(ROOT / "web" / "index.html")

    @app.get("/api/state")
    def state():
        return engine.status()

    @app.get("/api/alerts")
    def alerts(limit: int = 100):
        rows = engine.db.all("SELECT * FROM alerts ORDER BY ts DESC LIMIT ?", (min(limit, 500),))
        out = []
        for r in rows:
            a = _alert_row(r)
            t = engine.tokens.get(a["mint"])
            a["image"] = t.info.get("image") if t else None
            a["url"] = t.info.get("url") if t else None
            if t and t.series.samples and a["price"]:
                a["ret_now"] = round((t.series.samples[-1].price / a["price"] - 1) * 100, 1)
            out.append(a)
        return out

    @app.get("/api/watch")
    def watch():
        """Tokens past their correction, closest to an alert first."""
        rows = []
        for t in engine.tokens.values():
            e = t.last_eval or {}
            if not e.get("gate"):
                continue
            m = e["m"]
            rows.append({"mint": t.mint, "symbol": t.info.get("symbol"), "image": t.info.get("image"),
                         "mcap": m.get("mcap"), "correction_pct": m.get("correction_pct"),
                         "bounce_pct": m.get("bounce_pct"), "mult": m.get("mult", [0])[:3],
                         "baseline": m.get("baseline"), "age_h": m.get("age_h"),
                         "reason": e.get("reason"), "level": t.episode["level"] if t.episode else 0})
        rows.sort(key=lambda r: (-r["level"], -max(r["mult"] or [0])))
        return rows[:60]

    @app.get("/api/filtered")
    def filtered():
        return engine.db.all("SELECT * FROM filtered ORDER BY ts DESC LIMIT 40")

    @app.get("/api/token/{mint}")
    def token(mint: str):
        t = engine.tokens.get(mint)
        if t is None:
            raise HTTPException(404, "Token no longer tracked")
        s = t.series
        pts = price_points(s)
        price = [{"time": int(ts), "value": (h + lo) / 2 if h != lo else h} for ts, h, lo in pts]
        dedup = {}
        for p in price:
            dedup[p["time"]] = p
        vol = []
        if pts:
            start = int(pts[0][0] // W * W) + W
            for ts in range(start, int(time.time()) + 1, W):
                v = window_at(s, ts)
                if v is not None:
                    vol.append({"time": ts, "value": v})
        alerts = [_alert_row(r) for r in engine.db.all(
            "SELECT * FROM alerts WHERE mint = ? ORDER BY ts", (mint,))]
        e = t.last_eval or {}
        return {"mint": mint, "symbol": t.info.get("symbol"), "url": t.info.get("url"),
                "price": sorted(dedup.values(), key=lambda p: p["time"]), "volume": vol,
                "alerts": alerts, "eval": {"reason": e.get("reason"), "m": e.get("m")},
                "cluster_url": cfg["links"]["cluster_analyzer"] + mint}

    @app.post("/api/pause")
    def pause():
        engine.set_paused(not engine.paused)
        return {"paused": engine.paused}

    @app.post("/api/level")
    def level(body: LevelIn):
        if body.level not in (1, 2, 3):
            raise HTTPException(400, "level must be 1, 2 or 3")
        engine.set_min_level(body.level)
        return {"min_level": engine.min_level}

    @app.post("/api/telegram/test")
    async def telegram_test():
        if not engine.tg.enabled:
            raise HTTPException(400, "TELEGRAM_BOT_TOKEN is empty in .env")
        if not engine.tg.chat_id:
            raise HTTPException(400, "Send /start to your bot in Telegram first")
        ok = await engine.tg.send("✅ Buys Per Minute Volume Scanner is connected. Alerts will arrive here.")
        if not ok:
            raise HTTPException(502, engine.tg.error or "Telegram error")
        return {"ok": True}

    return app
