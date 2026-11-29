"""Loads config.yaml (or config.example.yaml when there is none yet) and .env."""
import os
from pathlib import Path

import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
SOL_MINT = "So11111111111111111111111111111111111111112"


def load_config(path: Path | None = None) -> dict:
    load_dotenv(ROOT / ".env", override=True)
    if path is None:
        path = ROOT / "config.yaml"
        if not path.exists():
            path = ROOT / "config.example.yaml"
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    db_path = Path(cfg["database"]["path"])
    if not db_path.is_absolute():
        cfg["database"]["path"] = str(ROOT / db_path)
    key = os.environ.get("HELIUS_API_KEY", "").strip()
    cfg["sources"]["rpc_url"] = (
        f"https://mainnet.helius-rpc.com/?api-key={key}" if key else cfg["sources"]["public_rpc"]
    )
    cfg["sources"]["rpc_name"] = "Helius" if key else "Public RPC"
    cfg["telegram"]["token"] = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    cfg["telegram"]["chat_id"] = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    cfg["telegram"]["thread_id"] = os.environ.get("TELEGRAM_THREAD_ID", "").strip()
    cfg["telegram"]["owner_id"] = os.environ.get("TELEGRAM_OWNER_ID", "").strip()
    cfg.setdefault("stream", {"enabled": False, "max_pools": 300, "targets_seconds": 30,
                              "after_call_minutes": 60, "min_market_cap_usd": 20000})
    cfg["telegram"].setdefault("destinations", {})
    cfg["telegram"].setdefault("free", {"reveal_multiple": 2, "recap_hour": 5, "utc_offset_hours": 0,
                                        "free_call_window_hours": 20})
    cfg["telegram"].setdefault("referral", None)
    cfg["telegram"].setdefault("best_posts", {"hours": [], "window": "1w"})
    cfg.setdefault("shadow", {"enabled": False, "window_seconds": 60, "max_runup_15m_pct": 40, "profiles": {}})
    cfg.setdefault("gmgn", {"rps": 2, "cycle_seconds": 5, "hot_max": 6, "warm_per_cycle": 4, "warm_pool": 40,
                            "warm_min_market_cap_usd": 20000, "risk_max_age_minutes": 10,
                            "rank_every_seconds": 10, "rank_limit": 100})
    cfg["gmgn"]["api_key"] = os.environ.get("GMGN_API_KEY", "").strip()
    return cfg
