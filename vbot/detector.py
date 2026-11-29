"""Volume-spike detector (pure logic, no network: easy to test).

The question it answers, every 30 s, for one token:
  "After a correction of 50 % or more, is the volume waking up — and is it LASTING?"

Vocabulary
  window    rolling 5-minute volume in USD (DexScreener volume.m5, or a past
            GeckoTerminal 5-minute candle)
  ref_ts    moment the spike started: everything BEFORE it is the "before"
            (all-time high, correction low, normal volume)
  baseline  normal volume = median of the 12 windows of the hour before ref_ts

Levels (a level never comes from a single candle)
  1 Wake          the CALL: rolling 5-min volume >= 3x normal on 2 polls in a row (~20-40 s),
                  price not already +100 % above its correction low (anti-top)
  2 Confirmed     follow-up of a call: 15 min >= 2.5x normal, buyers in front, price holding
  3 Acceleration  follow-up of a call: every window of the last 30 min >= 2x, last hour >= 4x, new highs
  A new episode can only start with a Wake call (Confirmed / Acceleration alone come too late).
"""
from dataclasses import dataclass, field
from statistics import median

W = 300  # one window = 5 minutes

LEVEL_NAMES = {0: "", 1: "Wake", 2: "Confirmed", 3: "Acceleration"}


@dataclass
class Sample:
    ts: float
    price: float
    mcap: float | None
    liq: float | None
    vol_m5: float | None
    buys_m5: int = 0
    sells_m5: int = 0


@dataclass
class Series:
    samples: list[Sample] = field(default_factory=list)   # our own polls, oldest first
    hist: list[tuple] = field(default_factory=list)       # GeckoTerminal 5-min candles (start, o, h, l, c, v)
    pair_created_at: float | None = None
    stats: dict | None = None                             # GeckoTerminal unique buyers / sellers
    safety: dict | None = None                            # mint / freeze authority, top 10
    gm: list[dict] = field(default_factory=list)          # GMGN reads (last-minute volume, risk), oldest first
    gm_live: bool = False                                 # GMGN key set and answering (set by the engine)


def _nearest(samples: list[Sample], t: float, tol: float) -> Sample | None:
    """Sample closest to t (binary search), None if farther than tol seconds."""
    lo, hi = 0, len(samples)
    while lo < hi:
        mid = (lo + hi) // 2
        if samples[mid].ts < t:
            lo = mid + 1
        else:
            hi = mid
    best = None
    for i in (lo - 1, lo):
        if 0 <= i < len(samples) and abs(samples[i].ts - t) <= tol:
            if best is None or abs(samples[i].ts - t) < abs(best.ts - t):
                best = samples[i]
    return best


def window_at(s: Series, t: float) -> float | None:
    """Volume (USD) of the 5 minutes ending at t."""
    smp = _nearest(s.samples, t, 75)
    if smp is not None and smp.vol_m5 is not None:
        return smp.vol_m5
    if s.hist:
        best = min(s.hist, key=lambda c: abs(c[0] + W - t))
        if abs(best[0] + W - t) <= 150:
            return best[5]
        if s.hist[0][0] + W <= t <= s.hist[-1][0] + W:
            return 0.0   # GeckoTerminal skips 5-min candles without any trade
    return None


def price_points(s: Series) -> list[tuple[float, float, float]]:
    """(ts, high, low) from past candles and our samples, oldest first."""
    pts = [(c[0], c[2], c[3]) for c in s.hist]
    first_own = s.samples[0].ts if s.samples else float("inf")
    pts = [p for p in pts if p[0] + W <= first_own]       # our samples win where they exist
    pts += [(x.ts, x.price, x.price) for x in s.samples]
    return pts


def default_ref(cfg: dict, now: float) -> float:
    """Spike start when no episode is open: one 5-min window ago."""
    return now - W


def _pct(a: float, b: float) -> float:
    return (a / b - 1) * 100 if b else 0.0


def fake_distribution(safety: dict | None, buys5, f: dict) -> bool:
    """Rug pattern: the supply is spread over hundreds of wallets of one team (the top 10 looks tiny) while
    bots spam buys. Both thresholds come from the config (filters.fake_dist_*)."""
    top10 = (safety or {}).get("top10_pct")
    return (top10 is not None and top10 < f.get("fake_dist_max_top10_pct", 0)
            and (buys5 or 0) > f.get("fake_dist_min_buys_5m", float("inf")))


def evaluate(s: Series, now: float, cfg: dict, ref_ts: float | None = None) -> dict:
    """Returns {"level", "gate", "reason", "filtered", "m": metrics}.
    `ref_ts` = start of the current spike episode (None: no episode yet -> only a Wake call)."""
    d = cfg["detector"]
    out = {"level": 0, "gate": False, "reason": "", "filtered": None, "m": {}}
    m = out["m"]
    if not s.samples:
        out["reason"] = "no data"
        return out
    last = s.samples[-1]
    new_call = ref_ts is None
    ref = ref_ts if ref_ts is not None else default_ref(cfg, now)
    m.update(price=last.price, mcap=last.mcap, liq=last.liq,
             age_h=round((now - s.pair_created_at) / 3600, 2) if s.pair_created_at else None)

    # --- 1. The "before": all-time high, then the correction low --------------------------
    pts = price_points(s)
    before = [p for p in pts if p[0] < ref]
    if len(before) < 3:
        out["reason"] = "not enough history"
        return out
    ath_ts, ath, _ = max(before, key=lambda p: p[1])
    after_ath = [p for p in before if p[0] >= ath_ts]
    low = min(p[2] for p in after_ath)
    correction = (1 - low / ath) * 100 if ath else 0
    spike_high = max([p[1] for p in pts if p[0] >= ref] or [last.price])
    m.update(ath=ath, ath_mcap=(last.mcap * ath / last.price) if last.mcap and last.price else None,
             low=low, correction_pct=round(correction, 1),
             bounce_pct=round(_pct(last.price, low), 1), spike_high=spike_high,
             minutes_since_ath=round((ref - ath_ts) / 60))

    # --- 2. Normal volume before the spike -------------------------------------------------
    base_windows = [window_at(s, ref - k * W) for k in range(12)]
    known = [v for v in base_windows if v is not None]
    peak_window = max([c[5] for c in s.hist] + [x.vol_m5 or 0 for x in s.samples] or [0])
    baseline_raw = median(known) if known else None
    baseline = max(baseline_raw or 0, d["min_baseline_usd"])
    m.update(baseline=round(baseline), baseline_raw=round(baseline_raw) if baseline_raw is not None else None,
             peak_window=round(peak_window))

    # --- 3. The spike: last windows, newest first -------------------------------------------
    win = [window_at(s, now - k * W) for k in range(12)]
    w = [v or 0 for v in win]
    m.update(w=[round(v) for v in w[:6]],
             mult=[round(v / baseline, 1) for v in w[:6]],
             vol15=round(sum(w[:3])), mult15=round(sum(w[:3]) / (3 * baseline), 1),
             vol60=round(sum(w)), mult60=round(sum(w) / (12 * baseline), 1))
    txns5 = (last.buys_m5 or 0) + (last.sells_m5 or 0)
    m.update(buys5=last.buys_m5, sells5=last.sells_m5, txns5=txns5,
             avg_trade=round(w[0] / txns5) if txns5 else None)
    if s.stats:
        m.update(buyers15=s.stats.get("buyers_m15"), sellers15=s.stats.get("sellers_m15"),
                 buyers_h1=s.stats.get("buyers_h1"))
    if s.safety:
        m.update(mint_auth=s.safety.get("mint_authority"), freeze_auth=s.safety.get("freeze_authority"),
                 top10=s.safety.get("top10_pct"))

    # --- 4. Gate: is this token even eligible? ---------------------------------------------
    gate = [
        (correction >= d["min_correction_pct"], f"correction {correction:.0f}% < {d['min_correction_pct']}%"),
        ((ref - ath_ts) / 60 >= d["min_minutes_since_ath"], "all-time high too recent"),
        (len(known) >= d["min_baseline_windows"], "not enough volume history"),
        (peak_window > 0 and (baseline_raw or 0) <= d["quiet_max_ratio"] * peak_window,
         "no calm phase before (volume never cooled down)"),
    ]
    for ok, why in gate:
        if not ok:
            out["reason"] = why
            return out
    out["gate"] = True

    # --- 5. Levels ----------------------------------------------------------------------------
    wk, cf, ac = d["wake"], d["confirmed"], d["acceleration"]
    bounce = _pct(last.price, low)
    fade = -_pct(last.price, spike_high)
    n = wk["consecutive_polls"]
    lastn = s.samples[-n:]
    in_row = (len(lastn) == n and all((x.vol_m5 or 0) >= wk["mult"] * baseline for x in lastn)
              and all(b.ts - a.ts <= wk["max_poll_gap_seconds"] for a, b in zip(lastn, lastn[1:])))
    dex_wake = (in_row
                and w[0] >= wk["min_volume_5m_usd"]
                and txns5 >= wk["min_txns_5m"]
                and (last.buys_m5 or 0) > (last.sells_m5 or 0))
    # Fast path: GMGN's real last-minute volume, 2 fresh reads in a row (never a single read).
    fresh = [g for g in s.gm if now - g["ts"] <= 30][-2:]
    minute = baseline / 5
    if s.gm:
        g0 = s.gm[-1]
        trades1m = g0["buys_1m"] + g0["sells_1m"]
        m.update(vol1m=round(g0["vol_1m"]), mult1m=round(g0["vol_1m"] / minute, 1),
                 buy1m=round(g0["buy_vol_1m"]), sell1m=round(g0["sell_vol_1m"]),
                 # only a fresh read describes the current trades
                 avg_trade_1m=round(g0["vol_1m"] / trades1m, 1) if trades1m and now - g0["ts"] <= 60 else None)
    gm_wake = (len(fresh) == 2 and fresh[1]["ts"] - fresh[0]["ts"] >= 4
               and all(g["vol_1m"] >= wk["minute_mult"] * minute
                       and g["vol_1m"] >= wk["minute_min_volume_usd"]
                       and g["buy_vol_1m"] >= wk["minute_buy_ratio"] * g["sell_vol_1m"]
                       and g["buys_1m"] >= wk["minute_min_buys"] for g in fresh))
    if s.gm_live and wk.get("dex_trigger_only_without_gmgn"):
        dex_wake = False      # GMGN sees the minute: the slower DexScreener trigger is only a fallback
    level1 = (dex_wake or gm_wake) and bounce >= wk["min_bounce_pct"]
    m["trigger"] = "gmgn 1m" if gm_wake and not dex_wake else "dex 5m" if dex_wake else None
    buyers_ok = True
    if s.stats and s.stats.get("buyers_m15") is not None:
        buyers_ok = (s.stats["buyers_m15"] >= cf["min_unique_buyers_15m"]
                     and s.stats["buyers_m15"] >= (s.stats.get("sellers_m15") or 0))
    level2 = (sum(w[:3]) >= cf["mult"] * 3 * baseline
              and sum(1 for v in w[:3] if v >= 2 * baseline) >= cf["min_windows_over_2x"]
              and all(v >= 1.5 * baseline for v in w[:3])     # 15 full minutes, not 10
              and bounce >= cf["min_bounce_pct"]
              and fade <= cf["max_fade_pct"]
              and buyers_ok)
    level3 = (all(v >= 2 * baseline for v in w[:ac["sustained_windows"]])
              and sum(w) >= ac["hour_mult"] * 12 * baseline
              and bounce >= ac["min_bounce_pct"]
              and fade <= ac["near_high_pct"]
              and buyers_ok)
    if new_call:
        level = 1 if level1 else 0
    else:
        level = 3 if level3 else 2 if level2 else 1 if level1 else 0
    if not level:
        if m.get("mult1m", 0) >= wk["minute_mult"]:
            out["reason"] = f"last minute {m['mult1m']}x a normal minute, waiting for a 2nd read"
        elif w[0] >= wk["mult"] * baseline:
            out["reason"] = f"{w[0] / baseline:.1f}x volume, waiting for a 2nd poll / buys > sells"
        else:
            out["reason"] = "waiting for volume" if w[0] < 2 * baseline else f"volume rising ({w[0] / baseline:.1f}x)"
        return out

    # --- 6. Filters: market cap, liquidity, whale, wash trading, authorities -----------------
    f = d["filters"]
    risk = s.gm[-1] if s.gm else None
    recent = [x.price for x in s.samples if x.ts >= now - 2 * W]
    move = _pct(max(recent), min(recent)) if recent else 0
    checks = [
        ((last.mcap or 0) >= d["min_market_cap_usd"], f"market cap ${(last.mcap or 0) / 1000:.0f}k < ${d['min_market_cap_usd'] / 1000:.0f}k"),
        ((last.liq or 0) >= d["min_liquidity_usd"], f"liquidity ${(last.liq or 0) / 1000:.1f}k too low"),
        (not new_call or bounce <= wk["max_bounce_pct"],
         f"anti-top: already +{bounce:.0f}% from the low (max +{wk['max_bounce_pct']}%)"),
        (not (s.safety and (s.safety.get("top10_pct") or 0) > f["max_top10_pct"]),
         f"top 10 holders {(s.safety or {}).get('top10_pct')}% > {f['max_top10_pct']}%"),
        (not (risk and (risk.get("dev_hold") or 0) * 100 > f["max_dev_hold_pct"]),
         f"dev holds {(risk or {}).get('dev_hold', 0) * 100:.1f}% > {f['max_dev_hold_pct']}%"),
        (not (risk and (risk.get("bundlers") or 0) * 100 > f["max_bundler_pct"]),
         f"bundlers {((risk or {}).get('bundlers') or 0) * 100:.0f}% > {f['max_bundler_pct']}%"),
        (not (risk and (risk.get("snipers_hold") or 0) * 100 > f["max_sniper_hold_pct"]),
         f"snipers hold {((risk or {}).get('snipers_hold') or 0) * 100:.1f}% > {f['max_sniper_hold_pct']}%"),
        (m["avg_trade"] is None or m["avg_trade"] <= f["max_avg_trade_usd"],
         f"one whale: average trade ${m['avg_trade']}"),
        (all(v is None or v >= f["min_avg_trade_usd"] for v in (m["avg_trade"], m.get("avg_trade_1m"))),
         f"volume bots: average trade ${min(v for v in (m['avg_trade'], m.get('avg_trade_1m')) if v is not None)}"
         f" < ${f['min_avg_trade_usd']} (micro-buys)" if any(v is not None for v in (m["avg_trade"], m.get("avg_trade_1m"))) else ""),
        (not (w[0] >= f["wash_min_mult"] * baseline and move < f["wash_max_price_move_pct"]),
         f"wash trading: {w[0] / baseline:.0f}x volume, price moved {move:.1f}%"),
        (not fake_distribution(s.safety, last.buys_m5, f),
         f"fake distribution: top 10 holders only {(s.safety or {}).get('top10_pct')}% with {last.buys_m5} buys in 5 min"
         f" (supply spread over bot wallets)"),
        (not (s.safety and f["block_mint_authority"] and s.safety.get("mint_authority")), "mint authority active"),
        (not (s.safety and f["block_freeze_authority"] and s.safety.get("freeze_authority")), "freeze authority active"),
    ]
    for ok, why in checks:
        if not ok:
            out["filtered"] = why
            out["reason"] = f"filtered: {why}"
            out["would_be"] = level
            return out
    out["level"] = level
    out["reason"] = LEVEL_NAMES[level]
    return out
