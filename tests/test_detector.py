"""Synthetic charts (thresholds of config.example.yaml): pump -> big correction -> calm -> volume wakes up."""
from vbot.config import load_config
from vbot.detector import Sample, Series, evaluate

CFG = load_config()
T0 = 1_800_000_000


def chart(spike: list[tuple[float, float]], *, correction=0.7, calm_vol=2000.0, txns=120, buys=80, sells=40,
          mcap_at_ath=200_000.0, wash=False):
    """3 h of samples every 30 s: pump to the high (0-30 min), dump (30-90 min),
    calm (90-180 min), then `spike` = list of (vol_m5, price multiplier vs the low), one per 30 s."""
    s = Series(pair_created_at=T0)
    ath, low = 1.0, 1.0 - correction
    t = T0
    for i in range(360):
        if i < 60:
            p, v = 0.3 + 0.7 * i / 60, 60_000
        elif i < 180:
            p, v = ath - (ath - low) * (i - 60) / 120, 20_000
        else:
            p, v = low * (1 + 0.02 * ((i % 4) - 1.5) / 1.5), calm_vol
        s.samples.append(Sample(t, p, mcap_at_ath * p, 30_000, v, txns // 3, txns // 3))
        t += 30
    for v, mult in spike:
        p = low * mult if not wash else low
        s.samples.append(Sample(t, p, mcap_at_ath * p, 30_000, v, buys, sells))
        t += 30
    return s, t - 30


def test_quiet_token_no_alert():
    s, now = chart([(2000, 1.0)] * 20)
    r = evaluate(s, now, CFG)
    assert r["gate"] and r["level"] == 0


def test_one_poll_is_not_enough():
    s, now = chart([(9000, 1.3)])
    r = evaluate(s, now, CFG)
    assert r["level"] == 0, r["reason"]


def test_two_polls_in_a_row_give_the_call():
    s, now = chart([(9000, 1.3)] * 2)
    r = evaluate(s, now, CFG)
    assert r["level"] == 1, r


def test_burst_already_over_is_not_called():
    s, now = chart([(9000, 1.3)] * 2 + [(2000, 1.3)] * 2)
    r = evaluate(s, now, CFG)
    assert r["level"] == 0, r["reason"]


def test_anti_top_blocks_late_call():
    s, now = chart([(9000, 2.2)] * 2)          # already +120% from the low
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "anti-top" in r["filtered"], r


def test_no_confirmed_without_a_call():
    # 15 min of sustained volume, but no episode open: only a Wake call is possible.
    s, now = chart([(9000, 1.2)] * 10 + [(9000, 1.3)] * 10 + [(9000, 1.4)] * 10)
    r = evaluate(s, now, CFG)
    assert r["level"] == 1, r


def test_top10_over_limit_blocks():
    s, now = chart([(9000, 1.3)] * 2)
    s.safety = {"mint_authority": False, "freeze_authority": False, "top10_pct": 41.5}
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "top 10" in r["filtered"], r


def test_sustained_gives_confirmed():
    s, now = chart([(9000, 1.2)] * 10 + [(9000, 1.3)] * 10 + [(9000, 1.4)] * 10)
    r = evaluate(s, now, CFG, ref_ts=now - 15 * 60)
    assert r["level"] == 2, r


def test_long_run_gives_acceleration():
    spike = [(12000, 1.1 + 0.02 * i) for i in range(120)]   # 60 min, steady new highs
    s, now = chart(spike)
    r = evaluate(s, now, CFG, ref_ts=now - 60 * 60)
    assert r["level"] == 3, r


def test_small_correction_is_ignored():
    s, now = chart([(9000, 1.3)] * 20, correction=0.3)
    r = evaluate(s, now, CFG)
    assert not r["gate"] and "correction" in r["reason"]


def test_market_cap_floor():
    s, now = chart([(9000, 1.3)] * 20, mcap_at_ath=60_000)   # 0.3 * 1.3 * 60k = 23k, under the floor
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "market cap" in (r["filtered"] or "")


def test_whale_is_filtered():
    s, now = chart([(9000, 1.3)] * 20, buys=50, sells=20)     # 9000 / 70 = $129 avg -> ok
    assert evaluate(s, now, CFG)["level"] == 1
    s, now = chart([(60000, 1.3)] * 20, buys=25, sells=20)    # $1333 avg is still ok, raise it
    s.samples[-1].buys_m5, s.samples[-1].sells_m5 = 30, 11    # 60000 / 41 = $1463
    s.samples[-1].vol_m5 = 100000                              # $2439 avg -> whale
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "whale" in r["filtered"]


def test_wash_trading_is_filtered():
    s, now = chart([(30000, 1.0)] * 20, wash=True)
    r = evaluate(s, now, CFG)
    assert r["level"] == 0


def test_freeze_authority_blocks():
    s, now = chart([(9000, 1.3)] * 20)
    s.safety = {"mint_authority": False, "freeze_authority": True, "top10_pct": 20}
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "freeze" in r["filtered"]


def _gm(ts, vol, buy_share=0.7, buys=20):
    return {"ts": ts, "price": None, "vol_1m": vol, "buy_vol_1m": vol * buy_share,
            "sell_vol_1m": vol * (1 - buy_share), "buys_1m": buys, "sells_1m": 5}


def test_gmgn_fast_call_on_two_reads():
    # DexScreener still calm (5-min window at normal), but the last minute is 10x a normal minute.
    s, now = chart([(2000, 1.3)] * 2, buys=10, sells=5)   # calm, real trades ($133 average)
    s.gm = [_gm(now - 5, 4000), _gm(now, 4500)]
    r = evaluate(s, now, CFG)
    assert r["level"] == 1 and r["m"]["trigger"] == "gmgn 1m", r


def test_gmgn_single_read_is_not_enough():
    s, now = chart([(2000, 1.3)] * 2)
    s.gm = [_gm(now, 4500)]
    assert evaluate(s, now, CFG)["level"] == 0


def test_gmgn_sell_pressure_is_not_a_call():
    s, now = chart([(2000, 1.3)] * 2)
    s.gm = [_gm(now - 5, 4000, buy_share=0.4), _gm(now, 4500, buy_share=0.4)]
    assert evaluate(s, now, CFG)["level"] == 0


def test_gmgn_stale_reads_are_ignored():
    s, now = chart([(2000, 1.3)] * 2)
    s.gm = [_gm(now - 120, 4000), _gm(now - 100, 4500)]
    assert evaluate(s, now, CFG)["level"] == 0


def _risk(dev=0.0, bundlers=0.0, snipers=0.0):
    g = _gm(0, 0)
    g.update(dev_hold=dev, dev_sold=dev == 0, bundlers=bundlers, rats=0.0, snipers_hold=snipers,
             sniper_wallets=0, fresh=0.1, bots=0.2, smart_wallets=3)
    return g


def test_risk_under_limits_passes():
    s, now = chart([(9000, 1.3)] * 2)
    s.gm = [_risk(dev=0.03, bundlers=0.15, snipers=0.04)]
    assert evaluate(s, now, CFG)["level"] == 1


def test_dev_over_limit_blocks():
    s, now = chart([(9000, 1.3)] * 2)
    s.gm = [_risk(dev=0.06)]
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "dev holds" in r["filtered"], r


def test_bundlers_over_limit_blocks():
    s, now = chart([(9000, 1.3)] * 2)
    s.gm = [_risk(bundlers=0.35)]
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "bundlers" in r["filtered"], r


def test_snipers_over_limit_blocks():
    s, now = chart([(9000, 1.3)] * 2)
    s.gm = [_risk(snipers=0.12)]
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "snipers" in r["filtered"], r


def test_dex_trigger_is_only_a_fallback_when_gmgn_is_live():
    s, now = chart([(9000, 1.3)] * 2)            # DexScreener 5-min trigger conditions met
    s.gm_live = True                              # ... but GMGN is answering and sees nothing
    assert evaluate(s, now, CFG)["level"] == 0
    s.gm_live = False                             # GMGN down / no key: DexScreener calls again
    assert evaluate(s, now, CFG)["level"] == 1


def test_gmgn_call_still_fires_when_live():
    s, now = chart([(2000, 1.3)] * 2, buys=10, sells=5)   # calm, real trades ($133 average)
    s.gm_live = True
    s.gm = [_gm(now - 5, 4000), _gm(now, 4500)]
    r = evaluate(s, now, CFG)
    assert r["level"] == 1 and r["m"]["trigger"] == "gmgn 1m"


def test_anti_top_blocks_far_above_low():
    s, now = chart([(9000, 1.8)] * 2)            # +80 % from the low
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "anti-top" in r["filtered"]
    s, now = chart([(9000, 1.6)] * 2)            # +60 %: allowed
    assert evaluate(s, now, CFG)["level"] == 1


def test_micro_trade_volume_bots_are_blocked():
    # GMGN fast call conditions, but the minute is made of hundreds of tiny trades ($7 average)
    s, now = chart([(2000, 1.3)] * 2)
    a, b = _gm(now - 5, 4000, buys=500), _gm(now, 4500, buys=600)
    a["sells_1m"] = b["sells_1m"] = 50
    s.gm = [a, b]
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "volume bots" in r["filtered"], r


def test_dexscreener_micro_trades_blocked():
    s, now = chart([(9000, 1.3)] * 2, buys=400, sells=200)   # 9000 / 600 = $15 average
    r = evaluate(s, now, CFG)
    assert r["level"] == 0 and "volume bots" in r["filtered"], r
