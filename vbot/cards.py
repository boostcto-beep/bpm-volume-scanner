"""Telegram message layouts (HTML), Phanes-style trees: the call card, the 🚀 milestone reply,
the /best leaderboard and the /alerts scoreboard. Pure functions on plain dicts: easy to test.

Buttons are rows of (label, target): a target starting with "cb:" is a callback (handled by the bot),
anything else is a URL."""
import html
import time
from datetime import datetime, timedelta, timezone

LEVELS = {1: ("🟡", "VOLUME WAKE"), 2: ("🟢", "VOLUME CONFIRMED"), 3: ("🔥", "VOLUME ACCELERATION")}
PLATFORMS = {"pumpswap": "PumpSwap", "raydium": "Raydium", "meteora": "Meteora", "orca": "Orca",
             "fluxbeam": "FluxBeam", "launchlab": "LaunchLab"}
WINDOWS = {"1d": ("1D", 86400), "1w": ("1W", 7 * 86400), "1m": ("1M", 30 * 86400), "all": ("All", None)}
REFERRAL: tuple[str, str] | None = None      # (label, url) of the trading-bot button, set from the config
TZ = timezone(timedelta(hours=0))             # time shown in the free channel, set from the config
FOOTER = ""                                   # line under the free channel posts (e.g. where to get every alert)


def configure(referral: dict | None, utc_offset_hours: float, footer: str = ""):
    global REFERRAL, TZ, FOOTER
    REFERRAL = (referral["label"], referral["url"]) if referral and referral.get("url") else None
    TZ = timezone(timedelta(hours=utc_offset_hours))
    FOOTER = footer or ""


def local(ts: float, fmt: str = "%H:%M") -> str:
    return datetime.fromtimestamp(ts, TZ).strftime(fmt)


def trade_buttons(info: dict) -> list[tuple[str, str]]:
    row = [("📊 DexScreener", dex_url(info))]
    return row + [REFERRAL] if REFERRAL else row


def esc(s) -> str:
    return html.escape(str(s if s is not None else ""))


def usd(v) -> str:
    if v is None:
        return "–"
    v = float(v)
    if abs(v) >= 1e6:
        return f"${v / 1e6:.2f}M"
    if abs(v) >= 1e3:
        return f"${v / 1e3:.1f}K"
    return f"${v:.0f}"


def dur(seconds) -> str:
    """39m · 5h12m · 4d"""
    m = int(max(0, seconds) // 60)
    if m < 60:
        return f"{m}m"
    if m < 24 * 60:
        return f"{m // 60}h{m % 60:02d}m" if m % 60 else f"{m // 60}h"
    return f"{m // 1440}d"


def pct(v, signed=True) -> str:
    return "–" if v is None else (f"{v * 100:+.0f}%" if signed else f"{v * 100:.0f}%")


def mult(x) -> str:
    return f"{x:.1f}x" if x < 100 else f"{x:.0f}x"


def names(info: dict) -> tuple[str, str]:
    sym = (info.get("symbol") or "?").lstrip("$")
    return info.get("name") or sym, sym


def title(info: dict) -> str:
    """<b>Name</b> ($TICKER), or just <b>$TICKER</b> when both are the same."""
    name, sym = names(info)
    if name.strip().lower().lstrip("$") == sym.lower():
        return f"<b>${esc(sym)}</b>"
    return f"<b>{esc(name)}</b> (${esc(sym)})"


def dex_url(info: dict) -> str:
    return info.get("url") or f"https://dexscreener.com/solana/{info['mint']}"


# ---------------------------------------------------------------------------------------------- the call
def live_line(live: dict | None) -> str:
    """Progress since the 🟡 call, under the CA. Refreshed by the 🔄 button."""
    if not live:
        return "📈 Since call: <b>+0%</b> · tap 🔄 Refresh to follow it"
    return (f"📈 Since call: <b>{live['now_pct']:+.0f}%</b> now · best <b>{live['best_pct']:+.0f}%</b> "
            f"({mult(1 + live['best_pct'] / 100)})\n"
            f"└ {usd(live['call_mcap'])} → {usd(live['now_mcap'])} · called {dur(live['ago_s'])} ago"
            f" · updated {time.strftime('%H:%M:%S', time.localtime(live.get('updated', time.time())))}")


def call_card(info: dict, level: int, m: dict, alert_id: int, live: dict | None = None):
    icon, level_name = LEVELS[level]
    fast = {"gmgn 1m": " · ⚡ fast call", "onchain 60s": " · ⚡ on-chain"}.get(m.get("trigger"), "")
    platform = PLATFORMS.get(info.get("dex_id") or "", info.get("dex_id") or "DEX")
    w = m.get("w") or [None]
    mu = m.get("mult") or [None]
    buyers = m.get("buyers15")
    lines = [f"{icon} <b>{level_name}</b>{fast}",
             title(info),
             f"└ {esc(platform)} · ⏱ {dur((m.get('age_h') or 0) * 3600)} old",
             ""]
    if m.get("dev_fresh"):   # review 28/10: 16 of 17 rugs had a dev wallet with <= 40 transactions
        lines += [f"⚠️ <b>Fresh dev wallet</b> ({m.get('dev_txs')} txs before this alert) · higher rug risk", ""]
    lines += [
             "📊 <b>Stats</b>",
             f"├ MC  <b>{usd(m.get('mcap'))}</b>",
             f"├ Liq  {usd(m.get('liq'))}",
             f"├ Corrected  −{m.get('correction_pct', 0):.0f}% (ATH {usd(m.get('ath_mcap'))})",
             f"├ Now  +{m.get('bounce_pct', 0):.0f}% from the low",
             f"├ Vol 5m  {usd(w[0])} ({mu[0]}x normal)",
             f"├ Vol 15m  {usd(m.get('vol15'))} ({m.get('mult15')}x)",
             f"├ Vol 1h  {usd(m.get('vol60'))} ({m.get('mult60')}x)",
             f"├ Buys / Sells  {m.get('buys5', '–')} / {m.get('sells5', '–')}",
             f"└ Unique buyers 15m  {buyers if buyers is not None else '–'}",
             "",
             "🔒 <b>Security</b>"]
    ok = lambda bad: "–" if bad is None else ("❌" if bad else "✅")  # noqa: E731
    top10 = m.get("top10")
    lines.append(f"├ Mint {ok(m.get('mint_auth'))} · Freeze {ok(m.get('freeze_auth'))}")
    lines.append(f"├ Top 10  {f'{top10:.0f}%' if top10 is not None else '–'}")
    if m.get("dev_txs") is not None:
        txs = f"{m['dev_txs']}+" if m["dev_txs"] >= 100 else str(m["dev_txs"])
        lines.append(f"├ Dev wallet  {'⚠️ fresh' if m.get('dev_fresh') else '✅ active'} ({txs} txs)")
    r = m.get("risk") or {}
    if r and not r.get("unknown"):
        dev = "sold ✅" if r.get("dev_sold") and not r.get("dev_hold") else pct(r.get("dev_hold"), signed=False)
        lines += [f"├ Dev hold  {dev}",
                  f"├ Bundlers  {pct(r.get('bundlers'), signed=False)}",
                  f"├ Snipers  {pct(r.get('snipers_hold'), signed=False)}",
                  f"├ Insiders  {pct(r.get('rats'), signed=False)}",
                  f"├ Fresh  {pct(r.get('fresh'), signed=False)}",
                  f"├ Bots  {pct(r.get('bots'), signed=False)}",
                  f"└ Smart wallets  {r.get('smart_wallets') or 0}"]
    else:
        lines.append("└ Dev / bundlers / snipers: ⚠️ GMGN unavailable, check with Phanes")
    lines += ["", f"<code>{esc(info['mint'])}</code>", live_line(live)]
    buttons = [[("🔄 Refresh", f"cb:rf:{alert_id}"), ("📊 DexScreener", dex_url(info))]]
    if REFERRAL:
        buttons.append([REFERRAL])
    return "\n".join(lines), buttons


# ---------------------------------------------------------------------------------------------- 🚨 exit warning
def exit_card(info: dict, drop_pct: float, call_mcap, now_mcap, x: float, seconds: float):
    """Reply to a call when its liquidity collapses (possible coordinated dump / rug)."""
    lines = [f"🚨 <b>EXIT WARNING</b> · {title(info)}",
             f"├ Liquidity <b>−{drop_pct:.0f}%</b> in 5 min · possible coordinated dump",
             f"└ {usd(call_mcap)} at the alert → <b>{usd(now_mcap)}</b> now ({mult(x)}, {dur(seconds)})",
             "",
             f"<code>{esc(info['mint'])}</code>"]
    return "\n".join(lines), [trade_buttons(info)]


# ---------------------------------------------------------------------------------------------- 🚀 milestone
def milestone_card(info: dict, call_mcap, now_mcap, x: float, seconds: float):
    icon = "💎" if x >= 10 else "🔥" if x >= 5 else "🚀"
    lines = [f"{icon} {title(info)} <b>[{mult(x)}]</b>",
             f"├ Buys Per Minute 🟡 alert · <b>{(x - 1) * 100:+.0f}%</b>",
             f"└ {usd(call_mcap)} → <b>{usd(now_mcap)}</b> ({dur(seconds)})",
             "",
             f"<code>{esc(info['mint'])}</code>"]
    return "\n".join(lines), [trade_buttons(info)]


# ---------------------------------------------------------------------------------------------- free channel
def _footer(sep: str = "\n\n") -> str:
    return sep + FOOTER if FOOTER else ""


def free_call_card(text: str) -> str:
    """The free call of the day: the full call card, framed."""
    return f"🎁 <b>FREE CALL OF THE DAY</b>\n\n{text}" + _footer("\n\n━━━━━━━━\n")


def locked_card(mcap, ts: float, reveal_multiple: float) -> str:
    """A premium call shown in the free channel without the token."""
    return (f"🔒 <b>PREMIUM CALL</b> · {local(ts)}\n"
            f"├ Market cap  <b>{usd(mcap)}</b>\n"
            f"├ Signal  🟡 Volume wake\n"
            f"└ Unlocks here at <b>x{reveal_multiple:g}</b>" + _footer())


def reveal_card(info: dict, call_mcap, now_mcap, x: float, seconds: float):
    """Reply to the locked message once the call reached the reveal multiple."""
    lines = [f"🔓 <b>UNLOCKED · {mult(x)}</b>",
             f"{title(info)} · called at <b>{usd(call_mcap)}</b> → now <b>{usd(now_mcap)}</b> in {dur(seconds)}",
             "",
             f"<code>{esc(info['mint'])}</code>"] + (["", FOOTER] if FOOTER else [])
    return "\n".join(lines), [trade_buttons(info)]


# ---------------------------------------------------------------------------------------------- leaderboards
def _grade(gain: float) -> str:
    return "💎" if gain >= 400 else "🚀" if gain >= 50 else "✅" if gain >= 20 else "➖" if gain >= 2 else "❌"


def _rows(rows: list[dict], numbered: bool) -> str:
    out = []
    for i, r in enumerate(rows, 1):
        badge = {2: " 🟢", 3: " 🔥"}.get(r.get("top_level") or 1, "")
        rank = f"{i:>2}. " if numbered else ""
        out.append(f"{rank}{_grade(r['gain'])} {r['sym'][:9]:<9} {r['gain']:+6.0f}%  "
                   f"{usd(r['mcap'])} → {usd(r['best_mcap'])}{badge}")
    return esc("\n".join(out))


def _tier(x: float) -> str:
    return "🌙" if x >= 10 else "🚀" if x >= 5 else "🔥" if x >= 2 else "✅" if x >= 1.2 else "➖"


def best_card(rows: list[dict], window: str, since: float):
    """/best, Phanes-style: stats of every call of the window + the top 10 (by best price since the call).
    rows: all calls of the window, best first. since: start of the counted calls (current criteria)."""
    label = WINDOWS[window][0]
    period = {"1d": "1d", "1w": "1w", "1m": "1mo"}.get(window) or f"All (since {time.strftime('%d/%m', time.localtime(since))})"
    head = f"🛰 <b>Buys Per Minute — Best Calls · {label}</b>\n\n"
    buttons = [[(("• " if w == window else "") + WINDOWS[w][0], f"cb:best:{w}") for w in WINDOWS]]
    if not rows:
        return head + f"No call in this period yet ({esc(period)}).", buttons
    return head + _stats_and_top(rows, period), buttons


def recap_card(rows: list[dict], day: str) -> str:
    """Daily recap of the free channel: same stats and top 10 as /best 1D, every token shown."""
    head = f"🛰 <b>Buys Per Minute — Daily recap · {esc(day)}</b>\n\n"
    if not rows:
        return head + "No call in the last 24 h."
    return head + _stats_and_top(rows, "24h") + _footer("\n")


def _stats_and_top(rows: list[dict], period: str) -> str:
    xs = sorted(1 + r["gain"] / 100 for r in rows)
    n = len(xs)
    median = xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2
    hit2 = sum(x >= 2 for x in xs) * 100 / n
    hit20 = sum(x >= 1.2 for x in xs) * 100 / n
    stats = (f"📊 <b>Stats</b>\n"
             f"├ <code>Period  </code> {esc(period)}\n"
             f"├ <code>Calls   </code> <b>{n:,}</b>\n"
             f"├ <code>Hit Rate</code> <b>{hit2:.0f}%</b> ≥2x · <b>{hit20:.0f}%</b> ≥+20%\n"
             f"├ <code>Median  </code> <b>{mult(median)}</b>\n"
             f"└ <code>Return  </code> <b>{mult(sum(xs))}</b> <i>(Avg: {mult(sum(xs) / n)})</i>\n\n")
    top = []
    for i, r in enumerate(rows[:10], 1):
        x = 1 + r["gain"] / 100
        link = f"https://dexscreener.com/solana/{r['mint']}"
        name = f"<a href=\"{esc(link)}\">{esc(r['sym'][:12])}</a>"
        top.append(f"{i} {_tier(x)} {name} » {usd(r['mcap'])} → {usd(r['best_mcap'])} <b>[{mult(x)}]</b>")
    return stats + "<blockquote>" + "\n".join(top) + "</blockquote>"


def scoreboard_card(rows: list[dict]) -> str:
    """/alerts: the last calls, ranked by best price since the call."""
    if not rows:
        return "No call yet."
    rows = sorted(rows, key=lambda r: -r["gain"])
    hits = sum(1 for r in rows if r["gain"] >= 20)
    top = rows[0]
    return (f"🏆 <b>Buys Per Minute — last {len(rows)} calls</b>\n"
            f"{hits}/{len(rows)} hit +20% · best: <b>${esc(top['sym'])} {top['gain']:+.0f}%</b>\n\n"
            f"<pre>{_rows(rows, numbered=False)}</pre>\n"
            f"💎 ≥ +400% · 🚀 ≥ +50% · ✅ ≥ +20% · ➖ under +20% · ❌ no move\n"
            f"Best price since the call · 🟢 confirmed · 🔥 acceleration")
