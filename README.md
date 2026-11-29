# Buys Per Minute Volume Scanner

An open-source Solana memecoin scanner that watches new pairs and sends a Telegram alert when real buying volume comes back on a token that has already corrected.

Most scanners call a token while it is still pumping. This one waits for the dump and the quiet phase, then alerts when buyers return with real money. Safety filters run first: holder concentration, dev share, bundlers, snipers, wash trading, volume bots and mint or freeze authority.

> **Alerts only.** The bot never holds a private key, never connects a wallet and never trades.
> Nothing here is financial advice. Memecoins are extremely risky, and most go to zero.

---

## What it does

```
discover new pairs ─► track price / volume ─► wait for a correction + calm phase
        ─► volume wakes up (minute or 5-min, optionally on-chain) ─► safety filters ─► Telegram alert
        ─► follow-ups, milestones, leaderboard, PNL cards
```

- **New pairs only.** Pools under 24 h old are followed: Pump.fun migrations, PumpSwap, Raydium, Meteora and others.
- **The gate.**
  - The token must have dropped a configurable share from its high.
  - It must then have gone quiet.
  - It needs a minimum market cap and liquidity.
- **The call (🟡 Wake).** Volume jumps well above the token's own normal level, buyers lead, and the price is not already far above its low. It fires once per token.
- **Follow-ups.** 🟢 **Confirmed** when volume holds for 15 min, 🔥 **Acceleration** when it holds for 30-60 min with new highs, 🚀 **milestones** when the price multiplies after the call.
- **Three triggers.** Use whichever data you have:

  | Trigger | Needs | What it reads |
  |---|---|---|
  | 5-min volume | nothing | DexScreener, the fallback |
  | 1-min volume | a GMGN key | real last-minute buy/sell volume |
  | On-chain flow | a Helius key | net SOL bought, block by block, straight from PumpSwap pools |

- **Anti-rug.**
  - A fake-distribution filter.
  - A fresh dev-wallet warning on the card.
  - An exit warning when liquidity drops sharply after a call.
  - Guards against glitched DexScreener prices: double confirmation and an on-chain price check.
- **Scoring.** Every alert is scored. `/best` shows the hit rate and the top calls for 1D, 1W, 1M and All, and `/ppnl <ticker>` renders a PNL card.
- **Local dashboard.** A live list of tokens and alerts with charts, at `http://127.0.0.1:8200`.
- **Optional channel modes.** A full-alerts group, a free channel (one free call a day, the rest locked until x2, plus a daily recap) and a JSON leaderboard file for a website.

## Quick start

Requirements: **Python 3.12+** and a Telegram bot token from [@BotFather](https://t.me/BotFather).

```bash
git clone https://github.com/boostcto-beep/buys-per-minute-volume-scanner.git
cd buys-per-minute-volume-scanner
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS / Linux: source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env                 # then put your Telegram token (and optional keys) in .env
cp config.example.yaml config.yaml   # optional: your own thresholds (otherwise the example is used)

python run.py --open
```

Then in Telegram:

1. Open your bot and send `/start`. You become the owner, and alerts come to this chat.
2. To post in a group: add the bot as admin, type `/here` in the group or topic you want, and `/private` to switch back.
3. Leave it running. The bot needs about **1 hour** of data on a token before it can tell whether its volume is unusual. Tokens found late get their past candles from GeckoTerminal.

### Telegram commands

| Command | Who | What |
|---|---|---|
| `/best` | everyone | hit rate and top 10 calls, with 1D / 1W / 1M / All buttons |
| `/alerts` | everyone | last calls ranked by best move since the alert |
| `/ppnl <ticker>` | everyone | PNL card image of a call |
| `/status`, `/use` | everyone | bot status and how it works |
| `/here`, `/private` | owner | post alerts in this group or topic, or back in private |
| `/level 1\|2\|3`, `/pause`, `/resume` | owner | alert level and pause |

## Keys and data sources

All of these have a free tier. None is required except Telegram.

| Source | Key | Used for |
|---|---|---|
| [PumpPortal](https://pumpportal.fun) websocket | none | Pump.fun migrations |
| [DexScreener](https://docs.dexscreener.com) API | none | price, volume, buys/sells, market cap |
| [GeckoTerminal](https://www.geckoterminal.com/dex-api) API | none | new pools, past candles, unique buyers |
| [Helius](https://www.helius.dev) | `HELIUS_API_KEY` | authorities, holders, dev wallet, real-time pool stream |
| [GMGN OpenAPI](https://gmgn.ai) | `GMGN_API_KEY` | 1-minute volume trigger and holder risk |

Without Helius, the public Solana RPC is used: slower, and without the on-chain stream. Without GMGN, the bot runs on DexScreener only.

## Configuration

Every threshold is in `config.example.yaml`, with a comment on each line. Copy it to `config.yaml`, which git ignores, and tune it.

The example values are a **starting point, not a tuned strategy**. The best way to tune them:

1. Run the bot for a few days. Every alert is stored and scored after 15 min, 1 h and 4 h, and tracked for 7 days.
2. Enable the on-chain `stream` and the `shadow` profiles. They record the calls the on-chain trigger *would* make without sending them, so you can compare them with the real calls in the database.
3. Change one thing at a time, then move `alerts.stats_since` forward so `/best` only counts calls made with the new rules.

## Running 24/7

A small Linux VPS (1-2 vCPU, 2-4 GB RAM) is enough. Run it as a systemd service under its own unprivileged user, and keep the dashboard on `127.0.0.1`: use an SSH tunnel to view it, never expose it publicly. The database grows with time: `database.keep_days` prunes raw samples, while alerts are kept.

## Project layout

```
run.py              start the bot + dashboard
vbot/engine.py      main loop: discovery, polling, triggers, alerts, follow-ups, leaderboards
vbot/detector.py    the detection rules (gate, wake / confirmed / acceleration, filters)
vbot/sources.py     DexScreener, GeckoTerminal, PumpPortal, Solana RPC clients
vbot/stream.py      real-time PumpSwap pool stream (Helius websockets)
vbot/gmgn.py        GMGN OpenAPI client (rate-limited)
vbot/telegram.py    Telegram bot (long polling, commands, buttons)
vbot/cards.py       alert, leaderboard and channel message formats
vbot/pnl.py         PNL card images
vbot/db.py          SQLite storage
web/                local dashboard (no build step)
tests/              detector tests on synthetic charts
```

## Tests

```bash
pip install pytest
python -m pytest -q
```

## Security

- Secrets live only in `.env`, which is git-ignored. Never paste a key in an issue or a pull request.
- The bot needs **no wallet and no private key**. Any fork that asks for a seed phrase is a scam.
- If you find a security problem, see [SECURITY.md](SECURITY.md).

## Contributing

Issues and pull requests are welcome: new data sources, better filters, more chains, translations. Please keep pull requests small and run the tests first.

## Credits

Built by [@memeholdr](https://x.com/memeholdr). Free and open source, for the trenches.

## License

[MIT](LICENSE). Third-party assets: Montserrat font (SIL Open Font License, `assets/pnl/fonts/LICENSE-Montserrat.txt`) and TradingView Lightweight Charts™ (Apache 2.0, `web/vendor/`).

## Disclaimer

This software is provided for research and educational purposes. It shows market data and statistics about past alerts. It does not predict prices, it does not guarantee results, and past alerts say nothing about future ones. You are fully responsible for your own trades. Peak multiples measure the highest price reached after an alert, not realized profits.
