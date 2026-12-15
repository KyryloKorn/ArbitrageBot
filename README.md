# ArbitrageBot – cross-exchange crypto arbitrage alerts for Telegram

An asynchronous Telegram bot that scans spot markets on several exchanges, finds price spreads that remain profitable **after trading fees and withdrawal fees**, checks whether deposits/withdrawals are actually open, scores the risk of each opportunity and sends alerts to subscribed users. It also compares CEX prices with DEX prices.

**Stack:** Python · asyncio · aiogram 3 · ccxt / ccxt.pro (WebSockets) · aiohttp · PostgreSQL (asyncpg, psycopg2)

> The bot only reports opportunities. It does not trade and is not financial advice.

## Features

- **CEX ↔ CEX arbitrage** across Binance, Bybit, Bitget, BingX, MEXC and Gate.io.
  - Live L2 order books through WebSockets (ccxt.pro) with REST fallback and per-exchange rate limiting.
  - The required volume is calculated from the order book depth; taker fees and the cheapest withdrawal network fee are subtracted to get the **net spread** in USDT and %.
  - Deposit / withdrawal availability per network is checked; transfer time is estimated by network.
- **CEX ↔ DEX arbitrage** using DexScreener and Jupiter prices, with liquidity and price-impact filters and a swap-fee model.
- **Risk analysis**: every opportunity gets warnings such as low liquidity, new listing, wide order-book spread, short-lived spread, exchange problems, congested network, unverified token.
- **Monitoring**: exchange health checks (API latency, global deposit / withdrawal status) and EVM gas / congestion checks via public RPC endpoints.
- **Spread history**: when a spread disappears it is stored with its lifetime, so the bot can show statistics and average lifetime per symbol.
- **Per-user settings** (stored in PostgreSQL with an in-memory TTL cache): minimum / maximum volume, minimum spread %, enabled exchanges, watchlist, risk warnings on/off.

## Telegram commands

| Command | Description |
|---------|-------------|
| `/start` | List of current spreads with pagination and refresh |
| `/percent`, `/volume` | Set minimum spread % and min / max trade volume |
| `/exchanges` | Choose which exchanges you receive alerts for |
| `/watchlist`, `/watch <symbol>` | Manage your watchlist |
| `/subscribe`, `/unsubscribe` | Turn alerts on / off |
| `/stats`, `/history` | Spread statistics and recent history |
| `/status`, `/networks` | Exchange health and network congestion |
| `/dexspreads`, `/dex <symbol>` | CEX ↔ DEX spreads |
| `/update` | Admin only: rebuild the list of coins available on several exchanges |

## Architecture

```
bot.py               Telegram handlers (aiogram), scanning loop, alert delivery
exchange.py          ccxt clients, WebSocket order-book manager, volume / fee / network calculations
dex_scanner.py       DexScreener and Jupiter clients, CEX<->DEX spread detection
risk_analyzer.py     risk flags and score for every opportunity
exchange_monitor.py  exchange API health and deposit / withdrawal status checks
network_monitor.py   EVM gas price / congestion monitoring
user_settings.py     per-user settings, exchange filters, watchlist (asyncpg + TTL cache)
database.py          spreads, history and subscribers storage
config.py            settings loaded from .env
schema.sql           core tables
```

Scanning runs in parallel batches (`asyncio.gather`); blocking database calls are executed with `asyncio.to_thread` so the event loop is not blocked.

## Getting started

Requires Python 3.11+ and PostgreSQL.

```bash
git clone https://github.com/KyryloKorn/ArbitrageBot.git
cd ArbitrageBot
python -m venv venv
venv\Scripts\activate          # Linux/macOS: source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env           # Windows: copy .env.example .env
# edit .env: BOT_TOKEN, ADMIN_USER_ID, DB_* values

createdb arbitragebot
psql -d arbitragebot -f schema.sql

python bot.py
```

On the first start send `/update` to the bot from the admin account: it builds `filtered_coin_info.json` with the coins that are listed on at least two exchanges. After that the scanner starts producing alerts.

## Configuration

| Variable | Description |
|----------|-------------|
| `BOT_TOKEN` | Telegram bot token from @BotFather |
| `ADMIN_USER_ID` | Telegram ID of the administrator |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | PostgreSQL connection |
| `DATABASE_URL` | Optional full connection string for asyncpg (built from the `DB_*` values by default) |

## Possible improvements

- Move the remaining synchronous `psycopg2` code to `asyncpg` and use a single connection pool.
- Split `bot.py` into handler modules and add automated tests for the spread calculations.
- Translate the bot messages (currently Russian) into English.
