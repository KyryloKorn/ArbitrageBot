-- Core tables of the bot.
--
-- Other tables (subscribers, spread_history, user_settings, user_exchanges,
-- user_watchlist) are created automatically on startup.
-- This file was reconstructed from the SQL used in database.py and bot.py;
-- column order matters because the code reads rows by index.

CREATE TABLE IF NOT EXISTS spreads (
    symbol            TEXT,              -- e.g. 'BTC/USDT'
    best_sell         TEXT,              -- exchange to buy on (lowest ask)
    best_buy          TEXT,              -- exchange to sell on (highest bid)
    life_time         DOUBLE PRECISION,  -- unix timestamp when the spread was first seen
    fee_coin          DOUBLE PRECISION,  -- withdrawal fee, in coins
    fee               DOUBLE PRECISION,  -- withdrawal fee, in USDT
    network           TEXT,              -- transfer network, e.g. 'TRC20'
    fee_ask           DOUBLE PRECISION,
    ask_coins         DOUBLE PRECISION,
    ask_amount        DOUBLE PRECISION,
    ask_orders_num    INTEGER,
    ask_avg_price     DOUBLE PRECISION,
    fee_bid           DOUBLE PRECISION,
    bid_coins         DOUBLE PRECISION,
    bid_amount        DOUBLE PRECISION,
    bid_orders_num    INTEGER,
    bid_avg_price     DOUBLE PRECISION,
    dep_status        TEXT,              -- deposit availability
    with_status       TEXT,              -- withdrawal availability
    spread            DOUBLE PRECISION,  -- net spread in USDT
    add_with_percent  TEXT               -- extra withdrawal fee, e.g. '0%'
);

CREATE INDEX IF NOT EXISTS idx_spreads_symbol ON spreads (symbol);

-- Symbols excluded from scanning.
CREATE TABLE IF NOT EXISTS black_list (
    symbol       TEXT,
    add_percent  TEXT
);
