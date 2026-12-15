import asyncio

import psycopg2
import asyncpg
from config import host, port, user, password, db_name, DATABASE_URL

def select_from(symbol):
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_name)
    conn.autocommit = True
    with conn.cursor() as curs:
        curs.execute(
            """SELECT * FROM spreads WHERE symbol = %s;""",
            (symbol, )
        )
        rows = curs.fetchone()
    conn.close()
    return rows

async def select_symbol_black(conn):
    query = """SELECT symbol FROM black_list;"""
    async with conn.transaction():
        result = await conn.fetch(query)
    return result

def update_spread(symbol,fee_ask, ask_coins, ask_amount,ask_orders_num, ask_avg_price, fee_bid, bid_coins, bid_amount, bid_orders_num, bid_avg_price, dep_status, with_status, spread):
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_name)
    conn.autocommit = True
    with conn.cursor() as curs:
        curs.execute(
            """UPDATE spreads SET fee_ask = %s, ask_coins = %s, ask_amount = %s, ask_orders_num = %s, ask_avg_price = %s, fee_bid = %s, bid_coins = %s, bid_amount = %s, bid_orders_num = %s, bid_avg_price =%s, dep_status = %s, with_status = %s, spread = %s WHERE symbol = %s;""",
            (fee_ask, ask_coins, ask_amount,ask_orders_num, ask_avg_price, fee_bid, bid_coins, bid_amount, bid_orders_num, bid_avg_price, dep_status, with_status, spread, symbol)
        )
    conn.close()

def get_spreads():
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_name)
    conn.autocommit = True
    with conn.cursor() as curs:
        curs.execute("""SELECT * FROM spreads;""")
        rows = curs.fetchall()
    conn.close()
    return rows

def insert_spread(symbol, best_sell, best_buy, life_time, fee_coin, fee, network, fee_ask, ask_coins, ask_amount, ask_orders_num, ask_avg_price, fee_bid, bid_coins, bid_amount, bid_orders_num, bid_avg_price, dep_status, with_status, spread, new_percent):
    connection = None
    try:
        connection = psycopg2.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=db_name
        )
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(
                """INSERT INTO spreads (symbol, best_sell, best_buy, life_time, fee_coin, fee, network, fee_ask, ask_coins, ask_amount, ask_orders_num, ask_avg_price, fee_bid, bid_coins, bid_amount, bid_orders_num, bid_avg_price, dep_status, with_status, spread, add_with_percent) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);""",
                (symbol, best_sell, best_buy, life_time, fee_coin, fee, network, fee_ask, ask_coins, ask_amount, ask_orders_num, ask_avg_price, fee_bid, bid_coins, bid_amount, bid_orders_num, bid_avg_price, dep_status, with_status, spread, new_percent)
            )
    except Exception as e:
        print(f"[INFO] ERROR! {e}")
    finally:
        if connection:
            connection.close()

def delete_spread(symbol):
    connection = None
    try:
        connection = psycopg2.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=db_name
        )
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute(
                """DELETE FROM spreads WHERE symbol = %s;""",
                (symbol, )
            )
    except Exception as e:
        print(f"[INFO] ERROR! {e}")
    finally:
        if connection:
            connection.close()

async def blacklisted_coins(symbol, add_percent):
    conn = await asyncpg.connect(DATABASE_URL)
    async with conn.transaction():
        existing_record = await conn.fetchrow(
            "SELECT * FROM black_list WHERE symbol = $1", symbol
        )
        if not existing_record:
            await conn.execute(
                """
                INSERT INTO black_list (symbol, add_percent) 
                VALUES ($1, $2)
                """,
                symbol, add_percent
            )
            print(f"{symbol} добавлен/обновлен в черном списке!")
    await conn.close()


async def ensure_subscribers_table(pool):
    """Create the subscribers table if it doesn't exist."""
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS subscribers (
                user_id BIGINT PRIMARY KEY,
                subscribed_at TIMESTAMP DEFAULT NOW()
            );
        """)

async def add_subscriber(pool, user_id):
    """Add a user to the subscribers list."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO subscribers (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING;""",
            user_id
        )

async def remove_subscriber(pool, user_id):
    """Remove a user from the subscribers list."""
    async with pool.acquire() as conn:
        await conn.execute(
            """DELETE FROM subscribers WHERE user_id = $1;""",
            user_id
        )

async def get_subscribers(pool):
    """Get all subscriber user IDs."""
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT user_id FROM subscribers;")
        return [row['user_id'] for row in rows]

async def is_subscriber(pool, user_id):
    """Check if a user is subscribed."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT user_id FROM subscribers WHERE user_id = $1;", user_id
        )
        return row is not None


# ═══════════════════════════════════════════════════════════════════
#  Spread History (Lifetime Tracking)
# ═══════════════════════════════════════════════════════════════════

async def ensure_spread_history_table(pool):
    """Create spread_history table if it doesn't exist."""
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS spread_history (
                id              SERIAL PRIMARY KEY,
                symbol          VARCHAR(30) NOT NULL,
                best_sell       VARCHAR(20),
                best_buy        VARCHAR(20),
                spread_usdt     FLOAT,
                spread_percent  FLOAT,
                network         VARCHAR(30),
                volume_usdt     FLOAT,
                started_at      DOUBLE PRECISION,
                ended_at        DOUBLE PRECISION,
                lifetime_seconds DOUBLE PRECISION
            );
        """)


async def record_spread_end(pool, symbol, ended_at):
    """When a spread disappears, move its data to spread_history."""
    import time as _time

    # Read current spread data before it's deleted
    spread_data = await asyncio.to_thread(select_from, symbol)
    if spread_data is None:
        return

    started_at = spread_data[3]  # life_time column (stored as unix timestamp)
    lifetime = ended_at - started_at
    spread_usdt = spread_data[19] if len(spread_data) > 19 else 0
    volume_usdt = spread_data[9] if len(spread_data) > 9 else 0
    spread_percent = (spread_usdt / volume_usdt * 100) if volume_usdt > 0 else 0

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO spread_history
                (symbol, best_sell, best_buy, spread_usdt, spread_percent,
                 network, volume_usdt, started_at, ended_at, lifetime_seconds)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10);
        """,
            symbol,
            spread_data[1],   # best_sell
            spread_data[2],   # best_buy
            spread_usdt,
            spread_percent,
            spread_data[6],   # network
            volume_usdt,
            started_at,
            ended_at,
            lifetime
        )


async def get_spread_stats(pool, hours=24):
    """Get spread statistics for the last N hours."""
    import time as _time
    cutoff = _time.time() - (hours * 3600)

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT
                COUNT(*)                    AS total_count,
                AVG(lifetime_seconds)       AS avg_lifetime,
                AVG(spread_percent)         AS avg_percent,
                MAX(spread_percent)         AS max_percent,
                SUM(spread_usdt)            AS total_profit
            FROM spread_history
            WHERE ended_at >= $1;
        """, cutoff)

    if row is None or row['total_count'] == 0:
        return None

    return {
        'count': row['total_count'],
        'avg_lifetime': row['avg_lifetime'] or 0,
        'avg_percent': row['avg_percent'] or 0,
        'max_percent': row['max_percent'] or 0,
        'total_profit': row['total_profit'] or 0,
    }


async def get_best_spread_symbol(pool, hours=24):
    """Get the symbol with the highest spread % in the last N hours."""
    import time as _time
    cutoff = _time.time() - (hours * 3600)

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT symbol, spread_percent
            FROM spread_history
            WHERE ended_at >= $1
            ORDER BY spread_percent DESC
            LIMIT 1;
        """, cutoff)

    if row:
        return row['symbol'], row['spread_percent']
    return None, 0


async def get_recent_history(pool, limit=10):
    """Get the most recent spread history entries."""
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT symbol, best_sell, best_buy, spread_usdt, spread_percent,
                   network, volume_usdt, lifetime_seconds, ended_at
            FROM spread_history
            ORDER BY ended_at DESC
            LIMIT $1;
        """, limit)

    return [dict(r) for r in rows]


async def get_symbol_avg_lifetime(pool, symbol):
    """Get average lifetime in seconds for a specific symbol."""
    async with pool.acquire() as conn:
        val = await conn.fetchval("""
            SELECT AVG(lifetime_seconds)
            FROM spread_history
            WHERE symbol = $1;
        """, symbol)
    return val or 0