"""
Per-user settings, exchange filters, and watchlist management.
All data is stored in PostgreSQL and cached in-memory with TTL.
"""
import time
import logging

logger = logging.getLogger(__name__)

# ─── In-memory cache ───────────────────────────────────────────────
_settings_cache = {}        # {user_id: {'data': dict, 'ts': float}}
_exchanges_cache = {}       # {user_id: {'data': list, 'ts': float}}
_watchlist_cache = {}       # {user_id: {'data': list, 'ts': float}}
CACHE_TTL = 60              # seconds

DEFAULTS = {
    'min_volume': 50,
    'max_volume': 600,
    'min_spread_percent': 0.5,
    'language': 'ru',
    'show_risk_warnings': True,
}

ALL_EXCHANGES = ['binance', 'bybit', 'bitget', 'bingx', 'mexc', 'gate']


# ═══════════════════════════════════════════════════════════════════
#  Table creation
# ═══════════════════════════════════════════════════════════════════

async def ensure_user_tables(pool):
    """Create all user-related tables if they don't exist."""
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS user_settings (
                user_id         BIGINT PRIMARY KEY,
                min_volume      INTEGER     DEFAULT 50,
                max_volume      INTEGER     DEFAULT 600,
                min_spread_percent FLOAT    DEFAULT 0.5,
                language        VARCHAR(5)  DEFAULT 'ru',
                show_risk_warnings BOOLEAN  DEFAULT TRUE,
                created_at      TIMESTAMP   DEFAULT NOW(),
                updated_at      TIMESTAMP   DEFAULT NOW()
            );
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS user_exchanges (
                user_id         BIGINT      NOT NULL,
                exchange_name   VARCHAR(20) NOT NULL,
                PRIMARY KEY (user_id, exchange_name)
            );
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS user_watchlist (
                user_id     BIGINT      NOT NULL,
                symbol      VARCHAR(30) NOT NULL,
                added_at    TIMESTAMP   DEFAULT NOW(),
                PRIMARY KEY (user_id, symbol)
            );
        """)
    logger.info("User tables ensured.")


# ═══════════════════════════════════════════════════════════════════
#  User Settings
# ═══════════════════════════════════════════════════════════════════

async def get_user_settings(pool, user_id):
    """Get settings for a user. Returns defaults if no row exists."""
    cached = _settings_cache.get(user_id)
    if cached and (time.time() - cached['ts']) < CACHE_TTL:
        return cached['data']

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM user_settings WHERE user_id = $1;", user_id
        )

    if row is None:
        # Create default row
        await _ensure_user_row(pool, user_id)
        settings = dict(DEFAULTS)
    else:
        settings = {
            'min_volume': row['min_volume'],
            'max_volume': row['max_volume'],
            'min_spread_percent': row['min_spread_percent'],
            'language': row['language'],
            'show_risk_warnings': row['show_risk_warnings'],
        }

    _settings_cache[user_id] = {'data': settings, 'ts': time.time()}
    return settings


async def _ensure_user_row(pool, user_id):
    """Insert default settings row if it doesn't exist."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO user_settings (user_id)
               VALUES ($1) ON CONFLICT (user_id) DO NOTHING;""",
            user_id
        )


async def update_user_setting(pool, user_id, key, value):
    """Update a single setting for a user."""
    allowed = {'min_volume', 'max_volume', 'min_spread_percent',
               'language', 'show_risk_warnings'}
    if key not in allowed:
        raise ValueError(f"Unknown setting: {key}")

    await _ensure_user_row(pool, user_id)
    async with pool.acquire() as conn:
        await conn.execute(
            f"UPDATE user_settings SET {key} = $1, updated_at = NOW() WHERE user_id = $2;",
            value, user_id
        )
    # Invalidate cache
    _settings_cache.pop(user_id, None)


# ═══════════════════════════════════════════════════════════════════
#  Custom Exchange Filters
# ═══════════════════════════════════════════════════════════════════

async def get_user_exchanges(pool, user_id):
    """Get list of exchanges the user has enabled. Defaults to all."""
    cached = _exchanges_cache.get(user_id)
    if cached and (time.time() - cached['ts']) < CACHE_TTL:
        return cached['data']

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT exchange_name FROM user_exchanges WHERE user_id = $1;",
            user_id
        )

    if not rows:
        # No rows = use all exchanges (default)
        exchanges = list(ALL_EXCHANGES)
    else:
        exchanges = [r['exchange_name'] for r in rows]

    _exchanges_cache[user_id] = {'data': exchanges, 'ts': time.time()}
    return exchanges


async def set_user_exchanges(pool, user_id, exchanges):
    """Replace user's exchange list entirely."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM user_exchanges WHERE user_id = $1;", user_id
            )
            for ex in exchanges:
                await conn.execute(
                    "INSERT INTO user_exchanges (user_id, exchange_name) VALUES ($1, $2);",
                    user_id, ex
                )
    _exchanges_cache.pop(user_id, None)


async def toggle_user_exchange(pool, user_id, exchange_name):
    """Toggle an exchange on/off. Returns new state (True=enabled)."""
    current = await get_user_exchanges(pool, user_id)

    # If user has no custom rows yet, initialize with all exchanges
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM user_exchanges WHERE user_id = $1;", user_id
        )

    if count == 0:
        # First toggle — populate all exchanges, then remove the toggled one
        new_list = [ex for ex in ALL_EXCHANGES if ex != exchange_name]
        await set_user_exchanges(pool, user_id, new_list)
        return False  # now disabled

    if exchange_name in current:
        # Remove it
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM user_exchanges WHERE user_id = $1 AND exchange_name = $2;",
                user_id, exchange_name
            )
        _exchanges_cache.pop(user_id, None)
        return False
    else:
        # Add it
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO user_exchanges (user_id, exchange_name) VALUES ($1, $2) ON CONFLICT DO NOTHING;",
                user_id, exchange_name
            )
        _exchanges_cache.pop(user_id, None)
        return True


# ═══════════════════════════════════════════════════════════════════
#  Custom Coin Watchlist
# ═══════════════════════════════════════════════════════════════════

async def get_user_watchlist(pool, user_id):
    """Get user's watchlist symbols."""
    cached = _watchlist_cache.get(user_id)
    if cached and (time.time() - cached['ts']) < CACHE_TTL:
        return cached['data']

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT symbol FROM user_watchlist WHERE user_id = $1 ORDER BY added_at;",
            user_id
        )

    symbols = [r['symbol'] for r in rows]
    _watchlist_cache[user_id] = {'data': symbols, 'ts': time.time()}
    return symbols


async def add_to_watchlist(pool, user_id, symbol):
    """Add a coin to watchlist. Returns True if added, False if already there."""
    async with pool.acquire() as conn:
        result = await conn.execute(
            "INSERT INTO user_watchlist (user_id, symbol) VALUES ($1, $2) ON CONFLICT DO NOTHING;",
            user_id, symbol
        )
    _watchlist_cache.pop(user_id, None)
    return 'INSERT' in result


async def remove_from_watchlist(pool, user_id, symbol):
    """Remove a coin from watchlist."""
    async with pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM user_watchlist WHERE user_id = $1 AND symbol = $2;",
            user_id, symbol
        )
    _watchlist_cache.pop(user_id, None)


async def is_in_watchlist(pool, user_id, symbol):
    """Check if a symbol is in user's watchlist."""
    wl = await get_user_watchlist(pool, user_id)
    return symbol in wl
