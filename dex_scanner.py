"""
DEX price scanner — fetches token prices from decentralized exchanges
via DexScreener and Jupiter APIs, then compares with CEX prices
to find CEX↔DEX arbitrage opportunities.
"""
import asyncio
import time
import logging
import aiohttp

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════════
#  Configuration
# ═══════════════════════════════════════════════════════════════════

DEXSCREENER_BASE = "https://api.dexscreener.com/latest/dex"
JUPITER_PRICE_URL = "https://api.jup.ag/price/v2"

PRICE_CACHE_TTL = 30       # seconds
MIN_LIQUIDITY_USD = 5000   # skip pools with less liquidity
SCAN_INTERVAL = 120        # seconds between full DEX scans (stay under API limits)

# ─── Rate limiting ────────────────────────────────────────────────
# DexScreener: 300 req/min — we use max ~35 per cycle (50 symbols, batch calls)
# Jupiter free: 60 req/60s — we use 1 batch call per cycle
DEXSCREENER_REQ_DELAY = 1.5   # seconds between DexScreener requests
DEXSCREENER_MAX_CONCURRENT = 4
JUPITER_BATCH_SIZE = 100       # max tokens per Jupiter batch call

# Map chain IDs from DexScreener to our network names
CHAIN_TO_NETWORK = {
    "ethereum": "ERC20",
    "bsc": "BEP20",
    "polygon": "MATIC",
    "arbitrum": "ARB",
    "optimism": "OP",
    "avalanche": "AVAXC",
    "solana": "SOL",
    "tron": "TRC20",
    "base": "BASE",
    "ton": "TON",
}

# Well-known stablecoins (quote tokens on DEX)
STABLECOINS = {"USDT", "USDC", "BUSD", "DAI", "TUSD", "USDD", "FDUSD"}


# ═══════════════════════════════════════════════════════════════════
#  DexScreener API Client
# ═══════════════════════════════════════════════════════════════════

class DexScreenerClient:
    """HTTP client for DexScreener API (free, no key required)."""

    def __init__(self):
        self._session = None
        self._semaphore = asyncio.Semaphore(DEXSCREENER_MAX_CONCURRENT)

    async def _get_session(self):
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=15)
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    async def search_token(self, query):
        """Search for a token by name/symbol. Returns list of pairs."""
        async with self._semaphore:
            try:
                session = await self._get_session()
                url = f"{DEXSCREENER_BASE}/search?q={query}"
                async with session.get(url) as resp:
                    if resp.status == 429:
                        logger.warning("DexScreener rate limited, backing off")
                        await asyncio.sleep(5)
                        return []
                    if resp.status != 200:
                        logger.warning(f"DexScreener search returned {resp.status} for '{query}'")
                        return []
                    data = await resp.json()
                    return data.get("pairs", [])
            except Exception as e:
                logger.warning(f"DexScreener search error for '{query}': {e}")
                return []

    async def get_token_by_address(self, chain, address):
        """Get pairs for a specific token address on a chain."""
        async with self._semaphore:
            try:
                session = await self._get_session()
                url = f"{DEXSCREENER_BASE}/tokens/{address}"
                async with session.get(url) as resp:
                    if resp.status == 429:
                        await asyncio.sleep(5)
                        return []
                    if resp.status != 200:
                        return []
                    data = await resp.json()
                    pairs = data.get("pairs", [])
                    return [p for p in pairs if p.get("chainId") == chain]
            except Exception as e:
                logger.warning(f"DexScreener token lookup error: {e}")
                return []

    async def get_pairs_batch(self, addresses):
        """Batch lookup: up to 30 token addresses at once."""
        if not addresses:
            return []
        async with self._semaphore:
            try:
                session = await self._get_session()
                addr_str = ",".join(addresses[:30])
                url = f"{DEXSCREENER_BASE}/tokens/{addr_str}"
                async with session.get(url) as resp:
                    if resp.status == 429:
                        logger.warning("DexScreener rate limited on batch, backing off")
                        await asyncio.sleep(5)
                        return []
                    if resp.status != 200:
                        return []
                    data = await resp.json()
                    return data.get("pairs", [])
            except Exception as e:
                logger.warning(f"DexScreener batch lookup error: {e}")
                return []


# ═══════════════════════════════════════════════════════════════════
#  Jupiter Price Client (Solana)
# ═══════════════════════════════════════════════════════════════════

class JupiterClient:
    """HTTP client for Jupiter Price API (Solana tokens)."""

    def __init__(self):
        self._session = None

    async def _get_session(self):
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    async def get_price(self, mint_address):
        """Get price for a Solana token by mint address."""
        try:
            session = await self._get_session()
            url = f"{JUPITER_PRICE_URL}?ids={mint_address}"
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                token_data = data.get("data", {}).get(mint_address)
                if token_data:
                    return {
                        'price': float(token_data.get('price', 0)),
                        'source': 'jupiter',
                        'chain': 'solana',
                    }
                return None
        except Exception as e:
            logger.warning(f"Jupiter price error for {mint_address}: {e}")
            return None

    async def get_prices_batch(self, mint_addresses):
        """Batch price lookup for multiple Solana tokens."""
        if not mint_addresses:
            return {}
        try:
            session = await self._get_session()
            ids_str = ",".join(mint_addresses[:100])
            url = f"{JUPITER_PRICE_URL}?ids={ids_str}"
            async with session.get(url) as resp:
                if resp.status != 200:
                    return {}
                data = await resp.json()
                results = {}
                for mint, token_data in data.get("data", {}).items():
                    if token_data and token_data.get('price'):
                        results[mint] = {
                            'price': float(token_data['price']),
                            'source': 'jupiter',
                            'chain': 'solana',
                        }
                return results
        except Exception as e:
            logger.warning(f"Jupiter batch price error: {e}")
            return {}


# ═══════════════════════════════════════════════════════════════════
#  Token Address Extractor
# ═══════════════════════════════════════════════════════════════════

def extract_contract_addresses(exchanges_dict):
    """
    Extract token contract addresses from CEX fetch_currencies() data.
    Returns {symbol: {chain: address}} mapping.
    """
    from exchange import _get_cached_currencies, normalize_network_name, NETWORK_MAP

    address_map = {}  # {symbol: {network: address}}

    for ex_name, exchange in exchanges_dict.items():
        try:
            currencies = _get_cached_currencies(exchange)
            if not currencies:
                continue

            for currency_code, currency_data in currencies.items():
                networks = currency_data.get('networks', {})
                for net_id, net_data in networks.items():
                    # ccxt stores contract address in 'id' or 'address' field
                    address = net_data.get('address') or net_data.get('id')
                    if not address or len(address) < 20:
                        continue
                    # Skip if it's just a network name, not an address
                    if not address.startswith('0x') and not (len(address) > 30):
                        continue

                    normalized = normalize_network_name(net_id)
                    if not normalized:
                        normalized = net_id

                    symbol = f"{currency_code}/USDT"
                    if symbol not in address_map:
                        address_map[symbol] = {}
                    address_map[symbol][normalized] = address

        except Exception as e:
            logger.warning(f"Error extracting addresses from {ex_name}: {e}")

    return address_map


# ═══════════════════════════════════════════════════════════════════
#  DEX Price Provider (cache + lookup)
# ═══════════════════════════════════════════════════════════════════

class DexPriceProvider:
    """Manages DEX price fetching and caching."""

    def __init__(self):
        self._dexscreener = DexScreenerClient()
        self._jupiter = JupiterClient()
        self._price_cache = {}  # {symbol: {chain: {price, liquidity, dex, pool_url, ts}}}
        self._address_map = {}  # {symbol: {network: address}} — from CEX data
        self._jupiter_cache = {}  # {mint_address: {price, source, chain}} — batch-populated

    def set_address_map(self, address_map):
        """Set the token address mapping extracted from CEX data."""
        self._address_map = address_map

    async def close(self):
        await self._dexscreener.close()
        await self._jupiter.close()

    def _cache_valid(self, symbol, chain):
        """Check if cached price is still fresh."""
        entry = self._price_cache.get(symbol, {}).get(chain)
        if entry and (time.time() - entry['ts']) < PRICE_CACHE_TTL:
            return True
        return False

    def get_cached_price(self, symbol, chain=None):
        """Get cached DEX price. Returns best available if chain is None."""
        cached = self._price_cache.get(symbol, {})
        if not cached:
            return None

        if chain:
            entry = cached.get(chain)
            if entry and (time.time() - entry['ts']) < PRICE_CACHE_TTL:
                return entry
            return None

        # Return entry with highest liquidity
        best = None
        for ch, entry in cached.items():
            if (time.time() - entry['ts']) >= PRICE_CACHE_TTL:
                continue
            if best is None or entry.get('liquidity', 0) > best.get('liquidity', 0):
                best = entry
        return best

    async def fetch_dex_price(self, symbol):
        """
        Fetch DEX prices for a symbol using contract addresses from CEX data.
        Returns list of {chain, dex, price, liquidity, pool_url}.
        """
        results = []
        base = symbol.split('/')[0]

        # DexScreener requires at least 2-char query
        if len(base) < 2:
            return results

        addresses = self._address_map.get(symbol, {})

        if not addresses:
            # Fallback: search by symbol name on DexScreener
            pairs = await self._dexscreener.search_token(base)
            results = self._parse_dexscreener_pairs(symbol, pairs)
            self._update_cache(symbol, results)
            return results

        # Use contract addresses for precise lookup
        all_addresses = list(addresses.values())
        pairs = await self._dexscreener.get_pairs_batch(all_addresses)
        results = self._parse_dexscreener_pairs(symbol, pairs)

        # Jupiter prices are fetched in batch during _run_scan(), not per-symbol
        # Check if we have a cached Jupiter price
        sol_address = addresses.get('SOL')
        if sol_address:
            cached_jup = self._jupiter_cache.get(sol_address)
            if cached_jup and cached_jup['price'] > 0:
                results.append({
                    'chain': 'solana',
                    'network': 'SOL',
                    'dex': 'Jupiter',
                    'price': cached_jup['price'],
                    'liquidity': 0,
                    'pool_url': f"https://jup.ag/swap/USDC-{sol_address}",
                })

        self._update_cache(symbol, results)
        return results

    def _parse_dexscreener_pairs(self, symbol, pairs):
        """Parse DexScreener pairs response into standardized format."""
        results = []
        if not pairs:
            return results

        for pair in pairs:
            try:
                # Only consider pairs with stablecoin as quote
                quote_symbol = (pair.get('quoteToken', {}).get('symbol', '') or '').upper()
                if quote_symbol not in STABLECOINS:
                    continue

                price = float(pair.get('priceUsd', 0) or 0)
                if price <= 0:
                    continue

                liquidity = float(pair.get('liquidity', {}).get('usd', 0) or 0)
                if liquidity < MIN_LIQUIDITY_USD:
                    continue

                chain_id = pair.get('chainId', '')
                network = CHAIN_TO_NETWORK.get(chain_id, chain_id.upper())

                # Extract pool and contract addresses
                pool_address = pair.get('pairAddress', '')
                base_token = pair.get('baseToken', {})
                contract_address = base_token.get('address', '')

                results.append({
                    'chain': chain_id,
                    'network': network,
                    'dex': pair.get('dexId', 'unknown'),
                    'price': price,
                    'liquidity': liquidity,
                    'pool_url': pair.get('url', ''),
                    'pool_address': pool_address,
                    'contract_address': contract_address,
                    'volume_24h': float(pair.get('volume', {}).get('h24', 0) or 0),
                    'price_change_24h': float(pair.get('priceChange', {}).get('h24', 0) or 0),
                })
            except (ValueError, TypeError, KeyError) as e:
                continue

        # Sort by liquidity (highest first)
        results.sort(key=lambda x: x.get('liquidity', 0), reverse=True)
        return results

    def _update_cache(self, symbol, results):
        """Update price cache with new results."""
        if symbol not in self._price_cache:
            self._price_cache[symbol] = {}
        for r in results:
            chain = r.get('chain', 'unknown')
            self._price_cache[symbol][chain] = {**r, 'ts': time.time()}

    def get_all_cached_prices(self):
        """Get all cached DEX prices (for /dexspreads command)."""
        now = time.time()
        result = {}
        for symbol, chains in self._price_cache.items():
            for chain, entry in chains.items():
                if (now - entry['ts']) < PRICE_CACHE_TTL:
                    if symbol not in result:
                        result[symbol] = []
                    result[symbol].append(entry)
        return result


# ═══════════════════════════════════════════════════════════════════
#  CEX↔DEX Spread Finder
# ═══════════════════════════════════════════════════════════════════

DEX_SWAP_FEE = 0.003  # 0.3% typical AMM fee

# Spreads above this % are almost certainly different tokens with the same
# ticker symbol on CEX vs DEX (e.g. "MDT" on Binance ≠ "MDT" on Solana DEX).
MAX_REASONABLE_SPREAD = 50  # percent

# Max DEX alerts per scan cycle (avoid Telegram flood)
MAX_ALERTS_PER_CYCLE = 3


def find_cex_dex_spreads(symbol, cex_best_bid, cex_best_ask, dex_prices,
                         withdraw_fee_usdt=0, gas_cost_usdt=0):
    """
    Compare CEX and DEX prices to find arbitrage opportunities.

    Returns list of spread dicts or empty list.
    """
    spreads = []

    if not dex_prices:
        return spreads

    for dex_entry in dex_prices:
        dex_price = dex_entry.get('price', 0)
        if dex_price <= 0:
            continue

        dex_effective_buy = dex_price * (1 + DEX_SWAP_FEE)   # price to buy on DEX
        dex_effective_sell = dex_price * (1 - DEX_SWAP_FEE)   # price to sell on DEX

        # Strategy 1: Buy on CEX, sell on DEX
        #   Buy at cex_best_ask, withdraw, sell on DEX
        if cex_best_ask and dex_effective_sell > 0:
            cex_ask_price = cex_best_ask.get('price', 0)
            if cex_ask_price > 0:
                gross_pct = ((dex_effective_sell - cex_ask_price) / cex_ask_price) * 100
                total_cost_pct = ((withdraw_fee_usdt + gas_cost_usdt) / max(cex_ask_price, 0.0001)) * 100
                net_pct = gross_pct - total_cost_pct

                if net_pct > 0 and net_pct < MAX_REASONABLE_SPREAD:
                    spreads.append({
                        'direction': 'cex_to_dex',
                        'buy_venue': cex_best_ask.get('exchange_name', 'CEX'),
                        'sell_venue': f"DEX ({dex_entry.get('dex', '?')})",
                        'buy_price': cex_ask_price,
                        'sell_price': dex_effective_sell,
                        'dex_raw_price': dex_price,
                        'gross_percent': gross_pct,
                        'net_percent': net_pct,
                        'chain': dex_entry.get('chain', ''),
                        'network': dex_entry.get('network', ''),
                        'dex_name': dex_entry.get('dex', ''),
                        'dex_liquidity': dex_entry.get('liquidity', 0),
                        'volume_24h': dex_entry.get('volume_24h', 0),
                        'pool_url': dex_entry.get('pool_url', ''),
                        'pool_address': dex_entry.get('pool_address', ''),
                        'contract_address': dex_entry.get('contract_address', ''),
                    })

        # Strategy 2: Buy on DEX, deposit to CEX, sell on CEX
        #   Buy on DEX, bridge/deposit, sell at cex_best_bid
        if cex_best_bid:
            cex_bid_price = cex_best_bid.get('price', 0)
            if cex_bid_price > 0 and dex_effective_buy > 0:
                gross_pct = ((cex_bid_price - dex_effective_buy) / dex_effective_buy) * 100
                total_cost_pct = ((gas_cost_usdt) / max(dex_effective_buy, 0.0001)) * 100
                net_pct = gross_pct - total_cost_pct

                if net_pct > 0 and net_pct < MAX_REASONABLE_SPREAD:
                    spreads.append({
                        'direction': 'dex_to_cex',
                        'buy_venue': f"DEX ({dex_entry.get('dex', '?')})",
                        'sell_venue': cex_best_bid.get('exchange_name', 'CEX'),
                        'buy_price': dex_effective_buy,
                        'sell_price': cex_bid_price,
                        'dex_raw_price': dex_price,
                        'gross_percent': gross_pct,
                        'net_percent': net_pct,
                        'chain': dex_entry.get('chain', ''),
                        'network': dex_entry.get('network', ''),
                        'dex_name': dex_entry.get('dex', ''),
                        'dex_liquidity': dex_entry.get('liquidity', 0),
                        'volume_24h': dex_entry.get('volume_24h', 0),
                        'pool_url': dex_entry.get('pool_url', ''),
                        'pool_address': dex_entry.get('pool_address', ''),
                        'contract_address': dex_entry.get('contract_address', ''),
                    })

    # Sort by net percentage
    spreads.sort(key=lambda x: x['net_percent'], reverse=True)
    return spreads


def _fmt_num(value):
    """Format large numbers as K/M for readability."""
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if value >= 1_000:
        return f"{value / 1_000:.1f}K"
    return f"{value:.0f}"


def format_dex_spread_message(symbol, spread, dep_status=None, with_status=None):
    """Format a CEX↔DEX spread for Telegram — rich format with links."""
    base = symbol.split('/')[0]
    base_upper = base.upper()
    chain = spread.get('chain', '')
    network = spread.get('network', '')
    net_pct = spread.get('net_percent', 0)
    contract = spread.get('contract_address', '')
    pool_addr = spread.get('pool_address', '')
    dex_name = spread.get('dex_name', '?')
    cex_name = ''
    direction = spread.get('direction', '')

    # Determine CEX name
    if direction == 'cex_to_dex':
        cex_name = spread.get('buy_venue', 'CEX')
        cex_price = spread.get('buy_price', 0)
    else:
        cex_name = spread.get('sell_venue', 'CEX')
        cex_price = spread.get('sell_price', 0)

    dex_price = spread.get('dex_raw_price', 0)
    liq = spread.get('dex_liquidity', 0)
    vol_24h = spread.get('volume_24h', 0)

    # === Header ===
    header = f"<b>{base_upper}USDT ({network}): {net_pct:.2f}%</b>"

    # === Scanner links ===
    links = []
    if spread.get('pool_url'):
        links.append(f'<a href="{spread["pool_url"]}">Dexscreener</a>')
    if contract:
        links.append(f'<a href="https://gmgn.ai/sol/token/{contract}">GMGN</a>')
        links.append(f'<a href="https://gopluslabs.io/token-security/{chain}/{contract}">GoPlus</a>')
        links.append(f'<a href="https://www.coingecko.com/en/coins/{base.lower()}">Gecko</a>')
    links_line = " | ".join(links) if links else ""

    # === Prices ===
    price_fmt = lambda p: f"{p:.8f}".rstrip('0').rstrip('.') if p < 1 else f"{p:.4f}"
    cex_line = f"<b>{cex_name}</b>: {price_fmt(cex_price)}"
    dex_line = f"<b>DEX</b>: {price_fmt(dex_price)}"

    # === Deposit / Withdrawal status ===
    dep_text = "🔓 Ввод открыт" if dep_status else "🔒 Ввод закрыт" if dep_status is False else ""
    with_text = "🔓 Вывод открыт" if with_status else "🔒 Вывод закрыт" if with_status is False else ""
    status_lines = "\n".join(filter(None, [dep_text, with_text]))

    # === Liquidity & Volume ===
    stats = f"Liquidity: {_fmt_num(liq)}"
    if vol_24h:
        stats += f"\nDEX volume 24H: {_fmt_num(vol_24h)}"

    # === Pool & Contract ===
    addr_lines = ""
    if pool_addr:
        addr_lines += f"\n<b>Pool:</b> <code>{pool_addr}</code>"
    if contract:
        addr_lines += f"\n<b>Contract:</b> <code>{contract}</code>"

    # === Assemble ===
    parts = [
        header,
        links_line,
        f"{cex_line}\n{dex_line}",
        status_lines,
        stats + addr_lines,
    ]
    return "\n".join(filter(None, parts))


# ═══════════════════════════════════════════════════════════════════
#  Background DEX Scanner
# ═══════════════════════════════════════════════════════════════════

class DexScanner:
    """Background task that periodically scans DEX prices and compares with CEX."""

    def __init__(self):
        self.price_provider = DexPriceProvider()
        self._task = None
        self._running = False
        self._exchanges = {}
        self._active_spreads = []  # current CEX↔DEX arbitrage opportunities
        self._alert_callback = None  # async callback(spread_list) for push notifications
        self._seen_spread_keys = set()  # track already-alerted spreads to avoid duplicates

    def set_exchanges(self, exchanges_dict):
        """Set CEX exchange instances (address extraction happens lazily)."""
        self._exchanges = exchanges_dict
        self._addresses_loaded = False

    def set_alert_callback(self, callback):
        """Set async callback for push alerts: callback(spread_dict)."""
        self._alert_callback = callback

    def start(self):
        """Start the background scanner."""
        self._running = True
        self._task = asyncio.create_task(self._scan_loop())
        logger.info("DexScanner started.")

    async def stop(self):
        """Stop the scanner."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self.price_provider.close()
        logger.info("DexScanner stopped.")

    async def _scan_loop(self):
        """Main loop — periodically scans DEX prices for known symbols."""
        # Wait a bit for CEX markets to load first
        await asyncio.sleep(10)

        while self._running:
            try:
                await self._run_scan()
            except Exception as e:
                logger.error(f"DEX scan error: {e}")
            await asyncio.sleep(SCAN_INTERVAL)

    async def _run_scan(self):
        """Run one full scan cycle."""
        from exchange import fetch_orderbooks_parallel
        import json

        # Try to extract contract addresses once (optimization, not required)
        if not self._addresses_loaded:
            try:
                address_map = await asyncio.to_thread(
                    extract_contract_addresses, self._exchanges
                )
                if address_map:
                    self.price_provider.set_address_map(address_map)
                    logger.info(f"DEX scanner: loaded {len(address_map)} contract addresses")
                else:
                    logger.debug("DEX scanner: no contract addresses found, using symbol search")
            except Exception as e:
                logger.debug(f"DEX scanner: address extraction failed: {e}")
            self._addresses_loaded = True  # don't retry every cycle

        # Always get symbols from filtered_coin_info.json
        try:
            with open('filtered_coin_info.json', 'r') as f:
                coin_info = json.load(f)
            symbols = list(coin_info.keys())[:50]
        except FileNotFoundError:
            logger.warning("DEX scanner: filtered_coin_info.json not found, skipping cycle")
            return

        if not symbols:
            return

        # Pre-fetch Jupiter (Solana) prices in ONE batch call if we have addresses
        address_map = self.price_provider._address_map
        sol_mints = []
        for symbol in symbols:
            sol_addr = address_map.get(symbol, {}).get('SOL')
            if sol_addr:
                sol_mints.append(sol_addr)
        if sol_mints:
            jupiter_prices = await self.price_provider._jupiter.get_prices_batch(
                sol_mints[:JUPITER_BATCH_SIZE]
            )
            self.price_provider._jupiter_cache = jupiter_prices
            logger.debug(f"Jupiter batch: got {len(jupiter_prices)} prices")

        new_spreads = []
        for symbol in symbols:
            try:
                # Fetch DEX price
                dex_prices = await self.price_provider.fetch_dex_price(symbol)
                if not dex_prices:
                    continue

                # Fetch CEX prices for comparison
                available_cex = [
                    name for name, ex in self._exchanges.items()
                    if symbol in getattr(ex, 'markets', {})
                ]
                if not available_cex:
                    continue

                best_bid, best_ask = await fetch_orderbooks_parallel(
                    self._exchanges, symbol, available_cex
                )
                if not best_bid or not best_ask:
                    continue

                # Find spreads
                spreads = find_cex_dex_spreads(
                    symbol, best_bid, best_ask, dex_prices
                )
                for s in spreads:
                    s['symbol'] = symbol
                new_spreads.extend(spreads)

                # Rate-limiting delay between symbols
                await asyncio.sleep(DEXSCREENER_REQ_DELAY)

            except Exception as e:
                logger.debug(f"DEX scan error for {symbol}: {e}")

        self._active_spreads = sorted(
            new_spreads, key=lambda x: x['net_percent'], reverse=True
        )[:20]

        # Fire alerts for NEW spreads — individually, max 3 per cycle with delay
        if self._alert_callback and new_spreads:
            sent_count = 0
            for spread in new_spreads:
                if sent_count >= MAX_ALERTS_PER_CYCLE:
                    break
                key = f"{spread.get('symbol')}:{spread['direction']}:{spread.get('dex_name')}"
                if key not in self._seen_spread_keys:
                    self._seen_spread_keys.add(key)
                    try:
                        await self._alert_callback(spread)
                        sent_count += 1
                        await asyncio.sleep(2)  # respect Telegram rate limit
                    except Exception as e:
                        logger.warning(f"DEX alert callback error: {e}")

            # Prune old keys (keep max 200 to avoid memory leak)
            if len(self._seen_spread_keys) > 200:
                self._seen_spread_keys = set(list(self._seen_spread_keys)[-100:])

    def get_active_spreads(self):
        """Get current active CEX↔DEX spreads."""
        return list(self._active_spreads)

    async def check_single_symbol(self, symbol):
        """On-demand check for /dex command."""
        dex_prices = await self.price_provider.fetch_dex_price(symbol)
        return dex_prices


# Global singleton
dex_scanner = DexScanner()
