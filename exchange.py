import ccxt
import ccxt.pro as ccxtpro
import asyncio
import json
import logging

logger = logging.getLogger(__name__)

MAX_RETRIES = 5
BASE_DELAY = 2

NETWORK_MAP = {
    "Ethereum": "ERC20",
    "ETHEREUM": "ERC20",
    "Arbitrum One(ARB)": "ARB",
    "Arbitrum": "ARB",
    "ARBITRUM": "ARB",
    "ARBEVM": "ARB",
    "Bitcoin(BTC)": "BTC",
    "BITCOIN": "BTC",
    "Bitcoin": "BTC",
    "Arbitrum One": "ARB",
    "ArbitrumOne": "ARB",
    "Algorand(ALGO)": "ALGO",
    "Ethereum(ERC20)": "ERC20",
    "ERC20": "ERC20",
    "Solana": "SOL",
    "SOLANA": "SOL",
    "Solana(SOL)": "SOL",
    "Tron(TRC20)": "TRC20",
    "Toncoin(TON)": "TON",
    "Optimism(OP)": "OP",
    "Avalanche C Chain(AVAX CCHAIN)": "AVAXC",
    "AVAX C-Chain": "AVAXC",
    "AVAX": "AVAX",
    "ETH": "ERC20",
    "NEAR Protocol(NEAR)": "NEAR",
    "Polygon": "MATIC",
    "POLYGON": "MATIC",
    "Polygon(MATIC)": "MATIC",
    "MATIC": "MATIC",
    "BSC": "BEP20",
    "KAVA": "KAVA",
    "BSC (BEP20)": "BEP20",
    "BNB Smart Chain": "BEP20",
    "BNB Smart Chain(BEP20)": "BEP20",
}

# Per-exchange concurrency limits for REST calls
EXCHANGE_RATE_LIMITS = {
    'mexc': 2,      # MEXC has very strict rate limits
    'gateio': 3,    # Gate.io is moderately strict
    'bingx': 3,
    'bybit': 5,
    'binance': 5,
    'bitget': 5,
}
exchange_semaphores = {}

# ─── Transfer Speed Estimates ──────────────────────────────────────
NETWORK_SPEED_ESTIMATES = {
    "ERC20":  {"avg_minutes": 5,   "confirmations": 12,  "label": "~5 мин"},
    "TRC20":  {"avg_minutes": 2,   "confirmations": 19,  "label": "~2 мин"},
    "BEP20":  {"avg_minutes": 1,   "confirmations": 15,  "label": "~1 мин"},
    "SOL":    {"avg_minutes": 0.5, "confirmations": 1,   "label": "~30 сек"},
    "ARB":    {"avg_minutes": 1,   "confirmations": 12,  "label": "~1 мин"},
    "MATIC":  {"avg_minutes": 2,   "confirmations": 128, "label": "~2 мин"},
    "OP":     {"avg_minutes": 1,   "confirmations": 12,  "label": "~1 мин"},
    "AVAXC":  {"avg_minutes": 1,   "confirmations": 12,  "label": "~1 мин"},
    "AVAX":   {"avg_minutes": 1,   "confirmations": 12,  "label": "~1 мин"},
    "TON":    {"avg_minutes": 1,   "confirmations": 1,   "label": "~1 мин"},
    "BTC":    {"avg_minutes": 30,  "confirmations": 2,   "label": "~30 мин"},
    "NEAR":   {"avg_minutes": 1,   "confirmations": 1,   "label": "~1 мин"},
    "ALGO":   {"avg_minutes": 1,   "confirmations": 10,  "label": "~1 мин"},
    "KAVA":   {"avg_minutes": 2,   "confirmations": 1,   "label": "~2 мин"},
}


def get_transfer_speed(network_name):
    """Get estimated transfer speed for a network."""
    normalized = normalize_network_name(network_name) if network_name else None
    if normalized:
        # Try uppercase match against estimates
        key = normalized.upper()
        if key in NETWORK_SPEED_ESTIMATES:
            return NETWORK_SPEED_ESTIMATES[key]
    # Also try the raw name
    if network_name and network_name.upper() in NETWORK_SPEED_ESTIMATES:
        return NETWORK_SPEED_ESTIMATES[network_name.upper()]
    return {"avg_minutes": None, "confirmations": None, "label": "неизвестно"}


def get_semaphore(exchange_id):
    """Get or create a per-exchange semaphore with appropriate concurrency limit."""
    if exchange_id not in exchange_semaphores:
        limit = EXCHANGE_RATE_LIMITS.get(exchange_id, 3)
        exchange_semaphores[exchange_id] = asyncio.Semaphore(limit)
    return exchange_semaphores[exchange_id]


class OrderBookManager:
    """Manages real-time order book data via WebSocket streams with REST fallback."""

    def __init__(self):
        self._orderbooks = {}  # {exchange_id: {symbol: orderbook}}
        self._ws_exchanges = {}  # {exchange_id: ccxtpro exchange instance}
        self._ws_tasks = {}  # {exchange_id: {symbol: task}}
        self._running = False

    def set_ws_exchanges(self, ws_exchanges):
        """Set the ccxt.pro exchange instances for WebSocket connections."""
        self._ws_exchanges = ws_exchanges
        for ex_id in ws_exchanges:
            if ex_id not in self._orderbooks:
                self._orderbooks[ex_id] = {}

    async def subscribe(self, exchange_id, symbol):
        """Subscribe to an order book via WebSocket."""
        if exchange_id not in self._ws_exchanges:
            return
        key = f"{exchange_id}:{symbol}"
        if key in self._ws_tasks and not self._ws_tasks[key].done():
            return  # already subscribed
        self._ws_tasks[key] = asyncio.create_task(
            self._watch_orderbook(exchange_id, symbol)
        )
        # Stagger subscriptions to avoid rate limits (especially Gate.io)
        await asyncio.sleep(0.1)

    async def subscribe_batch(self, exchange_id, symbols):
        """Subscribe to multiple symbols at once for an exchange."""
        tasks = [self.subscribe(exchange_id, s) for s in symbols]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _watch_orderbook(self, exchange_id, symbol):
        """Internal: continuously watch an order book via WebSocket."""
        exchange = self._ws_exchanges[exchange_id]
        retry_count = 0
        while self._running:
            try:
                orderbook = await exchange.watch_order_book(symbol)
                if exchange_id not in self._orderbooks:
                    self._orderbooks[exchange_id] = {}
                self._orderbooks[exchange_id][symbol] = orderbook
                retry_count = 0
            except (ccxt.BadSymbol, ccxt.BadRequest) as e:
                logger.debug(
                    f"WS: {symbol} not available on {exchange_id}: {e}"
                )
                break
            except Exception as e:
                err_msg = str(e).lower()
                # Don't retry for symbols that don't exist on this exchange
                if any(p in err_msg for p in (
                    'invalid topic', 'invalid symbol', 'not found',
                    'does not have market', 'bad symbol',
                    'not supported', 'not exist',
                )):
                    logger.debug(
                        f"WS: {symbol} not available on {exchange_id}, skipping."
                    )
                    break
                # Rate limit: back off longer
                if 'rate limit' in err_msg or 'too_many_requests' in err_msg:
                    logger.info(f"WS rate limited on {exchange_id}, backing off 5s...")
                    await asyncio.sleep(5)
                    continue
                retry_count += 1
                delay = min(BASE_DELAY * (2 ** retry_count), 60)
                logger.warning(
                    f"WS error for {symbol} on {exchange_id}: {e}. "
                    f"Retrying in {delay}s (attempt {retry_count})"
                )
                await asyncio.sleep(delay)
                if retry_count >= MAX_RETRIES:
                    logger.error(
                        f"Max retries reached for WS {symbol} on {exchange_id}. Stopping."
                    )
                    break

    def get_orderbook(self, exchange_id, symbol):
        """Get the cached order book. Returns None if not available."""
        return self._orderbooks.get(exchange_id, {}).get(symbol)

    def start(self):
        self._running = True

    async def stop(self):
        self._running = False
        for key, task in self._ws_tasks.items():
            task.cancel()
        self._ws_tasks.clear()
        # Close WebSocket connections
        for ex in self._ws_exchanges.values():
            try:
                await ex.close()
            except Exception:
                pass

# Global singleton
orderbook_manager = OrderBookManager()


async def fetch_l2_order_book_async(exchange, symbol):
    """Fetch order book - uses WebSocket cache first, falls back to REST."""
    # Try WebSocket cache first
    cached = orderbook_manager.get_orderbook(exchange.id, symbol)
    if cached and cached.get('bids') and cached.get('asks'):
        return cached

    # Skip if exchange hasn't loaded this symbol in its markets
    markets = getattr(exchange, 'markets', None)
    if markets and symbol not in markets:
        return None

    # Fallback to REST with per-exchange semaphore
    sem = get_semaphore(exchange.id)
    for i in range(MAX_RETRIES):
        try:
            async with sem:
                orderbook = await asyncio.to_thread(
                    exchange.fetch_order_book, symbol, 20
                )
            if orderbook.get('bids') and orderbook.get('asks'):
                return orderbook
        except (ccxt.DDoSProtection, ccxt.RateLimitExceeded):
            if i < MAX_RETRIES - 1:
                delay = BASE_DELAY * 2 ** i
                logger.warning(f"Rate limit for {symbol} on {exchange.id}. Retrying in {delay}s...")
                await asyncio.sleep(delay)
        except ccxt.ExchangeError as e:
            err_msg = str(e).lower()
            if '429' in err_msg or 'too many' in err_msg:
                if i < MAX_RETRIES - 1:
                    delay = BASE_DELAY * 2 ** i
                    logger.warning(f"429 for {symbol} on {exchange.id}. Retrying in {delay}s...")
                    await asyncio.sleep(delay)
                    continue
            # "symbol not found" is expected for stale coin lists — don't spam ERROR
            if 'not found' in err_msg or 'not exist' in err_msg or 'invalid symbol' in err_msg:
                logger.debug(f"Symbol {symbol} not on {exchange.id}, skipping")
            else:
                logger.error(f"Error fetching order book for {symbol} on {exchange.id}: {e}")
            return None
        except Exception as e:
            logger.error(f"Error fetching order book for {symbol} on {exchange.id}: {e}")
            return None
    return None


async def fetch_orderbooks_parallel(exchanges_dict, symbol, available_exchanges):
    """Fetch order books from all available exchanges for a symbol in parallel."""
    async def _fetch_one(exchange_name):
        exchange = exchanges_dict[exchange_name]
        orderbook = await fetch_l2_order_book_async(exchange, symbol)
        return exchange_name, orderbook

    tasks = [_fetch_one(name) for name in available_exchanges]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    best_bid = {}
    best_ask = {}
    for result in results:
        if isinstance(result, Exception):
            continue
        exchange_name, orderbook = result
        if orderbook is None:
            continue
        if orderbook.get('bids') and len(orderbook['bids']) > 0:
            if not best_bid or orderbook['bids'][0][0] > best_bid['price']:
                best_bid = {'exchange_name': exchange_name, 'price': orderbook['bids'][0][0]}
        if orderbook.get('asks') and len(orderbook['asks']) > 0:
            if not best_ask or orderbook['asks'][0][0] < best_ask['price']:
                best_ask = {'exchange_name': exchange_name, 'price': orderbook['asks'][0][0]}

    return best_bid, best_ask


async def load_markets_async(exchange):
    """Async market loading with per-exchange semaphore."""
    sem = get_semaphore(exchange.id)
    try:
        async with sem:
            markets = await asyncio.to_thread(exchange.fetch_markets)
        return markets
    except Exception as e:
        logger.error(f"Ошибка при загрузке рынков для {exchange.id}: {e}")
        return {}


async def save_common_coins_to_json(exchanges):
    """Saves the list of common coins across all exchanges to a JSON file.
    
    Matches coins by ccxt unified base code (not raw symbol name) to handle
    exchanges that list the same token under different names.
    Only includes active spot markets and filters out leveraged tokens.
    """
    import re
    markets_data = {}

    # Load markets in parallel
    async def _load(name, exchange):
        return name, await load_markets_async(exchange)

    tasks = [_load(name, ex) for name, ex in exchanges.items()]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for result in results:
        if isinstance(result, Exception):
            logger.error(f"Failed to load markets: {result}")
            continue
        name, markets = result
        markets_data[name] = markets

    # Pattern for leveraged tokens like SHIB3S, BTC5L, ETH2S etc.
    leveraged_pattern = re.compile(r'\d+[LSls]$')

    # Build: {unified_symbol: {exchange_name: True/False}}
    # Using ccxt unified base code for cross-exchange matching
    exchange_symbols = {}  # {exchange_name: set of "BASE/QUOTE" unified symbols}

    def _is_market_active(market):
        """Check if a market is active, with exchange-specific fallbacks."""
        if market.get('active') is True:
            return True
        # Some exchanges (MEXC) return active=False even for tradeable markets
        # Fall back to raw info status
        info = market.get('info', {})
        status = info.get('status', '')
        # MEXC uses '1' for active, Bybit uses 'Trading'
        if status in ('1', 'Trading', 'trading', 'TRADING', 'ENABLED'):
            return True
        return False

    for exchange_name, markets in markets_data.items():
        exchange_symbols[exchange_name] = set()
        for market in markets:
            if market.get('type') != 'spot':
                continue
            if not _is_market_active(market):
                continue
            base = market.get('base', '')
            quote = market.get('quote', '')
            # Skip leveraged/derivative tokens like SHIB3S, BTC5L
            if leveraged_pattern.search(base):
                continue
            if quote == 'USDT':
                unified = f"{base}/USDT"
                exchange_symbols[exchange_name].add(unified)

    # Collect all unified symbols
    all_symbols = set()
    for symbols in exchange_symbols.values():
        all_symbols.update(symbols)

    # Build coin_info: a symbol is True for an exchange if that exchange has it active
    coin_info = {}
    for symbol in all_symbols:
        availability = {}
        available_count = 0
        for exchange_name in exchanges:
            if symbol in exchange_symbols.get(exchange_name, set()):
                availability[exchange_name] = True
                available_count += 1
            else:
                availability[exchange_name] = False
        # Only include coins available on 2+ exchanges
        if available_count >= 2:
            coin_info[symbol] = availability

    try:
        with open('filtered_coin_info.json', 'w') as f:
            json.dump(coin_info, f, indent=4)
        logger.info(f"Coin info saved: {len(coin_info)} symbols across {len(exchanges)} exchanges")
    except Exception as e:
        logger.error(f"Ошибка при сохранении в файл: {e}")


def split_symbol(symbol):
    """Splits a trading pair symbol into the base currency."""
    parts = symbol.split('/')
    if len(parts) == 2:
        return parts[0]
    else:
        raise ValueError(f"Неверный формат символа: {symbol}")


def normalize_network_name(network_name):
    """Normalize network names to a common format."""
    if network_name:
        return NETWORK_MAP.get(network_name, network_name).lower().strip()
    return None


# Cache for currencies data per exchange (avoids repeated fetch_currencies calls)
_currencies_cache = {}  # {exchange_id: {'data': {...}, 'timestamp': float}}
CURRENCIES_CACHE_TTL = 300  # 5 minutes


def _get_cached_currencies(exchange):
    """Get currencies from cache or fetch fresh (sync, runs in thread)."""
    import time as _time
    cache_entry = _currencies_cache.get(exchange.id)
    now = _time.time()
    if cache_entry and (now - cache_entry['timestamp']) < CURRENCIES_CACHE_TTL:
        return cache_entry['data']

    try:
        currencies = exchange.fetch_currencies()
    except Exception as e:
        logger.warning(f"fetch_currencies failed for {exchange.id}: {e}")
        currencies = None

    if currencies is None:
        # Fallback: use currencies populated by load_markets()
        currencies = getattr(exchange, 'currencies', None) or {}

    _currencies_cache[exchange.id] = {'data': currencies, 'timestamp': now}
    return currencies


async def get_network_and_fee_info(exchanges, symbol, best_sell, best_buy):
    """Get withdrawal fee and network info using public fetch_currencies() API."""
    base_currency = symbol.split('/')[0]
    NO_INFO = {'fee': None, 'network': 'Unknown', 'available_dep': False, 'available_with': False, 'add_percent': '0%'}

    def get_exchange_info_sync(exchange, transaction_type, target_network=None):
        try:
            currencies = _get_cached_currencies(exchange)
            currency_info = currencies.get(base_currency)
            if currency_info is None:
                return NO_INFO

            networks = currency_info.get('networks', {})
            # If no unified networks, try to build from info
            if not networks:
                # Some exchanges put data directly on the currency
                fee_val = currency_info.get('fee')
                if fee_val is not None:
                    return {
                        'fee': float(fee_val),
                        'network': currency_info.get('network', 'Unknown'),
                        'available_dep': currency_info.get('deposit', False),
                        'available_with': currency_info.get('withdraw', False),
                        'add_percent': '0%'
                    }
                return NO_INFO

            smallest_fee = float('inf')
            chosen_network_id = None
            chosen_network_data = None

            for net_id, net_data in networks.items():
                net_fee = net_data.get('fee')
                if net_fee is None:
                    continue
                net_fee = float(net_fee)
                normalized_net = normalize_network_name(net_id)

                if transaction_type == 'withdraw':
                    if target_network is None:
                        # Find cheapest withdrawal network
                        if net_fee < smallest_fee:
                            smallest_fee = net_fee
                            chosen_network_id = net_id
                            chosen_network_data = net_data
                    else:
                        # Match specific network
                        if normalized_net == target_network:
                            smallest_fee = net_fee
                            chosen_network_id = net_id
                            chosen_network_data = net_data
                            break
                elif transaction_type == 'deposit':
                    if target_network is not None:
                        if normalized_net == target_network:
                            smallest_fee = net_fee
                            chosen_network_id = net_id
                            chosen_network_data = net_data
                            break
                        else:
                            # Fallback: keep last seen
                            smallest_fee = net_fee
                            chosen_network_id = net_id
                            chosen_network_data = net_data

            if chosen_network_data is None:
                return NO_INFO

            deposit_enabled = chosen_network_data.get('deposit', 'Unknown')
            withdraw_enabled = chosen_network_data.get('withdraw', 'Unknown')

            # Normalize to display-friendly format
            if isinstance(deposit_enabled, bool):
                deposit_enabled = 'Есть' if deposit_enabled else 'Нет'
            if isinstance(withdraw_enabled, bool):
                withdraw_enabled = 'Есть' if withdraw_enabled else 'Нет'

            return {
                'fee': smallest_fee,
                'network': chosen_network_id,
                'available_dep': deposit_enabled,
                'available_with': withdraw_enabled,
                'add_percent': '0%'
            }
        except Exception as e:
            logger.error(f"Error fetching fee info from {exchange.id}: {e}")
            return NO_INFO

    buy_info = await asyncio.to_thread(get_exchange_info_sync, exchanges[best_buy], 'withdraw')
    buy_network_normalized = normalize_network_name(buy_info['network'])

    sell_info = await asyncio.to_thread(get_exchange_info_sync, exchanges[best_sell], 'deposit', buy_network_normalized)
    sell_network_normalized = normalize_network_name(sell_info['network'])

    if sell_info and buy_info:
        if sell_network_normalized == buy_network_normalized:
            return {'buy_fee': buy_info['fee'], 'network': buy_info['network'], 'dep_status': sell_info['available_dep'], 'with_status': buy_info['available_with'], 'add_with_percent': buy_info['add_percent']}
        else:
            buy_info = await asyncio.to_thread(get_exchange_info_sync, exchanges[best_buy], 'withdraw', sell_network_normalized)
            buy_network_normalized_t = normalize_network_name(buy_info['network'])
            if sell_network_normalized == buy_network_normalized_t:
                return {'buy_fee': buy_info['fee'], 'network': buy_info['network'], 'dep_status': sell_info['available_dep'], 'with_status': buy_info['available_with'], 'add_with_percent': buy_info['add_percent']}
            else:
                return {'buy_fee': None}
    else:
        logger.warning(f"Insufficient information for {symbol}. Deposit or withdrawal may not be supported.")
        return None


async def calculate_required_volume(exchange_bid, exchange_ask, symbol, min_volume, max_volume, taker_fees, fee_coin, net_fee, net_info, step=2, min_spread_percent=0.5):
    """Calculate the optimal volume for maximum spread profit."""
    orderbook_bid = await fetch_l2_order_book_async(exchange_bid, symbol)
    orderbook_ask = await fetch_l2_order_book_async(exchange_ask, symbol)
    if orderbook_bid is None or orderbook_ask is None:
        return {'status': False}
    taker_fee_ask = taker_fees[exchange_ask.id]
    taker_fee_bid = taker_fees[exchange_bid.id]

    best_spread = -float('inf')
    best_volume_ask = 0
    best_volume_bid = 0
    best_quantity_ask = 0
    best_quantity_bid = 0

    for volume in range(min_volume, max_volume + 1, step):
        total_spent_ask = 0
        total_quantity_ask = 0
        num_ord_ask = 0

        total_spent_bid = 0
        total_quantity_bid = 0
        num_ord_bid = 0

        # Buy coins on ask exchange
        for ask_price, ask_quantity in orderbook_ask['asks']:
            order_cost = ask_price * ask_quantity
            order_fee = order_cost * taker_fee_ask
            if total_spent_ask + order_cost + order_fee >= volume:
                remaining_volume = volume - total_spent_ask - order_fee
                total_spent_ask += remaining_volume + order_fee
                total_quantity_ask += remaining_volume / ask_price
                break
            total_spent_ask += order_cost + order_fee
            total_quantity_ask += ask_quantity
            num_ord_ask += 1

        cur_fee_ask = total_spent_ask * taker_fee_ask
        avg_price_ask = total_spent_ask / total_quantity_ask if total_quantity_ask > 0 else 0
        target_quantity = total_quantity_ask - float(fee_coin)

        # Sell coins on bid exchange
        for bid_price, bid_quantity in orderbook_bid['bids']:
            if total_quantity_bid >= target_quantity:
                break
            quantity_to_buy = min(target_quantity - total_quantity_bid, bid_quantity)
            order_cost = bid_price * quantity_to_buy
            total_spent_bid += order_cost
            total_quantity_bid += quantity_to_buy
            num_ord_bid += 1

        cur_fee_bid = total_spent_bid * taker_fee_bid
        avg_price_bid = total_spent_bid / total_quantity_bid if total_quantity_bid > 0 else 0

        # Spread calculation
        spread = (total_spent_bid - cur_fee_bid) - ((round((volume / avg_price_ask), 2) * avg_price_ask) - cur_fee_ask) - net_fee if avg_price_ask > 0 else 0
        if spread > best_spread:
            best_spread = spread
            best_volume_ask = total_spent_ask
            best_volume_bid = total_spent_bid - cur_fee_bid
            best_quantity_ask = total_quantity_ask
            best_quantity_bid = total_quantity_bid

    if (best_spread / volume) * 100 >= min_spread_percent and (best_spread / volume) * 100 <= 50:
        dep_status_text = "Есть" if str(net_info['dep_status']).lower() in ['1', 'true', 'есть'] else "Нет"
        with_status_text = "Есть" if str(net_info['with_status']).lower() in ['1', 'true', 'есть'] else "Нет"
        return {
            'status': True,
            'dep_status': dep_status_text,
            'with_status': with_status_text,
            'fee_ask': best_volume_ask * taker_fee_ask,
            'ask_coins': round(best_quantity_ask, 2),
            'ask_amount': best_volume_ask,
            'ask_orders_num': num_ord_ask,
            'ask_avg_price': avg_price_ask,
            'fee_bid': best_volume_bid * taker_fee_bid,
            'bid_coins': round(best_quantity_bid, 2),
            'bid_amount': best_volume_bid,
            'bid_orders_num': num_ord_bid,
            'bid_avg_price': avg_price_bid,
            'spread': best_spread,
            'percent': ((best_spread / volume) * 100)
        }
    return {'status': False}