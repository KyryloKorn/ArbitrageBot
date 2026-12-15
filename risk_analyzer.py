"""
Risk analysis engine — evaluates arbitrage opportunities and assigns
display-only risk warnings based on multiple factors.
"""
import logging

logger = logging.getLogger(__name__)


# Risk flag definitions with weights for scoring
RISK_FLAGS = {
    'low_liquidity':       {'icon': '🔴', 'weight': 0.3,  'label': 'Низкая ликвидность'},
    'new_listing':         {'icon': '🟡', 'weight': 0.15, 'label': 'Новый листинг'},
    'wide_book_spread':    {'icon': '🟡', 'weight': 0.15, 'label': 'Широкий стакан'},
    'low_volume':          {'icon': '🔴', 'weight': 0.3,  'label': 'Низкий объём торгов'},
    'exchange_degraded':   {'icon': '⚠️', 'weight': 0.1,  'label': 'Проблемы на бирже'},
    'network_congested':   {'icon': '⚠️', 'weight': 0.1,  'label': 'Сеть перегружена'},
    'short_lived_spread':  {'icon': '🟡', 'weight': 0.15, 'label': 'Быстроисчезающий спред'},
    # DEX-specific risks
    'low_dex_liquidity':   {'icon': '🔴', 'weight': 0.35, 'label': 'Низкая ликвидность DEX'},
    'high_price_impact':   {'icon': '🔴', 'weight': 0.25, 'label': 'Высокий проскальзывание'},
    'unverified_token':    {'icon': '⚠️', 'weight': 0.2,  'label': 'Неверифицированный токен'},
}


async def analyze_risk(symbol, best_bid, best_ask, exchanges_dict,
                       pool=None, exchange_monitor=None, network_monitor=None,
                       network_name=None):
    """
    Analyze risk factors for a spread opportunity.

    Returns a list of risk flag dicts:
      [{'key': 'low_liquidity', 'icon': '🔴', 'detail': '...', 'weight': 0.3}, ...]
    """
    flags = []

    # ─── 1. Low liquidity ─────────────────────────────────────────
    try:
        from exchange import fetch_l2_order_book_async
        for side_info, exchange_name in [
            (best_ask, best_ask.get('exchange_name')),
            (best_bid, best_bid.get('exchange_name'))
        ]:
            if exchange_name and exchange_name in exchanges_dict:
                ob = await fetch_l2_order_book_async(
                    exchanges_dict[exchange_name], symbol
                )
                if ob:
                    ask_depth = len(ob.get('asks', []))
                    bid_depth = len(ob.get('bids', []))
                    if ask_depth < 3 or bid_depth < 3:
                        flags.append({
                            **RISK_FLAGS['low_liquidity'],
                            'key': 'low_liquidity',
                            'detail': f"{exchange_name}: {min(ask_depth, bid_depth)} ордеров",
                        })
                        break  # One flag is enough
    except Exception as e:
        logger.debug(f"Risk check (liquidity) failed for {symbol}: {e}")

    # ─── 2. Wide order book spread ────────────────────────────────
    try:
        from exchange import fetch_l2_order_book_async
        for exchange_name in [best_ask.get('exchange_name'), best_bid.get('exchange_name')]:
            if exchange_name and exchange_name in exchanges_dict:
                ob = await fetch_l2_order_book_async(
                    exchanges_dict[exchange_name], symbol
                )
                if ob and ob.get('asks') and ob.get('bids'):
                    top_ask = ob['asks'][0][0]
                    top_bid = ob['bids'][0][0]
                    book_spread_pct = ((top_ask - top_bid) / top_bid) * 100 if top_bid > 0 else 0
                    if book_spread_pct > 2.0:
                        flags.append({
                            **RISK_FLAGS['wide_book_spread'],
                            'key': 'wide_book_spread',
                            'detail': f"{exchange_name}: {book_spread_pct:.1f}%",
                        })
                        break
    except Exception as e:
        logger.debug(f"Risk check (book spread) failed for {symbol}: {e}")

    # ─── 3. Low 24h volume ────────────────────────────────────────
    try:
        import asyncio
        for exchange_name in [best_ask.get('exchange_name'), best_bid.get('exchange_name')]:
            if exchange_name and exchange_name in exchanges_dict:
                ex = exchanges_dict[exchange_name]
                ticker = await asyncio.to_thread(ex.fetch_ticker, symbol)
                if ticker:
                    quote_vol = ticker.get('quoteVolume', 0) or 0
                    if quote_vol < 10000:  # < $10k
                        flags.append({
                            **RISK_FLAGS['low_volume'],
                            'key': 'low_volume',
                            'detail': f"{exchange_name}: ${quote_vol:,.0f}",
                        })
                        break
    except Exception as e:
        logger.debug(f"Risk check (volume) failed for {symbol}: {e}")

    # ─── 4. Exchange health ───────────────────────────────────────
    if exchange_monitor:
        for exchange_name in [best_ask.get('exchange_name'), best_bid.get('exchange_name')]:
            if exchange_name and not exchange_monitor.is_exchange_healthy(exchange_name):
                flags.append({
                    **RISK_FLAGS['exchange_degraded'],
                    'key': 'exchange_degraded',
                    'detail': exchange_name,
                })
                break

    # ─── 5. Network congestion ────────────────────────────────────
    if network_monitor and network_name:
        if network_monitor.is_network_congested(network_name):
            congestion = network_monitor.get_network_congestion(network_name)
            gas = congestion.get('gas_price_gwei')
            gas_text = f"Gas: {gas:.1f} Gwei" if gas else ""
            flags.append({
                **RISK_FLAGS['network_congested'],
                'key': 'network_congested',
                'detail': f"{network_name} {gas_text}",
            })

    # ─── 6. Historically short-lived spread ───────────────────────
    if pool:
        try:
            from database import get_symbol_avg_lifetime
            avg_life = await get_symbol_avg_lifetime(pool, symbol)
            if avg_life > 0 and avg_life < 60:
                flags.append({
                    **RISK_FLAGS['short_lived_spread'],
                    'key': 'short_lived_spread',
                    'detail': f"Средняя жизнь: {avg_life:.0f}с",
                })
        except Exception as e:
            logger.debug(f"Risk check (lifetime) failed for {symbol}: {e}")

    return flags


def get_risk_score(flags):
    """Calculate risk score 0.0—1.0 from a list of flags."""
    if not flags:
        return 0.0
    total = sum(f.get('weight', 0) for f in flags)
    return min(total, 1.0)


def format_risk_warnings(flags):
    """Format risk flags as a Telegram-friendly string."""
    if not flags:
        return ""

    score = get_risk_score(flags)
    lines = ["\n⚠️ <b>Риски:</b>"]
    for f in flags:
        lines.append(f"{f['icon']} {f['label']} ({f.get('detail', '')})")
    lines.append(f"Оценка риска: <b>{score:.2f}/1.0</b>")

    return "\n".join(lines)
