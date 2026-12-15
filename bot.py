import logging
import asyncio
from datetime import timedelta
import time
import json
import ccxt
import ccxt.pro as ccxtpro
import asyncpg
from concurrent.futures import ThreadPoolExecutor
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery

from database import (get_spreads, insert_spread, delete_spread, select_from,
                      update_spread, blacklisted_coins, select_symbol_black,
                      ensure_subscribers_table, add_subscriber, remove_subscriber,
                      get_subscribers, is_subscriber,
                      ensure_spread_history_table, record_spread_end,
                      get_spread_stats, get_best_spread_symbol,
                      get_recent_history)
from exchange import (save_common_coins_to_json, split_symbol, load_markets_async,
                      fetch_l2_order_book_async, calculate_required_volume,
                      get_network_and_fee_info, fetch_orderbooks_parallel,
                      orderbook_manager, get_transfer_speed)
from config import BOT_TOKEN, DATABASE_URL, ADMIN_USER_ID
from user_settings import (
    ensure_user_tables, get_user_settings, update_user_setting,
    get_user_exchanges, toggle_user_exchange, set_user_exchanges,
    get_user_watchlist, add_to_watchlist, remove_from_watchlist,
    is_in_watchlist, DEFAULTS, ALL_EXCHANGES
)
from exchange_monitor import exchange_status_monitor
from network_monitor import network_congestion_monitor
from risk_analyzer import analyze_risk, format_risk_warnings, get_risk_score
from dex_scanner import dex_scanner, format_dex_spread_message


router = Router()
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
dp.include_router(router)
executor = ThreadPoolExecutor(max_workers=10)

# Global defaults (used for scanning — per-user settings used for delivery)
DEFAULT_MIN_VOLUME = DEFAULTS['min_volume']
DEFAULT_MAX_VOLUME = DEFAULTS['max_volume']
# Scan threshold is intentionally low — per-user filtering handles the real cutoff
DEFAULT_MIN_SPREAD_PERCENT = 0.1

taker_fees = {
    'binance': 0.001,
    'bybit': 0.0018,
    'gateio': 0.002,
    'mexc': 0.001,
    'bitget': 0.001,
    'bingx': 0.001,
}
db_pool = None  # initialized at startup

def is_admin(user_id: int) -> bool:
    return user_id == ADMIN_USER_ID

exchanges = {
    'bybit': ccxt.bybit({'enableRateLimit': True}),
    'binance': ccxt.binance({'enableRateLimit': True}),
    'bitget': ccxt.bitget({'enableRateLimit': True}),
    'bingx': ccxt.bingx({'enableRateLimit': True}),
    'mexc': ccxt.mexc({'enableRateLimit': True}),
    'gate': ccxt.gateio({'enableRateLimit': True, 'timeout': 30000}),
}

# WebSocket exchange instances for real-time order books
# Gate.io excluded: persistent WS "nonce" sync issues
# MEXC excluded: 30-subscription limit per WS connection, 24h max lifetime
ws_exchanges = {
    'bybit': ccxtpro.bybit({'enableRateLimit': True}),
    'binance': ccxtpro.binance({'enableRateLimit': True}),
    'bingx': ccxtpro.bingx({'enableRateLimit': True}),
}
exchange_urls = {
    "bybit": {
        "spot_template": "https://www.bybit.com/trade/spot/{}/USDT",
        "withdraw": 'https://www.bybit.com/user/assets/withdraw',
        "deposit": 'https://www.bybit.com/user/assets/deposit'
    },
    "binance": {
        "spot_template": "https://www.binance.com/trade/{}_USDT",
        "withdraw": 'https://www.binance.com/my/wallet/account/main/withdrawal/crypto/{}',
        "deposit": 'https://www.binance.com/my/wallet/account/main/deposit/crypto/{}'
    },
    "bitget": {
        "spot_template": "https://www.bitget.com/spot/{}USDT",
        "withdraw": 'https://www.bitget.com/asset/withdraw',
        "deposit": 'https://www.bitget.com/asset/recharge'
    },
    "bingx": {
        "spot_template": "https://bingx.com/spot/{}USDT/",
        "withdraw": 'https://bingx.com/assets/withdraw',
        "deposit": 'https://bingx.com/assets/recharge'
    },
    "mexc": {
        "spot_template": "https://www.mexc.com/exchange/{}_USDT",
        "withdraw": 'https://www.mexc.com/assets/withdraw/{}',
        "deposit": 'https://www.mexc.com/assets/deposit/{}'
    },
    "gate": {
        "spot_template": "https://www.gate.io/trade/{}_USDT",
        "withdraw": 'https://www.gate.io/myaccount/withdraw/{}',
        "deposit": 'https://www.gate.io/myaccount/deposit/{}'
    },
}

def generate_keyboard(spreads, page=1, items_per_page=4):
    keyboard_rows = []
    start_index = (page - 1) * items_per_page
    end_index = start_index + items_per_page

    for i, spread in enumerate(spreads[start_index:end_index], start=start_index + 1):
        dep_status_text = "✅" if str(spread[17]).lower() in ['есть'] else "❌"
        with_status_text = "✅" if str(spread[18]).lower() in ['есть'] else "❌"
        text = f"{i} {spread[2]}:{spread[1]} {spread[0]}: {spread[9]:.2f} + {spread[19]:.2f} ({spread[19]/ spread[9] * 100:.2f}%) {dep_status_text}{with_status_text}"
        button = InlineKeyboardButton(text=text, callback_data=spread[0])
        keyboard_rows.append([button])

        # Navigation buttons
    navigation_row = []
    if page >= 1:
        if page - 1 == 0:
            navigation_row.append(InlineKeyboardButton(text="⬅️", callback_data="ignore"))
        else:
            navigation_row.append(InlineKeyboardButton(text="⬅️", callback_data=f"page_{page - 1}"))
    navigation_row.append(InlineKeyboardButton(text=f"{page}/{len(spreads) // items_per_page + 1}", callback_data="ignore"))  # Current page / total pages
    if end_index <= len(spreads):
        navigation_row.append(InlineKeyboardButton(text="➡️", callback_data=f"page_{page + 1}"))

    keyboard_rows.append(navigation_row)
    keyboard_rows.append([InlineKeyboardButton(text="Обновить", callback_data="update_spreads")])

    keyboard = InlineKeyboardMarkup(inline_keyboard=keyboard_rows)
    return keyboard

class SetVolume(StatesGroup):
    waiting_for_min_volume = State()
    waiting_for_max_volume = State()
    waiting_for_spread_percent = State()

class UpdateFile(StatesGroup):
    updating = State()

class WatchlistAdd(StatesGroup):
    waiting_for_symbol = State()


# ═══════════════════════════════════════════════════════════════════
#  Admin Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/percent')
async def set_spread_percent_start(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await message.reply("⛔ Только для администратора")
        return
    await message.reply("Введите минимальный процент спреда (например, 0.5):")
    await state.set_state(SetVolume.waiting_for_spread_percent)

@router.message(F.text == '/volume')
async def set_volume_start(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await message.reply("⛔ Только для администратора")
        return
    settings = await get_user_settings(db_pool, message.from_user.id)
    await message.answer(f"Минимальный объем по умолчанию {settings['min_volume']} USDT")
    await message.reply("Введите минимальный объем:")
    await state.set_state(SetVolume.waiting_for_min_volume)

@router.message(F.text == '/update')
async def update_coins_command(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await message.reply("⛔ Только для администратора")
        return
    await message.reply("Файл перезагружается")
    await state.set_state(UpdateFile.updating)
    await save_common_coins_to_json(exchanges)
    await message.answer(f"Файл был обновлен!")
    await state.clear()


# ═══════════════════════════════════════════════════════════════════
#  Subscription Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/subscribe')
async def subscribe_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    await add_subscriber(db_pool, message.from_user.id)
    await message.reply("✅ Вы подписаны на уведомления о спредах!")

@router.message(F.text == '/unsubscribe')
async def unsubscribe_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    await remove_subscriber(db_pool, message.from_user.id)
    await message.reply("❌ Вы отписаны от уведомлений.")


# ═══════════════════════════════════════════════════════════════════
#  Per-User Settings Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(SetVolume.waiting_for_spread_percent)
async def set_spread_percent_finish(message: Message, state: FSMContext):
    try:
        new_spread_percent = float(message.text)
        if new_spread_percent > 0:
            await update_user_setting(db_pool, message.from_user.id, 'min_spread_percent', new_spread_percent)
            await message.answer(f"Минимальный процент спреда изменен на {new_spread_percent}%.")
        else:
            await message.answer("Процент спреда должен быть положительным числом.")
    except ValueError:
        await message.answer("Неверный формат процента спреда. Введите число.")
    finally:
        await state.clear()

@router.message(SetVolume.waiting_for_min_volume)
async def set_min_volume(message: Message, state: FSMContext):
    try:
        new_min_volume = int(message.text)
        if new_min_volume > 0:
            await update_user_setting(db_pool, message.from_user.id, 'min_volume', new_min_volume)
            await message.answer(f"Минимальный объем изменен на {new_min_volume} USDT")
            settings = await get_user_settings(db_pool, message.from_user.id)
            await message.answer(f"Максимальний объем по умолчанию {settings['max_volume']} USDT")
            await message.reply("Введите максимальный объем:")
            await state.set_state(SetVolume.waiting_for_max_volume)
        else:
            await message.answer("Минимальный объем должен быть положительным числом.")
    except ValueError:
        await message.answer("Неверный формат объема. Введите число.")

@router.message(SetVolume.waiting_for_max_volume)
async def set_max_volume(message: Message, state: FSMContext):
    try:
        new_max_volume = int(message.text)
        settings = await get_user_settings(db_pool, message.from_user.id)
        if new_max_volume > settings['min_volume']:
            await update_user_setting(db_pool, message.from_user.id, 'max_volume', new_max_volume)
            await message.answer(f"Максимальный объем изменен на {new_max_volume} USDT")
        else:
            await message.answer(f"Максимальный объем должен быть больше минимального ({settings['min_volume']} USDT).")
    except ValueError:
        await message.answer("Неверный формат объема. Введите число.")
    finally:
        await state.clear()


# ═══════════════════════════════════════════════════════════════════
#  Exchange Filters Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/exchanges')
async def exchanges_filter_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    user_exchanges = await get_user_exchanges(db_pool, message.from_user.id)
    keyboard = _build_exchange_toggle_keyboard(user_exchanges)
    await message.answer("Выберите биржи для отслеживания:", reply_markup=keyboard)


def _build_exchange_toggle_keyboard(enabled_exchanges):
    """Build inline keyboard with exchange toggle buttons."""
    rows = []
    for ex_name in ALL_EXCHANGES:
        icon = "✅" if ex_name in enabled_exchanges else "❌"
        rows.append([InlineKeyboardButton(
            text=f"{icon} {ex_name}",
            callback_data=f"toggle_ex_{ex_name}"
        )])
    rows.append([InlineKeyboardButton(text="Готово ✔️", callback_data="exchanges_done")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ═══════════════════════════════════════════════════════════════════
#  Watchlist Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/watchlist')
async def watchlist_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    watchlist = await get_user_watchlist(db_pool, message.from_user.id)
    if not watchlist:
        await message.answer(
            "⭐ Ваш вотчлист пуст.\n"
            "Используйте /watch <СИМВОЛ> чтобы добавить монету.\n"
            "Пример: /watch DOGE/USDT"
        )
        return

    rows = []
    for sym in watchlist:
        rows.append([InlineKeyboardButton(
            text=f"❌ {sym}",
            callback_data=f"unwatchsym_{sym}"
        )])
    keyboard = InlineKeyboardMarkup(inline_keyboard=rows)
    await message.answer("⭐ <b>Ваш вотчлист:</b>\nНажмите чтобы удалить:", reply_markup=keyboard, parse_mode='HTML')


@router.message(F.text.startswith('/watch '))
async def watch_add_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    parts = message.text.split(' ', 1)
    if len(parts) < 2:
        await message.reply("Укажите символ: /watch DOGE/USDT")
        return

    symbol = parts[1].strip().upper()
    # Ensure it's in BASE/USDT format
    if '/' not in symbol:
        symbol = f"{symbol}/USDT"

    added = await add_to_watchlist(db_pool, message.from_user.id, symbol)
    if added:
        await message.reply(f"⭐ {symbol} добавлен в вотчлист!")
    else:
        await message.reply(f"⭐ {symbol} уже в вотчлисте.")


# ═══════════════════════════════════════════════════════════════════
#  Stats & History Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/stats')
async def stats_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    stats = await get_spread_stats(db_pool, hours=24)
    if stats is None:
        await message.reply("📊 Нет статистики за последние 24 часа.")
        return

    avg_life = stats['avg_lifetime']
    minutes = int(avg_life // 60)
    seconds = int(avg_life % 60)

    best_sym, best_pct = await get_best_spread_symbol(db_pool, hours=24)

    msg = (
        f"📊 <b>Статистика спредов (24ч):</b>\n\n"
        f"Найдено: <b>{stats['count']}</b> спредов\n"
        f"Средняя жизнь: <b>{minutes}м {seconds}с</b>\n"
        f"Средний профит: <b>{stats['avg_percent']:.2f}%</b>\n"
        f"Суммарный профит: <b>{stats['total_profit']:.2f} USDT</b>\n"
    )
    if best_sym:
        msg += f"Лучший: <b>{best_sym} {best_pct:.1f}%</b>"

    await message.reply(msg, parse_mode='HTML')


@router.message(F.text == '/history')
async def history_command(message: Message):
    if db_pool is None:
        await message.reply("Бот еще запускается, попробуйте позже.")
        return
    history = await get_recent_history(db_pool, limit=10)
    if not history:
        await message.reply("📜 История спредов пуста.")
        return

    lines = ["📜 <b>Последние спреды:</b>\n"]
    for h in history:
        lifetime = h.get('lifetime_seconds', 0)
        mins = int(lifetime // 60)
        secs = int(lifetime % 60)
        lines.append(
            f"• {h['symbol']}: {h.get('best_buy', '?')}→{h.get('best_sell', '?')} "
            f"{h.get('spread_percent', 0):.1f}% "
            f"({mins}м {secs}с)"
        )

    await message.reply("\n".join(lines), parse_mode='HTML')


# ═══════════════════════════════════════════════════════════════════
#  Status Commands (Exchange & Network)
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text == '/status')
async def status_command(message: Message):
    msg = exchange_status_monitor.format_status_message()
    await message.reply(msg, parse_mode='HTML')


@router.message(F.text == '/networks')
async def networks_command(message: Message):
    msg = network_congestion_monitor.format_status_message()
    await message.reply(msg, parse_mode='HTML')


# ═══════════════════════════════════════════════════════════════════
#  DEX Commands
# ═══════════════════════════════════════════════════════════════════

@router.message(F.text.startswith('/dexspreads'))
async def dexspreads_command(message: Message):
    """Show current CEX↔DEX arbitrage opportunities with detail buttons."""
    spreads = dex_scanner.get_active_spreads()
    if not spreads:
        await message.reply(
            "🔄 Нет активных CEX↔DEX спредов.\n"
            "Сканер работает в фоне, проверьте позже."
        )
        return

    lines = ["🔀 <b>CEX↔DEX спреды:</b>\n"]
    buttons = []
    for i, s in enumerate(spreads[:10], 1):
        sym = s.get('symbol', '?')
        direction = '📤' if s['direction'] == 'cex_to_dex' else '📥'
        lines.append(
            f"{i}. {direction} <b>{sym}</b>: {s['buy_venue']} → {s['sell_venue']} "
            f"<b>{s['net_percent']:.2f}%</b> | {s['network']}"
        )
        buttons.append([InlineKeyboardButton(
            text=f"{i}. {sym} — {s['net_percent']:.2f}%",
            callback_data=f"dexdetail_{i - 1}"
        )])

    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
    await message.reply(
        "\n".join(lines), parse_mode='HTML',
        reply_markup=keyboard, disable_web_page_preview=True
    )


@router.message(F.text.startswith('/dex '))
async def dex_command(message: Message):
    """Check DEX prices for a specific symbol."""
    parts = message.text.split(' ', 1)
    if len(parts) < 2:
        await message.reply("Укажите символ: /dex DOGE/USDT")
        return

    symbol = parts[1].strip().upper()
    if '/' not in symbol:
        symbol = f"{symbol}/USDT"

    await message.reply(f"🔍 Ищу DEX цены для {symbol}...")

    dex_prices = await dex_scanner.check_single_symbol(symbol)
    if not dex_prices:
        await message.reply(
            f"❌ Не найдены DEX пулы для {symbol}.\n"
            f"Убедитесь что токен торгуется на DEX с ликвидностью > $5k."
        )
        return

    lines = [f"🔀 <b>DEX цены для {symbol}:</b>\n"]
    for i, p in enumerate(dex_prices[:8], 1):
        liq = f"${p.get('liquidity', 0):,.0f}" if p.get('liquidity') else '?'
        vol = f"${p.get('volume_24h', 0):,.0f}" if p.get('volume_24h') else '?'
        pool_link = f"<a href=\"{p['pool_url']}\">Пул</a>" if p.get('pool_url') else ''
        lines.append(
            f"{i}. <b>{p.get('dex', '?')}</b> ({p.get('network', '?')}): "
            f"${p['price']:.8f}\n"
            f"   Ликвидность: {liq} | Объём 24ч: {vol} {pool_link}"
        )

    await message.reply("\n".join(lines), parse_mode='HTML', disable_web_page_preview=True)


# ═══════════════════════════════════════════════════════════════════
#  Start & Callback Handling
# ═══════════════════════════════════════════════════════════════════

def generate_restart_keyboard(symbol):
    keyboard_rows = [[InlineKeyboardButton(text="🔁", callback_data=f"restart_{symbol}")]]
    keyboard = InlineKeyboardMarkup(inline_keyboard=keyboard_rows)
    return keyboard

@dp.message(Command(commands=["start"]))
async def cmd_start(message: Message):
    spreads = await asyncio.to_thread(get_spreads)
    if spreads:
        keyboard = generate_keyboard(spreads)
        await message.answer("Выберите пару:", reply_markup=keyboard)
    else:
        await bot.send_message(message.from_user.id, f"Спредов нет!")

@dp.callback_query()
async def process_callback(callback: CallbackQuery, state: FSMContext):
    code = callback.data
    await bot.answer_callback_query(callback.id)
    data = await state.get_data()

    # ─── Pagination ───────────────────────────────────────────
    if callback.data.startswith('page_'):
        page = int(callback.data.split('_')[1])
        spreads = await asyncio.to_thread(get_spreads)
        keyboard = generate_keyboard(spreads, page)
        await callback.message.edit_reply_markup(reply_markup=keyboard)
        return

    # ─── Update all spreads ───────────────────────────────────
    if callback.data == "update_spreads":
        spreads = await asyncio.to_thread(get_spreads)
        settings = await get_user_settings(db_pool, callback.from_user.id)

        tasks = []
        for spread in spreads:
            task = asyncio.create_task(recalculate_allspreads(
                spread[0], callback.from_user.id, state,
                settings['min_volume'], settings['max_volume'],
                settings['min_spread_percent']
            ))
            tasks.append(task)

        await asyncio.gather(*tasks)

        updated_spreads = await asyncio.to_thread(get_spreads)
        keyboard = generate_keyboard(updated_spreads)
        await callback.message.edit_text("Выберите пару:", reply_markup=keyboard)
        return

    # ─── Restart single spread ────────────────────────────────
    if callback.data.startswith('restart_'):
        symbol = callback.data.split("_", 1)[1]
        asyncio.create_task(recalculate_spread(symbol, callback.from_user.id, state))
        return

    # ─── Exchange toggle ──────────────────────────────────────
    if callback.data.startswith('toggle_ex_'):
        ex_name = callback.data.replace('toggle_ex_', '')
        new_state = await toggle_user_exchange(db_pool, callback.from_user.id, ex_name)
        user_exchanges = await get_user_exchanges(db_pool, callback.from_user.id)
        keyboard = _build_exchange_toggle_keyboard(user_exchanges)
        status = "✅ включена" if new_state else "❌ выключена"
        await callback.message.edit_text(
            f"Биржа {ex_name} {status}.\nВыберите биржи:",
            reply_markup=keyboard
        )
        return

    if callback.data == "exchanges_done":
        user_exchanges = await get_user_exchanges(db_pool, callback.from_user.id)
        await callback.message.edit_text(
            f"✅ Настройки сохранены. Активные биржи: {', '.join(user_exchanges)}"
        )
        return

    # ─── Watchlist remove ─────────────────────────────────────
    if callback.data.startswith('unwatchsym_'):
        symbol = callback.data.replace('unwatchsym_', '')
        await remove_from_watchlist(db_pool, callback.from_user.id, symbol)
        # Refresh the keyboard
        watchlist = await get_user_watchlist(db_pool, callback.from_user.id)
        if watchlist:
            rows = []
            for sym in watchlist:
                rows.append([InlineKeyboardButton(
                    text=f"❌ {sym}",
                    callback_data=f"unwatchsym_{sym}"
                )])
            keyboard = InlineKeyboardMarkup(inline_keyboard=rows)
            await callback.message.edit_text(
                "⭐ <b>Ваш вотчлист:</b>\nНажмите чтобы удалить:",
                reply_markup=keyboard, parse_mode='HTML'
            )
        else:
            await callback.message.edit_text("⭐ Вотчлист пуст.")
        return

    if callback.data == "ignore":
        return

    # ─── DEX Spread detail view ───────────────────────────────
    if callback.data.startswith('dexdetail_'):
        idx_str = callback.data.replace('dexdetail_', '')
        try:
            idx = int(idx_str)
        except ValueError:
            return

        spreads = dex_scanner.get_active_spreads()
        if idx >= len(spreads):
            await callback.message.answer("❌ Этот спред уже не актуален.")
            return

        s = spreads[idx]
        symbol = s.get('symbol', '?')
        base = symbol.split('/')[0]
        direction = s.get('direction', '')
        chain = s.get('chain', '')
        network = s.get('network', '')
        contract = s.get('contract_address', '')
        pool_addr = s.get('pool_address', '')
        dex_name = s.get('dex_name', '?')
        net_pct = s.get('net_percent', 0)
        dex_price = s.get('dex_raw_price', 0) or s.get('buy_price', 0)
        liq = s.get('dex_liquidity', 0)
        vol_24h = s.get('volume_24h', 0)

        # Determine CEX name and prices
        if direction == 'cex_to_dex':
            cex_name = s.get('buy_venue', 'CEX')
            cex_price = s.get('buy_price', 0)
        else:
            cex_name = s.get('sell_venue', 'CEX')
            cex_price = s.get('sell_price', 0)

        # ── Fetch deposit/withdrawal status & fee from CEX ──
        dep_status_text = "❓"
        with_status_text = "❓"
        fee_text = "—"
        try:
            from exchange import _get_cached_currencies, normalize_network_name
            if cex_name in exchanges:
                ex = exchanges[cex_name]
                currencies = await asyncio.to_thread(_get_cached_currencies, ex)
                if currencies and base in currencies:
                    cur = currencies[base]
                    nets = cur.get('networks', {})
                    # Try to find the matching network
                    matched_net = None
                    for net_id, net_data in nets.items():
                        norm = normalize_network_name(net_id)
                        if norm and norm.upper() == network.upper():
                            matched_net = net_data
                            break
                    if not matched_net and nets:
                        matched_net = next(iter(nets.values()))

                    if matched_net:
                        dep = matched_net.get('deposit')
                        wit = matched_net.get('withdraw')
                        dep_status_text = "🔓 Открыт" if dep else "🔒 Закрыт"
                        with_status_text = "🔓 Открыт" if wit else "🔒 Закрыт"
                        fee_val = matched_net.get('fee')
                        if fee_val is not None:
                            fee_text = f"{float(fee_val):.6f} {base}"
        except Exception as e:
            logging.debug(f"Error fetching CEX info for dexdetail: {e}")

        # ── Format prices ──
        def _price_fmt(p):
            if p < 1:
                return f"{p:.8f}".rstrip('0').rstrip('.')
            return f"{p:.4f}"

        # ── Build links ──
        scanner_links = []
        if s.get('pool_url'):
            scanner_links.append(f'<a href="{s["pool_url"]}">Dexscreener</a>')
        if contract:
            scanner_links.append(f'<a href="https://gmgn.ai/sol/token/{contract}">GMGN</a>')
            scanner_links.append(f'<a href="https://gopluslabs.io/token-security/{chain}/{contract}">GoPlus</a>')
            scanner_links.append(f'<a href="https://www.coingecko.com/en/coins/{base.lower()}">Gecko</a>')
        links_line = " | ".join(scanner_links) if scanner_links else ""

        # ── CEX spot link ──
        cex_link = ""
        if cex_name in exchange_urls:
            spot_url = exchange_urls[cex_name]["spot_template"].format(base)
            cex_link = f'<a href="{spot_url}">{cex_name}</a>'
        else:
            cex_link = cex_name

        # ── DEX pool link ──
        dex_link = f'<a href="{s["pool_url"]}">{dex_name}</a>' if s.get('pool_url') else dex_name

        # ── Liquidity & Volume ──
        def _fmt(v):
            if v >= 1_000_000: return f"{v/1_000_000:.1f}M"
            if v >= 1_000: return f"{v/1_000:.1f}K"
            return f"{v:.0f}"

        # ── Assemble message ──
        direction_arrow = f"{cex_link} → {dex_link}" if direction == 'cex_to_dex' else f"{dex_link} → {cex_link}"
        msg = (
            f"<b>{base}USDT ({network}): {net_pct:.2f}%</b>\n"
            f"{direction_arrow}\n"
        )
        if links_line:
            msg += f"{links_line}\n"
        msg += (
            f"\n{cex_link}: {_price_fmt(cex_price)}\n"
            f"DEX: {_price_fmt(dex_price)}\n"
            f"\n🔐 Ввод: {dep_status_text}\n"
            f"🔐 Вывод: {with_status_text}\n"
            f"💸 Комиссия сети: {fee_text}\n"
            f"\nLiquidity: {_fmt(liq)}\n"
        )
        if vol_24h:
            msg += f"DEX volume 24H: {_fmt(vol_24h)}\n"
        if pool_addr:
            msg += f"\n<b>Pool:</b> <code>{pool_addr}</code>\n"
        if contract:
            msg += f"<b>Contract:</b> <code>{contract}</code>\n"

        await callback.message.answer(
            msg, parse_mode='HTML', disable_web_page_preview=True
        )
        return

    # ─── Spread detail view ───────────────────────────────────
    keyboard = generate_restart_keyboard(code)
    symbol_info = await asyncio.to_thread(select_from, code)
    if symbol_info is None:
        return
    spread_duration = time.time() - symbol_info[3]
    spread_duration_formatted = str(timedelta(seconds=spread_duration)).split(".")[0]
    dep_status_text = "✅" if str(symbol_info[17]).lower() in ['есть'] else "❌"
    with_status_text = "✅" if str(symbol_info[18]).lower() in ['есть'] else "❌"
    ask_exchange_url = exchange_urls[symbol_info[2]]["spot_template"].format(split_symbol(symbol_info[0]))
    ask_withdraw_url = exchange_urls[symbol_info[2]]["withdraw"].format(split_symbol(symbol_info[0]))

    bid_exchange_url = exchange_urls[symbol_info[1]]["spot_template"].format(split_symbol(symbol_info[0]))
    bid_deposit_url = exchange_urls[symbol_info[1]]["deposit"].format(split_symbol(symbol_info[0]))
    with_percent = symbol_info[20] if symbol_info[20] != '0%' else 'Нет'

    # Transfer speed estimate
    speed = get_transfer_speed(symbol_info[6])
    speed_line = f"\n⏱ Время перевода: {speed['label']}"
    if speed.get('confirmations'):
        speed_line += f" ({symbol_info[6]}, {speed['confirmations']} подтв.)"

    message_obj = await bot.send_message(callback.from_user.id, f"""
⚠ {symbol_info[0]}: {symbol_info[2]} -> {symbol_info[1]} {symbol_info[9]:.2f} + {symbol_info[19]:.2f} USDT ({symbol_info[19]/ symbol_info[9] * 100:.2f})%

📙 | <a href="{ask_exchange_url}">{symbol_info[2]}</a> | <a href="{ask_withdraw_url}">Вывод</a> {with_status_text}
Цена: {symbol_info[11]:.12f}
Объем: {symbol_info[9]:.2f}, {symbol_info[8]}, {symbol_info[10]} ордеров
Комиссия: {symbol_info[7]:.2f}

📕 | <a href="{bid_exchange_url}">{symbol_info[1]}</a> | <a href="{bid_deposit_url}">Ввод</a> {dep_status_text}
Цена: {symbol_info[16]:.12f}
Объем: {symbol_info[14]:.2f} , {symbol_info[13]}, {symbol_info[15]} ордеров
Комиссия: {symbol_info[12]:.2f}

Сеть перевода: {symbol_info[6]} / {symbol_info[5]:.2f} USDT ({symbol_info[4]:.4f})
Все комиссии : {symbol_info[12] + symbol_info[7] + symbol_info[5]:.4f} USDT
Время жизни спреда: <b>{spread_duration_formatted}</b> ⏱{speed_line}

Доп.комиссия: {with_percent}  
Чистый спред: <b>{symbol_info[19]:.2f} USDT ({symbol_info[19]/ symbol_info[9] * 100:.2f})%</b> """, reply_markup=keyboard, parse_mode='HTML')
    await state.update_data(spread_message_ids={code: message_obj.message_id})


# ═══════════════════════════════════════════════════════════════════
#  Spread Recalculation
# ═══════════════════════════════════════════════════════════════════

async def recalculate_spread(symbol, user_id, state: FSMContext):
    data = await state.get_data()
    message_id = data.get('spread_message_ids', {}).get(symbol)
    symbol_info = await asyncio.to_thread(select_from, symbol)
    if symbol_info is None:
        return
    net_fee = {'dep_status': symbol_info[17], 'with_status': symbol_info[18], 'network': symbol_info[6]}
    keyboard = generate_restart_keyboard(symbol)

    settings = await get_user_settings(db_pool, user_id)

    if message_id:
        await bot.edit_message_text(
            chat_id=user_id,
            message_id=message_id,
            text="Пересчитываем...",
            reply_markup=keyboard,
            parse_mode='HTML'
        )
    check_status = await calculate_required_volume(
        exchanges[symbol_info[1]], exchanges[symbol_info[2]], symbol,
        settings['min_volume'], settings['max_volume'], taker_fees,
        symbol_info[4], symbol_info[5], net_fee, 2, settings['min_spread_percent']
    )
    if check_status['status']:
        spread_duration = time.time() - symbol_info[3]
        spread_duration_formatted = str(timedelta(seconds=spread_duration)).split(".")[0]
        dep_status_text = "✅" if str(check_status['dep_status']).lower() in ['есть'] else "❌"
        with_status_text = "✅" if str(check_status['with_status']).lower() in ['есть'] else "❌"
        ask_exchange_url = exchange_urls[symbol_info[2]]["spot_template"].format(split_symbol(symbol))
        ask_withdraw_url = exchange_urls[symbol_info[2]]["withdraw"].format(split_symbol(symbol))

        bid_exchange_url = exchange_urls[symbol_info[1]]["spot_template"].format(split_symbol(symbol))
        bid_deposit_url = exchange_urls[symbol_info[1]]["deposit"].format(split_symbol(symbol))
        with_percent = symbol_info[20] if symbol_info[20] != '0%' else 'Нет'

        # Transfer speed estimate
        speed = get_transfer_speed(net_fee['network'])
        speed_line = f"\n⏱ Время перевода: {speed['label']}"
        if speed.get('confirmations'):
            speed_line += f" ({net_fee['network']}, {speed['confirmations']} подтв.)"

        spread_message = f"""
⚠ {symbol}: {symbol_info[2]} -> {symbol_info[1]} {check_status['ask_amount']:.2f} + {check_status['spread']:.2f} USDT ({check_status['percent']:.2f})%
                                       
📙 | <a href="{ask_exchange_url}">{symbol_info[2]}</a> | <a href="{ask_withdraw_url}">Вывод</a> {with_status_text}
Цена: {await format_price(check_status['ask_avg_price'])}
Объем: {check_status['ask_amount']:.2f}, {check_status['ask_coins']}, {check_status['ask_orders_num']} ордеров
Комиссия: {check_status['fee_ask']:.2f}
                                        
📕 | <a href="{bid_exchange_url}">{symbol_info[1]}</a> | <a href="{bid_deposit_url}">Ввод</a> {dep_status_text}
Цена: {await format_price(check_status['bid_avg_price'])}
Объем: {check_status['bid_amount']:.2f} , {check_status['bid_coins']}, {check_status['bid_orders_num']} ордеров
Комиссия: {check_status['fee_bid']:.2f}
                       
Сеть перевода: {net_fee['network']} / {symbol_info[5]:.2f} USDT ({symbol_info[4]:.4f})
Все комиссии : {check_status['fee_bid'] + check_status['fee_ask'] + symbol_info[5]:.4f} USDT
Время жизни спреда: <b>{spread_duration_formatted}</b> ⏱{speed_line}

Доп.комиссия: {with_percent}                        
Чистый спред: <b>{check_status['spread']:.2f} USDT ({check_status['percent']:.2f})%</b> """
        await asyncio.to_thread(update_spread, 
            symbol,
            check_status['fee_ask'], check_status['ask_coins'], check_status['ask_amount'],
            check_status['ask_orders_num'], check_status['ask_avg_price'],
            check_status['fee_bid'],
            check_status['bid_coins'], check_status['bid_amount'],
            check_status['bid_orders_num'],
            check_status['bid_avg_price'], check_status['dep_status'],
            check_status['with_status'],
            check_status['spread']
        )
        if message_id:
            await bot.edit_message_text(
                chat_id=user_id,
                message_id=message_id,
                text=spread_message,
                reply_markup=keyboard,
                parse_mode='HTML'
            )
        else:
            await bot.send_message(user_id, spread_message, parse_mode='HTML')
    else:
        # Record spread end in history before deleting
        await record_spread_end(db_pool, symbol, time.time())
        await asyncio.to_thread(delete_spread, symbol)
        if message_id:
            await bot.edit_message_text(
                chat_id=user_id,
                message_id=message_id,
                text=f"Спред {symbol} исчез."
            )
        else:
            await bot.send_message(user_id, f"Спред {symbol} исчез.")

async def recalculate_allspreads(symbol, user_id, state: FSMContext, min_volume, max_volume, min_spread_percent):
    symbol_info = await asyncio.to_thread(select_from, symbol)
    if symbol_info is None:
        return
    net_fee = {'dep_status': symbol_info[17], 'with_status': symbol_info[18], 'network': symbol_info[6]}
    check_status = await calculate_required_volume(exchanges[symbol_info[1]], exchanges[symbol_info[2]], symbol, min_volume, max_volume, taker_fees, symbol_info[4], symbol_info[5], net_fee, 2, min_spread_percent)
    if check_status['status']:
        await asyncio.to_thread(update_spread, 
            symbol,
            check_status['fee_ask'], check_status['ask_coins'], check_status['ask_amount'],
            check_status['ask_orders_num'], check_status['ask_avg_price'],
            check_status['fee_bid'],
            check_status['bid_coins'], check_status['bid_amount'],
            check_status['bid_orders_num'],
            check_status['bid_avg_price'], check_status['dep_status'],
            check_status['with_status'],
            check_status['spread']
        )
    else:
        await record_spread_end(db_pool, symbol, time.time())
        await asyncio.to_thread(delete_spread, symbol)

async def format_price(price):
  return f"{price:.15f}" if price < 0.01 else f"{price:.5f}"


# ═══════════════════════════════════════════════════════════════════
#  Main Coin Processing (with all new features integrated)
# ═══════════════════════════════════════════════════════════════════

async def process_coin(symbol, exchanges, best_bid, best_ask, pool, min_volume, max_volume, taker_fees, min_spread_percent):
    if (best_bid['price'] - best_ask['price']) / best_ask['price'] * 100 >= 1 and (best_bid['price'] - best_ask['price']) / best_ask['price'] * 100 <= 1000:
        net_fee = await get_network_and_fee_info(exchanges, symbol, best_bid['exchange_name'], best_ask['exchange_name'])
        if net_fee['buy_fee'] == None:
            return None
        if str(net_fee['dep_status']).lower() not in ['1', 'true', 'есть'] or str(net_fee['with_status']).lower() not in ['1', 'true', 'есть']:
            return None
        if net_fee['add_with_percent'] != '0%':
            await blacklisted_coins(symbol, net_fee['add_with_percent'])
            return None
        check_status = await calculate_required_volume(exchanges[best_bid['exchange_name']], exchanges[best_ask['exchange_name']], symbol, min_volume, max_volume, taker_fees, net_fee['buy_fee'], float(net_fee['buy_fee']) * best_bid['price'], net_fee, 2, min_spread_percent)
        if check_status['status']:
            is_spread = await asyncio.to_thread(get_spreads)
            dep_status_text = "✅" if str(check_status['dep_status']).lower() in ['1', 'true', 'есть'] else "❌"
            with_status_text = "✅" if str(check_status['with_status']).lower() in ['1', 'true', 'есть'] else "❌"
            ask_exchange_url = exchange_urls[best_ask['exchange_name']]["spot_template"].format(split_symbol(symbol))
            ask_withdraw_url = exchange_urls[best_ask['exchange_name']]["withdraw"].format(split_symbol(symbol))

            bid_exchange_url = exchange_urls[best_bid['exchange_name']]["spot_template"].format(split_symbol(symbol))
            bid_deposit_url = exchange_urls[best_bid['exchange_name']]["deposit"].format(split_symbol(symbol))
            with_percent = net_fee['add_with_percent'] if net_fee['add_with_percent'] != '0%' else 'Нет'

            # Transfer speed estimate
            speed = get_transfer_speed(net_fee.get('network'))
            speed_line = f"\n⏱ Время перевода: {speed['label']}"
            if speed.get('confirmations'):
                speed_line += f" ({net_fee['network']}, {speed['confirmations']} подтв.)"

            # Network congestion warning
            congestion_line = ""
            network_name = net_fee.get('network', '')
            if network_congestion_monitor.is_network_congested(network_name):
                cong = network_congestion_monitor.get_network_congestion(network_name)
                gas = cong.get('gas_price_gwei')
                avg = cong.get('avg_gas_price_gwei')
                if gas and avg:
                    congestion_line = f"\n⚠️ Сеть {network_name} перегружена! Gas: {gas:.0f} Gwei (норма: {avg})"

            # Risk analysis
            risk_flags = await analyze_risk(
                symbol, best_bid, best_ask, exchanges,
                pool=pool,
                exchange_monitor=exchange_status_monitor,
                network_monitor=network_congestion_monitor,
                network_name=network_name
            )
            risk_text = format_risk_warnings(risk_flags)
            risk_score = get_risk_score(risk_flags)
            risk_prefix = "🚨 " if risk_score > 0.8 else ""

            spread_message = f"""
{risk_prefix}⚠ {symbol}: {best_ask['exchange_name']} -> {best_bid['exchange_name']} {check_status['ask_amount']:.2f} + {check_status['spread']:.2f} USDT ({check_status['percent']:.2f})%

📙 | <a href="{ask_exchange_url}">{best_ask['exchange_name']}</a> | <a href="{ask_withdraw_url}">Вывод</a> {with_status_text}
Цена: {await format_price(check_status['ask_avg_price'])}
Объем: {check_status['ask_amount']:.2f}, {check_status['ask_coins']}, {check_status['ask_orders_num']} ордеров
Комиссия: {check_status['fee_ask']:.2f}

📕 | <a href="{bid_exchange_url}">{best_bid['exchange_name']}</a> | <a href="{bid_deposit_url}">Ввод</a> {dep_status_text}
Цена: {await format_price(check_status['bid_avg_price'])}
Объем: {check_status['bid_amount']:.2f} , {check_status['bid_coins']}, {check_status['bid_orders_num']} ордеров
Комиссия: {check_status['fee_bid']:.2f}

Сеть перевода: {net_fee['network']} / {float(net_fee['buy_fee']) * best_bid['price']:.2f} USDT ({net_fee['buy_fee']:.4f})
Все комиссии : {check_status['fee_bid'] + check_status['fee_ask'] + (float(net_fee['buy_fee']) * best_bid['price']):.4f} USDT{speed_line}{congestion_line}

Доп.комиссия: {with_percent}
Чистый спред: <b>{check_status['spread']:.2f} USDT ({check_status['percent']:.2f})%</b>{risk_text} """

            # Broadcast to subscribers with per-user filtering
            subscribers = await get_subscribers(pool)
            if not subscribers:
                subscribers = [ADMIN_USER_ID]

            if is_spread:
                found = False
                for existing_spread in is_spread:
                    if symbol == existing_spread[0]:
                        found = True
                        await asyncio.to_thread(update_spread, 
                            symbol,
                            check_status['fee_ask'], check_status['ask_coins'], check_status['ask_amount'],
                            check_status['ask_orders_num'], check_status['ask_avg_price'],
                            check_status['fee_bid'],
                            check_status['bid_coins'], check_status['bid_amount'],
                            check_status['bid_orders_num'],
                            check_status['bid_avg_price'], check_status['dep_status'],
                            check_status['with_status'],
                            check_status['spread']
                        )
                if not found:
                    for sub_id in subscribers:
                        try:
                            if await _should_send_to_user(pool, sub_id, symbol,
                                                         check_status, best_bid, best_ask):
                                await bot.send_message(sub_id, spread_message, parse_mode='HTML')
                        except Exception as e:
                            logging.warning(f"Failed to send to {sub_id}: {e}")
                    cur_time = time.time()
                    await asyncio.to_thread(insert_spread, 
                        symbol, best_bid['exchange_name'], best_ask['exchange_name'], cur_time,
                        net_fee['buy_fee'], float(net_fee['buy_fee']) * best_bid['price'],
                        net_fee['network'],
                        check_status['fee_ask'], check_status['ask_coins'], check_status['ask_amount'],
                        check_status['ask_orders_num'], check_status['ask_avg_price'],
                        check_status['fee_bid'],
                        check_status['bid_coins'], check_status['bid_amount'],
                        check_status['bid_orders_num'],
                        check_status['bid_avg_price'], check_status['dep_status'],
                        check_status['with_status'],
                        check_status['spread'],
                        net_fee['add_with_percent']
                    )
            else:
                for sub_id in subscribers:
                    try:
                        if await _should_send_to_user(pool, sub_id, symbol,
                                                     check_status, best_bid, best_ask):
                            await bot.send_message(sub_id, spread_message, parse_mode='HTML')
                    except Exception as e:
                        logging.warning(f"Failed to send to {sub_id}: {e}")
                cur_time = time.time()
                await asyncio.to_thread(insert_spread, 
                    symbol, best_bid['exchange_name'], best_ask['exchange_name'], cur_time,
                    net_fee['buy_fee'], float(net_fee['buy_fee']) * best_bid['price'],
                    net_fee['network'],
                    check_status['fee_ask'], check_status['ask_coins'], check_status['ask_amount'],
                    check_status['ask_orders_num'], check_status['ask_avg_price'],
                    check_status['fee_bid'],
                    check_status['bid_coins'], check_status['bid_amount'],
                    check_status['bid_orders_num'],
                    check_status['bid_avg_price'], check_status['dep_status'],
                    check_status['with_status'],
                    check_status['spread'],
                    net_fee['add_with_percent']
                )
        else:
            is_spread = await asyncio.to_thread(get_spreads)
            if is_spread:
                found = False
                for existing_spread in is_spread:
                    if symbol == existing_spread[0]:
                        found = True
                        # Record spread end before deleting
                        await record_spread_end(pool, symbol, time.time())
                        await asyncio.to_thread(delete_spread, symbol)
                        break


async def _should_send_to_user(pool, user_id, symbol, check_status, best_bid, best_ask):
    """
    Decide whether to send a spread alert to a specific user based on their settings.
    Watchlist coins always pass. Otherwise, check exchange filters and spread threshold.
    """
    try:
        # Watchlist coins always get sent
        if await is_in_watchlist(pool, user_id, symbol):
            return True

        settings = await get_user_settings(pool, user_id)

        # Check exchange filters
        user_exchanges = await get_user_exchanges(pool, user_id)
        bid_ex = best_bid.get('exchange_name', '')
        ask_ex = best_ask.get('exchange_name', '')
        if bid_ex not in user_exchanges or ask_ex not in user_exchanges:
            return False

        # Check spread threshold
        user_min_pct = settings.get('min_spread_percent', DEFAULT_MIN_SPREAD_PERCENT)
        spread_pct = check_status.get('percent', 0)
        if spread_pct < user_min_pct:
            return False

        return True
    except Exception as e:
        logging.warning(f"Error checking user filters for {user_id}: {e}")
        return True  # On error, send anyway


SCAN_BATCH_SIZE = 20

async def _send_dex_alert(spread):
    """Push a DEX↔CEX spread alert to all subscribers."""
    if not spread:
        return

    symbol = spread.get('symbol', '?')
    msg = format_dex_spread_message(symbol, spread)

    subscribers = await get_subscribers(db_pool)
    if not subscribers:
        subscribers = [ADMIN_USER_ID]
    for sub_id in subscribers:
        try:
            settings = await get_user_settings(db_pool, sub_id)
            user_min_pct = settings.get('min_spread_percent', DEFAULT_MIN_SPREAD_PERCENT)
            if spread.get('net_percent', 0) < user_min_pct:
                continue
            await bot.send_message(sub_id, msg, parse_mode='HTML',
                                   disable_web_page_preview=True)
        except Exception as e:
            logging.warning(f"Failed to send DEX alert to {sub_id}: {e}")


async def main():
    global db_pool
    async with asyncpg.create_pool(DATABASE_URL) as pool:
        db_pool = pool
        await ensure_subscribers_table(pool)
        await ensure_spread_history_table(pool)
        await ensure_user_tables(pool)
        await add_subscriber(pool, ADMIN_USER_ID)

        # Initialize WebSocket manager
        orderbook_manager.set_ws_exchanges(ws_exchanges)
        orderbook_manager.start()

        # Initialize exchange status monitor
        exchange_status_monitor.set_exchanges(exchanges)
        exchange_status_monitor.start()

        # Initialize network congestion monitor
        network_congestion_monitor.start()

        # Initialize DEX scanner
        dex_scanner.set_exchanges(exchanges)
        dex_scanner.set_alert_callback(_send_dex_alert)
        dex_scanner.start()

        while True:
            logging.info("Start Scanning")
            try:
                with open('filtered_coin_info.json', 'r') as f:
                    coin_info = json.load(f)
            except FileNotFoundError:
                logging.warning("filtered_coin_info.json not found. Run /update first.")
                await asyncio.sleep(10)
                continue

            async with pool.acquire() as conn:
                db_rows = await select_symbol_black(conn)

            # Build list of non-blacklisted symbols
            symbols_to_scan = []
            for symbol, exchange_availability in coin_info.items():
                is_blacklisted = any(symbol == row[0] for row in db_rows) if db_rows else False
                if is_blacklisted:
                    continue
                available = [name for name, avail in exchange_availability.items() if avail]
                if len(available) >= 2:
                    symbols_to_scan.append((symbol, available))

            # Subscribe to WebSocket streams for all symbols (background, non-blocking)
            for symbol, available in symbols_to_scan:
                for ex_name in available:
                    if ex_name in ws_exchanges:
                        await orderbook_manager.subscribe(ex_name, symbol)

            # Process symbols in parallel batches
            for i in range(0, len(symbols_to_scan), SCAN_BATCH_SIZE):
                batch = symbols_to_scan[i:i + SCAN_BATCH_SIZE]
                tasks = [scan_single_symbol(sym, avail, pool) for sym, avail in batch]
                await asyncio.gather(*tasks, return_exceptions=True)

            await asyncio.sleep(1)


async def scan_single_symbol(symbol, available_exchanges, pool):
    """Scan a single symbol across all available exchanges in parallel."""
    try:
        best_bid, best_ask = await fetch_orderbooks_parallel(
            exchanges, symbol, available_exchanges
        )
        if best_bid and best_ask:
            await process_coin(
                symbol, exchanges, best_bid, best_ask,
                pool, DEFAULT_MIN_VOLUME, DEFAULT_MAX_VOLUME,
                taker_fees, DEFAULT_MIN_SPREAD_PERCENT
            )
    except Exception as e:
        logging.error(f"Error scanning {symbol}: {e}")


async def main_with_bot():
    try:
        await asyncio.gather(
            main(),
            dp.start_polling(bot),
        )
    finally:
        await orderbook_manager.stop()
        await exchange_status_monitor.stop()
        await network_congestion_monitor.stop()
        await dex_scanner.stop()

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main_with_bot())