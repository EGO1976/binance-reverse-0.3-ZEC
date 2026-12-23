import asyncio
import os
import time
import math
import json
import aiohttp
import ccxt.async_support as ccxt
import uvicorn
from contextlib import asynccontextmanager
from fastapi import FastAPI

# ==============================================================================
# 🎛️ ПАНЕЛЬ УПРАВЛЕНИЯ ПАРАМЕТРАМИ БОТА (HEDGE MODE / USDC)
# ==============================================================================

SYMBOL_RAW = os.getenv('SYMBOL', 'ZEC/USDC:USDC').strip()
SYMBOL = SYMBOL_RAW
SYMBOL_DISPLAY = SYMBOL_RAW.split(':')[0] if ':' in SYMBOL_RAW else SYMBOL_RAW

LEVERAGE = int(os.getenv('LEVERAGE', 25))

BASE_ORDER_USDC_LONG = float(os.getenv('LONG_USDT_AMOUNT', 500.0))
BASE_ORDER_USDC_SHORT = float(os.getenv('SHORT_USDT_AMOUNT', 500.0))

GRID_LEVELS = 4

STATE_FILE = os.getenv('STATE_FILE', 'bot_state.json')
AUDIT_INTERVAL = float(os.getenv('AUDIT_INTERVAL', 30.0))

TAKER_FEE_RATE = float(os.getenv('TAKER_FEE_RATE', 0.0004))

PNL_POLL_INTERVAL_SEC = float(os.getenv('PNL_POLL_INTERVAL_SEC', 2.0))
PNL_MAX_WAIT_SEC = float(os.getenv('PNL_MAX_WAIT_SEC', 30.0))

SIX_DAYS_MS = 6 * 24 * 3600 * 1000


def get_base_usdc(side: str) -> float:
    return BASE_ORDER_USDC_LONG if side == 'LONG' else BASE_ORDER_USDC_SHORT


def get_grid_step_percent(step: int) -> float:
    if step == 1:
        return 5.0
    elif step == 2:
        return 10.0
    elif step == 3:
        return 15.0
    elif step == 4:
        return 30.0
    return 30.0


def get_step_usdc_volume(step: int, side: str) -> float:
    base = get_base_usdc(side)
    if step <= 1:
        return base
    elif step == 2:
        return base * 2.0
    elif step == 3:
        return base * 4.0
    elif step == 4:
        return base * 8.0
    return base * 8.0


WINNER_TAKE_PROFIT_PCT = 0.5

TELEGRAM_TOKEN = os.getenv('TELEGRAM_TOKEN', '').strip()
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID', '').strip()

import logging
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO').upper()
logging.basicConfig(level=getattr(logging, LOG_LEVEL, logging.INFO),
                    format='%(asctime)s | %(message)s')
logger = logging.getLogger("CCXT_USDC_HEDGE_BOT")


async def send_tg_message(session: aiohttp.ClientSession, text: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID or session is None or session.closed:
        print(f"💬 [TG Log]: {text}")
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        'chat_id': TELEGRAM_CHAT_ID,
        'text': text,
        'parse_mode': 'HTML',
        'disable_web_page_preview': True
    }
    try:
        async with session.post(url, json=payload, timeout=5) as resp:
            pass
    except Exception as e:
        print(f"❌ Ошибка Telegram: {e}")


class CCXTUsdcHedgeBot:
    def __init__(self):
        self.exchange = None
        self.market_info = None
        self.http_session = None
        self.is_running = True

        self.long_entry_price = 0.0
        self.short_entry_price = 0.0

        self.initial_long_entry = 0.0
        self.initial_short_entry = 0.0

        self.long_contracts_prev = 0.0
        self.short_contracts_prev = 0.0

        self.long_loser_step = 0
        self.short_loser_step = 0

        self.active_limit_orders = {}
        self.long_tp_order_id = None
        self.short_tp_order_id = None

        self.last_long_tp_time = 0.0
        self.last_short_tp_time = 0.0

        self.exec_lock = asyncio.Lock()

        self._known_grid_ids = {'LONG': None, 'SHORT': None}
        self._last_audit_time = 0.0

        self.long_entry_order_id = 0
        self.short_entry_order_id = 0
        self.long_avg_order_ids = []
        self.short_avg_order_ids = []

    # ============================ MESSAGE HELPERS ============================

    def _format_avg_message(self, side: str, step: int, avg: float,
                            contracts: float, source: str) -> str:
        """
        🆕 Унифицированный формат сообщения об усреднении.
        Все места (main_loop / race-guard / auto-detected) используют этот helper.
        """
        icon = "🟢" if side == "LONG" else "🔻"
        return (
            f"🎯 {icon} <b>[{SYMBOL_DISPLAY}] УСРЕДНЕНИЕ УРОВНЯ {step}/{GRID_LEVELS} ВЫПОЛНЕНО!</b>\n"
            f"Направление: {side} ({source})\n"
            f"Новая средняя: ${avg:,.2f} | Объём: {contracts}"
        )

    # ============================ STATE ============================

    def save_state(self):
        try:
            with open(STATE_FILE, 'w') as f:
                json.dump({
                    'long_entry_price': self.long_entry_price,
                    'short_entry_price': self.short_entry_price,
                    'initial_long_entry': self.initial_long_entry,
                    'initial_short_entry': self.initial_short_entry,
                    'long_loser_step': self.long_loser_step,
                    'short_loser_step': self.short_loser_step,
                    'long_entry_order_id': self.long_entry_order_id,
                    'short_entry_order_id': self.short_entry_order_id,
                    'long_avg_order_ids': self.long_avg_order_ids,
                    'short_avg_order_ids': self.short_avg_order_ids,
                }, f)
        except Exception as e:
            logger.error(f"⚠️ save_state: {e}")

    def load_state(self):
        try:
            if os.path.exists(STATE_FILE):
                with open(STATE_FILE) as f:
                    data = json.load(f)
                self.initial_long_entry = float(data.get('initial_long_entry', 0.0) or 0.0)
                self.initial_short_entry = float(data.get('initial_short_entry', 0.0) or 0.0)
                self.long_loser_step = int(data.get('long_loser_step', 0) or 0)
                self.short_loser_step = int(data.get('short_loser_step', 0) or 0)
                self.long_entry_order_id = int(data.get('long_entry_order_id', 0) or 0)
                self.short_entry_order_id = int(data.get('short_entry_order_id', 0) or 0)
                self.long_avg_order_ids = list(dict.fromkeys(
                    int(x) for x in (data.get('long_avg_order_ids') or []) if x
                ))
                self.short_avg_order_ids = list(dict.fromkeys(
                    int(x) for x in (data.get('short_avg_order_ids') or []) if x
                ))
                logger.info(f"📂 state загружен: L step={self.long_loser_step}, S step={self.short_loser_step}, "
                            f"L_oids=[{len(self.long_avg_order_ids)}], S_oids=[{len(self.short_avg_order_ids)}]")
        except Exception as e:
            logger.error(f"⚠️ load_state: {e}")

    def _infer_step_from_position(self, contracts: float, avg_entry: float, side: str) -> int:
        if avg_entry <= 0 or contracts <= 0:
            return 0
        base_usdc = get_base_usdc(side)
        base_qty = base_usdc / avg_entry
        if base_qty <= 0:
            return 0
        ratio = contracts / base_qty
        if ratio < 1.5:
            return 0
        if ratio < 3.0:
            return 1
        if ratio < 6.0:
            return 2
        if ratio < 12.0:
            return 3
        return 4

    def _infer_initial_entry(self, avg_entry: float, step: int) -> float:
        coef = {0: 1.0, 1: 0.9661, 2: 0.9273, 3: 0.8845, 4: 0.8}.get(step, 1.0)
        return avg_entry / coef if coef > 0 else avg_entry

    # ============================ INIT ============================

    def init_exchange(self):
        raw_key = os.getenv('BINANCE_API_KEY', '').strip().strip("'").strip('"')
        raw_secret = os.getenv('BINANCE_SECRET_KEY', '').strip().strip('"').strip("'")

        return ccxt.binanceusdm({
            'apiKey': raw_key,
            'secret': raw_secret,
            'enableRateLimit': True,
            'rateLimit': 300,
            'timeout': 10000,
            'adjustForTimeDifference': True,
            'recvWindow': 10000,
            'options': {
                'defaultType': 'future',
                'adjustForTimeDifference': True
            }
        })

    async def safe_close_exchange(self):
        if self.exchange:
            try:
                await self.exchange.close()
            except Exception:
                pass
            self.exchange = None
        if self.http_session and not self.http_session.closed:
            await self.http_session.close()

    async def initialize(self):
        if self.exchange is None:
            self.exchange = self.init_exchange()
        if self.http_session is None or self.http_session.closed:
            self.http_session = aiohttp.ClientSession()

        try:
            await self.exchange.load_time_difference()
            local_ms = int(time.time() * 1000)
            server_ms = await self.exchange.fetch_time()
            diff_ms = local_ms - server_ms
            logger.info(f"⏱️ Синхронизация времени: смещение {diff_ms} ms "
                        f"({'OK' if abs(diff_ms) < 10000 else '⚠️ БОЛЬШОЕ'})")
        except Exception as e:
            logger.warning(f"⚠️ load_time_difference: {e}")

        if self.market_info is None:
            markets = await self.exchange.load_markets()
            if SYMBOL in markets:
                self.market_info = markets[SYMBOL]
            else:
                raise KeyError(f"Символ {SYMBOL} не найден на бирже.")

        try:
            await self.exchange.set_leverage(LEVERAGE, SYMBOL)
            try:
                await self.exchange.set_margin_mode('CROSSED', SYMBOL)
            except Exception:
                pass
            await self.exchange.set_position_mode(hedged=True, symbol=SYMBOL)
        except Exception:
            pass

        logger.info(f"✅ Инициализация выполнена для {SYMBOL_DISPLAY}. Плечо {LEVERAGE}x CROSSED. "
                    f"LONG=${BASE_ORDER_USDC_LONG} | SHORT=${BASE_ORDER_USDC_SHORT}")

    # ============================ HELPERS ============================

    def round_amount(self, amount):
        try:
            precision = self.market_info.get('precision', {}).get('amount')
            if precision is not None:
                if isinstance(precision, int):
                    return round(amount, precision)
                elif isinstance(precision, float) and precision > 0:
                    precision_digits = abs(int(math.log10(precision)))
                    return round(amount, precision_digits)
            return float(self.exchange.amount_to_precision(SYMBOL, amount))
        except Exception:
            return round(amount, 3)

    def round_price(self, price):
        try:
            return float(self.exchange.price_to_precision(SYMBOL, price))
        except Exception:
            return round(price, 2)

    def calculate_qty_for_usdc(self, usdc_volume, price):
        if price <= 0:
            return 0.0

        raw_qty = usdc_volume / price
        precision = self.market_info.get('precision', {}).get('amount')
        digits = 3
        if isinstance(precision, int):
            digits = precision
        elif isinstance(precision, float) and precision > 0:
            digits = abs(int(math.log10(precision)))

        qty = round(raw_qty, digits)
        limits = self.market_info.get('limits', {})
        min_qty = limits.get('amount', {}).get('min', 0.001)
        if qty < min_qty:
            qty = round(min_qty, digits)

        return qty

    async def get_actual_position_entry_price(self, position_side):
        for _ in range(3):
            try:
                positions = await self.exchange.fetch_positions([SYMBOL])
                pos = next((p for p in positions if p['side'] == position_side.lower() and float(p['contracts']) > 0), None)
                if pos:
                    return float(pos['entryPrice']), float(pos['contracts'])
            except Exception as e:
                logger.error(f"Ошибка получения позиции {position_side}: {e}")
            await asyncio.sleep(0.15)
        return 0.0, 0.0

    async def _cancel_all_orders_for_side(self, side: str):
        try:
            fresh_orders = await self.exchange.fetch_open_orders(SYMBOL)
        except Exception as e:
            logger.warning(f"⚠️ fetch_open_orders для cancel_all ({side}): {e}")
            return

        canceled = 0
        for o in fresh_orders:
            ps = str(o.get('info', {}).get('positionSide', '')).upper()
            if ps != side:
                continue
            oid = str(o['id'])
            try:
                await self.exchange.cancel_order(oid, SYMBOL)
                canceled += 1
                logger.info(f"🧹 Отменён {ps} ордер {oid} (price={o.get('price')} size={o.get('amount')}) перед новым входом")
            except Exception as e:
                logger.warning(f"⚠️ cancel {oid}: {e}")

        if canceled > 0:
            logger.info(f"✅ Отменено {canceled} ордер(ов) {side} перед реопеном")
        else:
            logger.info(f"ℹ️ Нечего отменять для {side} (нет открытых ордеров)")

    # ============================ PnL ============================

    async def _fetch_trades_by_order(self, order_id, retries=4, start_hint_ms=None):
        if not order_id:
            return []
        raw_symbol = SYMBOL_DISPLAY.replace('/', '')

        for attempt in range(retries):
            try:
                trades = await self.exchange.fapiPrivateGetUserTrades({
                    'symbol': raw_symbol,
                    'orderId': int(order_id),
                    'limit': 1000,
                })
                if isinstance(trades, list) and trades:
                    logger.debug(f"✅ userTrades orderId={order_id}: {len(trades)} шт (primary)")
                    return trades
            except Exception as e:
                logger.debug(f"userTrades orderId={order_id} попытка {attempt+1}: {e}")
            await asyncio.sleep(0.5)

        if start_hint_ms is None:
            start_hint_ms = int(time.time() * 1000) - 15 * 60 * 1000
        try:
            window_trades = await self._fetch_trades_since(start_hint_ms, retries=2)
            matched = [t for t in window_trades
                       if int(t.get('orderId', 0) or 0) == int(order_id)]
            if matched:
                logger.info(f"💡 userTrades orderId={order_id}: {len(matched)} шт (fallback by time)")
                return matched
        except Exception as e:
            logger.debug(f"fallback by time для {order_id}: {e}")

        return []

    async def _fetch_trades_since(self, start_ms, retries=3):
        raw_symbol = SYMBOL_DISPLAY.replace('/', '')
        now_ms = int(time.time() * 1000)
        span = now_ms - start_ms

        if span <= SIX_DAYS_MS:
            for attempt in range(retries):
                try:
                    trades = await self.exchange.fapiPrivateGetUserTrades({
                        'symbol': raw_symbol,
                        'startTime': int(start_ms),
                        'limit': 1000,
                    })
                    if isinstance(trades, list):
                        return trades
                except Exception as e:
                    logger.debug(f"userTrades since={start_ms} попытка {attempt+1}: {e}")
                await asyncio.sleep(0.5)
            return []

        all_trades = []
        cursor = start_ms
        while cursor < now_ms:
            chunk_end = min(cursor + SIX_DAYS_MS, now_ms)
            for attempt in range(retries):
                try:
                    trades = await self.exchange.fapiPrivateGetUserTrades({
                        'symbol': raw_symbol,
                        'startTime': int(cursor),
                        'endTime': int(chunk_end),
                        'limit': 1000,
                    })
                    if isinstance(trades, list):
                        all_trades.extend(trades)
                        break
                except Exception as e:
                    logger.debug(f"userTrades chunk попытка {attempt+1}: {e}")
                    await asyncio.sleep(0.5)
            cursor = chunk_end
        return all_trades

    async def _fetch_commission_income(self, start_ms, end_ms, retries=2):
        raw_symbol = SYMBOL_DISPLAY.replace('/', '')
        total_fee = 0.0
        total_count = 0
        cursor = int(start_ms)
        end_ms = int(end_ms)

        while cursor < end_ms:
            chunk_end = min(cursor + SIX_DAYS_MS, end_ms)
            for attempt in range(retries):
                try:
                    income = await self.exchange.fapiPrivateGetIncome({
                        'symbol': raw_symbol,
                        'incomeType': 'COMMISSION',
                        'startTime': cursor,
                        'endTime': chunk_end,
                        'limit': 1000,
                    })
                    if isinstance(income, list):
                        for item in income:
                            total_fee += abs(float(item.get('income', 0) or 0))
                            total_count += 1
                        break
                except Exception as e:
                    logger.debug(f"income chunk попытка {attempt+1}: {e}")
                    await asyncio.sleep(0.3)
            cursor = chunk_end + 1

        if total_count > 0:
            logger.info(f"💡 Commission income: {total_count} записей | fee={total_fee:.6f}")
        return total_fee

    async def fetch_tp_pnl(self, tp_order_id=None, side=None,
                           fallback_entry_notional=0.0,
                           new_entry_order_id=None, new_entry_notional=0.0,
                           tp_start_hint_ms=None,
                           target_entry_qty=0.0,
                           entry_order_id=0,
                           avg_order_ids=None):
        result = {
            'gross': 0.0, 'entry_fee': 0.0, 'close_fee': 0.0,
            'fee': 0.0, 'net': 0.0, 'balance': 0.0, 'source': 'none',
            'exit_price': 0.0, 'exit_qty': 0.0,
            'entry_fee_estimated': False,
            'new_entry_fee': 0.0, 'new_entry_fee_estimated': False,
        }

        try:
            bal = await self.exchange.fetch_balance()
            result['balance'] = float(bal.get('USDC', {}).get('total', 0.0) or 0.0)
        except Exception:
            pass

        if not tp_order_id:
            logger.error("❌ fetch_tp_pnl: tp_order_id is None")
            return result

        tp_trades = await self._fetch_trades_by_order(tp_order_id, start_hint_ms=tp_start_hint_ms)
        if not tp_trades:
            logger.error(f"❌ userTrades пусты для TP order {tp_order_id}")
            result['source'] = 'no_tp_trades'
            return result

        total_qty, total_notional = 0.0, 0.0
        tp_times = []

        for t in tp_trades:
            result['gross'] += float(t.get('realizedPnl', 0) or 0)
            result['close_fee'] += abs(float(t.get('commission', 0) or 0))
            q = abs(float(t.get('qty', 0) or 0))
            p = float(t.get('price', 0) or 0)
            total_qty += q
            total_notional += q * p
            if t.get('time'):
                tp_times.append(int(t['time']))

        if total_qty > 0:
            result['exit_price'] = total_notional / total_qty
            result['exit_qty'] = total_qty

        logger.info(f"✅ TP trades: {len(tp_trades)} шт | "
                    f"gross={result['gross']:+.6f} | close_fee={result['close_fee']:.6f} (maker=0 ✓)")

        if side not in ('LONG', 'SHORT'):
            logger.warning(f"⚠️ side={side} — entry_fee не считаем")
        else:
            if entry_order_id > 0 or (avg_order_ids and len(avg_order_ids) > 0):
                all_oids = []
                if entry_order_id > 0:
                    all_oids.append(int(entry_order_id))
                if avg_order_ids:
                    all_oids.extend([int(x) for x in avg_order_ids])
                all_oids = list(dict.fromkeys(all_oids))
                logger.info(f"🔍 Entry fees by orderIds ({side}): {all_oids}")

                for oid in all_oids:
                    trades_for_oid = await self._fetch_trades_by_order(oid, retries=3)
                    for t in trades_for_oid:
                        result['entry_fee'] += abs(float(t.get('commission', 0) or 0))

                if result['entry_fee'] > 0:
                    logger.info(f"✅ Entry fees by orderIds: {len(all_oids)} ордеров | "
                                f"entry_fee={result['entry_fee']:.6f}")
                else:
                    logger.warning(f"⚠️ userTrades по orderIds вернули 0 commission — "
                                   f"fallback walk-back")

            if result['entry_fee'] == 0:
                earliest_tp_ms = min(tp_times) if tp_times else int(time.time() * 1000)
                entry_side = 'BUY' if side == 'LONG' else 'SELL'

                entry_block = []
                used_window_days = None
                for window_days in (7, 14, 30):
                    start_ms = earliest_tp_ms - window_days * 24 * 3600 * 1000
                    trades = await self._fetch_trades_since(start_ms)
                    if not trades:
                        continue

                    filtered = [
                        t for t in trades
                        if str(t.get('positionSide', '')).upper() == side
                        and str(t.get('side', '')).upper() == entry_side
                        and int(t.get('time', 0) or 0) < earliest_tp_ms
                    ]
                    if not filtered:
                        continue

                    filtered.sort(key=lambda t: int(t.get('time', 0) or 0), reverse=True)

                    current_block = []
                    last_ms = None
                    total_qty_walk = 0.0
                    for t in filtered:
                        t_ms = int(t.get('time', 0) or 0)
                        t_qty = abs(float(t.get('qty', 0) or 0))
                        if last_ms is not None and (last_ms - t_ms) >= 3600 * 1000:
                            break
                        current_block.append(t)
                        total_qty_walk += t_qty
                        last_ms = t_ms
                        if target_entry_qty > 0 and total_qty_walk >= target_entry_qty * 0.99:
                            break

                    if current_block:
                        entry_block = current_block
                        used_window_days = window_days
                        break

                if entry_block:
                    total_qty_from_walk = sum(abs(float(t.get('qty', 0) or 0)) for t in entry_block)
                    if target_entry_qty > 0 and total_qty_from_walk > target_entry_qty * 1.5:
                        logger.warning(
                            f"⚠️ Walk-back grabbed {total_qty_from_walk:.4f} ct vs "
                            f"позиция {target_entry_qty:.4f} ct — отбрасываем"
                        )
                        entry_block = []

                if entry_block:
                    for t in entry_block:
                        result['entry_fee'] += abs(float(t.get('commission', 0) or 0))
                    logger.info(f"✅ Entry trades (walk-back): {len(entry_block)} шт (окно {used_window_days}д) | "
                                f"entry_fee={result['entry_fee']:.6f}")

                    if result['entry_fee'] == 0:
                        entry_times = [int(t.get('time', 0) or 0) for t in entry_block if t.get('time')]
                        if entry_times:
                            en_min = min(entry_times) - 60000
                            en_max = max(entry_times) + 60000
                            fallback_en = await self._fetch_commission_income(en_min, en_max)
                            if fallback_en > 0:
                                result['entry_fee'] = fallback_en
                                logger.info(f"💡 entry_fee через income: {fallback_en:.6f}")
                else:
                    logger.warning("⚠️ Walk-back не дал результата")

            if result['entry_fee'] == 0 and fallback_entry_notional > 0:
                estimate = fallback_entry_notional * TAKER_FEE_RATE
                result['entry_fee'] = estimate
                result['entry_fee_estimated'] = True
                logger.warning(f"⚠️ entry_fee оценочно (base ${fallback_entry_notional:.2f} × "
                               f"{TAKER_FEE_RATE*100:.2f}% taker, grid=maker) = {estimate:.6f} USDC")

        if new_entry_order_id:
            new_trades = await self._fetch_trades_by_order(new_entry_order_id, retries=3)
            if new_trades:
                for t in new_trades:
                    result['new_entry_fee'] += abs(float(t.get('commission', 0) or 0))
                logger.info(f"💡 Fee нового входа (order {new_entry_order_id}): "
                            f"{result['new_entry_fee']:.6f}")
            if result['new_entry_fee'] == 0 and new_entry_notional > 0:
                result['new_entry_fee'] = new_entry_notional * TAKER_FEE_RATE
                result['new_entry_fee_estimated'] = True
                logger.warning(f"⚠️ new_entry_fee оценочно: {new_entry_notional:.2f} × "
                               f"{TAKER_FEE_RATE*100:.2f}% = {result['new_entry_fee']:.6f}")
        elif new_entry_notional > 0:
            result['new_entry_fee'] = new_entry_notional * TAKER_FEE_RATE
            result['new_entry_fee_estimated'] = True
            logger.warning(f"⚠️ new_entry_fee оценочно (без orderId): "
                           f"{new_entry_notional:.2f} × {TAKER_FEE_RATE*100:.2f}% = "
                           f"{result['new_entry_fee']:.6f}")

        result['fee'] = result['entry_fee'] + result['close_fee']
        result['net'] = result['gross'] - result['fee']
        result['source'] = 'rest_userTrades'

        logger.info(f"💰 PnL: gross={result['gross']:+.6f} | "
                    f"entry_fee={result['entry_fee']:.6f} | "
                    f"close_fee={result['close_fee']:.6f} (maker) | "
                    f"fee_tp={result['fee']:.6f} | net_tp={result['net']:+.6f} | "
                    f"new_entry_fee={result['new_entry_fee']:.6f} USDC")

        return result

    # ============================ ADAPTIVE PnL REPORT ============================

    async def _delayed_pnl_report(self, tp_order_id, side, step_desc,
                                  fallback_entry_notional, new_entry_order_id,
                                  new_entry_notional, entry_price, contracts,
                                  base_usdc_for_side, tp_detected_at_ms=None,
                                  target_entry_qty=0.0,
                                  entry_order_id=0, avg_order_ids=None):
        start = time.time()
        tp_trades = None
        tp_start_hint = (tp_detected_at_ms - 60_000) if tp_detected_at_ms else None

        while time.time() - start < PNL_MAX_WAIT_SEC:
            try:
                tp_trades = await self._fetch_trades_by_order(
                    tp_order_id, retries=1, start_hint_ms=tp_start_hint)
                if tp_trades:
                    waited = time.time() - start
                    logger.info(f"💡 PnL-данные готовы через {waited:.1f}с "
                                f"(order {tp_order_id})")
                    break
            except Exception as e:
                logger.debug(f"poll tp_trades: {e}")

            waited = time.time() - start
            logger.debug(f"⏳ ждём индексации userTrades... {waited:.1f}с / {PNL_MAX_WAIT_SEC}с")
            await asyncio.sleep(PNL_POLL_INTERVAL_SEC)

        if not tp_trades:
            logger.warning(f"⚠️ userTrades не появились за {PNL_MAX_WAIT_SEC}с "
                           f"для order {tp_order_id}")
            await send_tg_message(self.http_session,
                f"⚠️ <b>[{SYMBOL_DISPLAY}] PnL не получен</b>\n"
                f"Binance не отдал данные по TP order {tp_order_id} "
                f"за {PNL_MAX_WAIT_SEC}с.\n"
                f"Направление: {side} | Новый вход: ${entry_price:,.2f}")
            return

        try:
            details = await self.fetch_tp_pnl(
                tp_order_id,
                side=side,
                fallback_entry_notional=fallback_entry_notional,
                new_entry_order_id=new_entry_order_id,
                new_entry_notional=new_entry_notional,
                tp_start_hint_ms=tp_start_hint,
                target_entry_qty=target_entry_qty,
                entry_order_id=entry_order_id,
                avg_order_ids=avg_order_ids,
            )
            pnl_pct = (details['net'] / base_usdc_for_side * 100.0) if base_usdc_for_side > 0 else 0.0

            fee_note = ""
            if details['source'] == 'no_tp_trades':
                fee_note = " ⚠️ (Binance задерживает)"
            elif details['entry_fee_estimated']:
                fee_note = " ⚠️ (entry оценочно)"

            close_fee_str = f"{details['close_fee']:.4f}"
            if details['close_fee'] == 0:
                close_fee_str += " maker"

            new_fee_note = " ⚠️ оценка" if details['new_entry_fee_estimated'] else ""

            await send_tg_message(self.http_session,
                f"✅ <b>ТЕЙК-ПРОФИТ ({SYMBOL_DISPLAY})</b> [{step_desc}]\n"
                f"Направление: {side}\n"
                f"💰 Net PnL (TP): <b>{details['net']:+.2f} USDC ({pnl_pct:+.2f}%)</b>{fee_note}\n"
                f"📊 Gross: {details['gross']:+.2f} | Fee TP: {details['fee']:.4f} "
                f"(entry {details['entry_fee']:.4f} + close {close_fee_str})\n"
                f"💳 Баланс: {details['balance']:.2f} USDC\n"
                f"🔄 Новый вход: ${entry_price:,.2f} | Объём: {contracts}\n"
                f"💸 Fee нового входа: {details['new_entry_fee']:.4f}{new_fee_note}")
        except Exception as e:
            logger.error(f"❌ delayed_pnl_report для {tp_order_id}: {e}")

    # ============================ AUDIT ============================

    async def audit_and_sync_all_orders(self, open_orders=None, positions=None,
                                        mode="runtime", full_check_sides=None):
        full_check = (mode == "deploy")

        if full_check_sides is not None:
            full_check_long = full_check and ('LONG' in full_check_sides)
            full_check_short = full_check and ('SHORT' in full_check_sides)
        else:
            full_check_long = full_check
            full_check_short = full_check

        try:
            if open_orders is None:
                open_orders = await self.exchange.fetch_open_orders(SYMBOL)
            if positions is None:
                positions = await self.exchange.fetch_positions([SYMBOL])

            long_pos = next((p for p in positions if p['side'] == 'long' and float(p['contracts']) > 0), None)
            short_pos = next((p for p in positions if p['side'] == 'short' and float(p['contracts']) > 0), None)

            tp_long, tp_short = None, None
            grids_long, grids_short = {}, {}

            for o in open_orders:
                ps = str(o.get('info', {}).get('positionSide', '')).upper()
                sd = str(o['side']).upper()
                if ps == 'LONG' and sd == 'SELL':
                    tp_long = o
                elif ps == 'SHORT' and sd == 'BUY':
                    tp_short = o
                elif ps == 'LONG' and sd == 'BUY':
                    grids_long[str(o['id'])] = o
                elif ps == 'SHORT' and sd == 'SELL':
                    grids_short[str(o['id'])] = o

            SIZE_TOL = 0.03
            PRICE_TOL = 0.003

            def size_mismatch(order, expected_qty):
                try:
                    actual = float(order.get('amount') or 0)
                    if expected_qty <= 0 or actual <= 0:
                        return True
                    return abs(actual - expected_qty) / expected_qty > SIZE_TOL
                except Exception:
                    return True

            def price_mismatch(order, expected_price):
                try:
                    actual = float(order.get('price') or 0)
                    if expected_price <= 0 or actual <= 0:
                        return True
                    return abs(actual - expected_price) / expected_price > PRICE_TOL
                except Exception:
                    return True

            if not long_pos:
                for oid in list(grids_long.keys()) + ([str(tp_long['id'])] if tp_long else []):
                    try:
                        await self.exchange.cancel_order(oid, SYMBOL)
                    except Exception:
                        pass
                self.long_tp_order_id = None
                self._known_grid_ids['LONG'] = None
                grids_long.clear()
            if not short_pos:
                for oid in list(grids_short.keys()) + ([str(tp_short['id'])] if tp_short else []):
                    try:
                        await self.exchange.cancel_order(oid, SYMBOL)
                    except Exception:
                        pass
                self.short_tp_order_id = None
                self._known_grid_ids['SHORT'] = None
                grids_short.clear()

            self.active_limit_orders.clear()

            # ===================== LONG =====================
            if long_pos:
                l_contracts = float(long_pos['contracts'])
                l_entry = float(long_pos['entryPrice'])

                if tp_long and size_mismatch(tp_long, l_contracts):
                    try:
                        await self.exchange.cancel_order(str(tp_long['id']), SYMBOL)
                        logger.info(f"🔁 TP_LONG пересоздаётся: size {tp_long.get('amount')} ≠ позиции {l_contracts}")
                        tp_long = None
                        self.long_tp_order_id = None
                    except Exception as e:
                        logger.error(f"❌ cancel TP_LONG: {e}")

                if full_check_long and tp_long:
                    expected_tp = self.round_price(l_entry * (1.0 + WINNER_TAKE_PROFIT_PCT / 100.0))
                    if price_mismatch(tp_long, expected_tp):
                        try:
                            await self.exchange.cancel_order(str(tp_long['id']), SYMBOL)
                            logger.info(f"🔁 TP_LONG отменён (deploy): price {tp_long.get('price')} ≠ {expected_tp}")
                            tp_long = None
                            self.long_tp_order_id = None
                        except Exception as e:
                            logger.error(f"❌ cancel TP_LONG: {e}")

                if tp_long:
                    new_id = str(tp_long['id'])
                    if self.long_tp_order_id != new_id:
                        logger.info(f"🟢 TP_LONG подхвачен (size={tp_long.get('amount')} @ ${float(tp_long['price']):,.2f})")
                    self.long_tp_order_id = new_id
                else:
                    self.long_tp_order_id = None
                    tp_price = self.round_price(l_entry * (1.0 + (WINNER_TAKE_PROFIT_PCT / 100.0)))
                    try:
                        n = await self.exchange.create_order(
                            SYMBOL, 'LIMIT', 'sell', self.round_amount(l_contracts), tp_price,
                            params={'positionSide': 'LONG', 'timeInForce': 'GTC'})
                        self.long_tp_order_id = str(n['id'])
                        logger.info(f"📥 TP_LONG создан @ ${tp_price:,.2f} size={self.round_amount(l_contracts)}")
                    except Exception as e:
                        logger.error(f"❌ create TP_LONG: {e}")

                # 🆕 race-guard LONG: если grid-ордеров в стакане нет,
                # а позиция уже обгоняет step — синхронизируем step ДО создания grid.
                # 🆕 УНИФИЦИРОВАНО: единый формат сообщения + обновляем contracts_prev/entry_price.
                if not grids_long:
                    _inferred_race = self._infer_step_from_position(l_contracts, l_entry, 'LONG')
                    if _inferred_race > self.long_loser_step:
                        logger.warning(
                            f"🔄 LONG race-guard (mode={mode}): step {self.long_loser_step} → "
                            f"{_inferred_race} before grid creation (ct={l_contracts})"
                        )
                        _prev_grid_oid = self._known_grid_ids['LONG']
                        if _prev_grid_oid:
                            try:
                                _oid_int = int(_prev_grid_oid)
                                if _oid_int not in self.long_avg_order_ids:
                                    self.long_avg_order_ids.append(_oid_int)
                                    logger.info(f"📝 LONG race-guard: grid orderId {_prev_grid_oid} → avg_order_ids")
                            except (ValueError, TypeError):
                                pass
                        self.long_loser_step = _inferred_race
                        # 🆕 ФИКС ДВОЙНЫХ СООБЩЕНИЙ: обновляем prev-состояние,
                        # чтобы main_loop не видел "фантомный" рост позиции.
                        self.long_contracts_prev = l_contracts
                        self.long_entry_price = l_entry
                        self.save_state()
                        await send_tg_message(
                            self.http_session,
                            self._format_avg_message(
                                side='LONG',
                                step=_inferred_race,
                                avg=l_entry,
                                contracts=l_contracts,
                                source='race-guard',
                            )
                        )

                next_step = self.long_loser_step + 1
                if next_step <= GRID_LEVELS:
                    dist = get_grid_step_percent(next_step)
                    gprice_expected = self.round_price(l_entry * (1.0 - (dist / 100.0)))
                    expected_qty = self.calculate_qty_for_usdc(
                        get_step_usdc_volume(next_step, 'LONG'), gprice_expected)

                    if grids_long and full_check_long:
                        gid, gobj = list(grids_long.items())[0]
                        sz_bad = size_mismatch(gobj, expected_qty)
                        px_bad = price_mismatch(gobj, gprice_expected)
                        if sz_bad or px_bad:
                            try:
                                await self.exchange.cancel_order(gid, SYMBOL)
                                reason = []
                                if sz_bad:
                                    reason.append(f"size {gobj.get('amount')}≠{expected_qty}")
                                if px_bad:
                                    reason.append(f"price {gobj.get('price')}≠{gprice_expected}")
                                logger.info(f"🔁 Grid_LONG#{next_step} отменён (deploy): {', '.join(reason)}")
                                grids_long.clear()
                                self._known_grid_ids['LONG'] = None
                            except Exception as e:
                                logger.error(f"❌ cancel grid_LONG: {e}")

                    if grids_long:
                        gid, gobj = list(grids_long.items())[0]
                        self.active_limit_orders[f"LONG_{next_step}"] = gid
                        if self._known_grid_ids['LONG'] != gid:
                            logger.info(f"🟢 Grid_LONG#{next_step} подхвачен (size={gobj.get('amount')} @ ${float(gobj.get('price')):,.2f})")
                            self._known_grid_ids['LONG'] = gid

                    if not grids_long:
                        gqty = self.calculate_qty_for_usdc(
                            get_step_usdc_volume(next_step, 'LONG'), gprice_expected)
                        try:
                            n = await self.exchange.create_order(
                                SYMBOL, 'LIMIT', 'buy', gqty, gprice_expected,
                                params={'positionSide': 'LONG', 'timeInForce': 'GTC'})
                            self.active_limit_orders[f"LONG_{next_step}"] = str(n['id'])
                            self._known_grid_ids['LONG'] = str(n['id'])
                            logger.info(f"📥 Grid_LONG#{next_step} создан @ ${gprice_expected:,.2f} "
                                        f"({dist}% от avg ${l_entry:,.2f}) size={gqty}")
                        except Exception as e:
                            logger.error(f"❌ create grid_LONG: {e}")
                else:
                    self._known_grid_ids['LONG'] = None

            # ===================== SHORT =====================
            if short_pos:
                s_contracts = float(short_pos['contracts'])
                s_entry = float(short_pos['entryPrice'])

                if tp_short and size_mismatch(tp_short, s_contracts):
                    try:
                        await self.exchange.cancel_order(str(tp_short['id']), SYMBOL)
                        logger.info(f"🔁 TP_SHORT пересоздаётся: size {tp_short.get('amount')} ≠ позиции {s_contracts}")
                        tp_short = None
                        self.short_tp_order_id = None
                    except Exception as e:
                        logger.error(f"❌ cancel TP_SHORT: {e}")

                if full_check_short and tp_short:
                    expected_tp = self.round_price(s_entry * (1.0 - WINNER_TAKE_PROFIT_PCT / 100.0))
                    if price_mismatch(tp_short, expected_tp):
                        try:
                            await self.exchange.cancel_order(str(tp_short['id']), SYMBOL)
                            logger.info(f"🔁 TP_SHORT отменён (deploy): price {tp_short.get('price')} ≠ {expected_tp}")
                            tp_short = None
                            self.short_tp_order_id = None
                        except Exception as e:
                            logger.error(f"❌ cancel TP_SHORT: {e}")

                if tp_short:
                    new_id = str(tp_short['id'])
                    if self.short_tp_order_id != new_id:
                        logger.info(f"🔻 TP_SHORT подхвачен (size={tp_short.get('amount')} @ ${float(tp_short['price']):,.2f})")
                    self.short_tp_order_id = new_id
                else:
                    self.short_tp_order_id = None
                    tp_price = self.round_price(s_entry * (1.0 - (WINNER_TAKE_PROFIT_PCT / 100.0)))
                    try:
                        n = await self.exchange.create_order(
                            SYMBOL, 'LIMIT', 'buy', self.round_amount(s_contracts), tp_price,
                            params={'positionSide': 'SHORT', 'timeInForce': 'GTC'})
                        self.short_tp_order_id = str(n['id'])
                        logger.info(f"📥 TP_SHORT создан @ ${tp_price:,.2f} size={self.round_amount(s_contracts)}")
                    except Exception as e:
                        logger.error(f"❌ create TP_SHORT: {e}")

                # 🆕 race-guard SHORT: тот же паттерн, что и LONG.
                if not grids_short:
                    _inferred_race = self._infer_step_from_position(s_contracts, s_entry, 'SHORT')
                    if _inferred_race > self.short_loser_step:
                        logger.warning(
                            f"🔄 SHORT race-guard (mode={mode}): step {self.short_loser_step} → "
                            f"{_inferred_race} before grid creation (ct={s_contracts})"
                        )
                        _prev_grid_oid = self._known_grid_ids['SHORT']
                        if _prev_grid_oid:
                            try:
                                _oid_int = int(_prev_grid_oid)
                                if _oid_int not in self.short_avg_order_ids:
                                    self.short_avg_order_ids.append(_oid_int)
                                    logger.info(f"📝 SHORT race-guard: grid orderId {_prev_grid_oid} → avg_order_ids")
                            except (ValueError, TypeError):
                                pass
                        self.short_loser_step = _inferred_race
                        # 🆕 ФИКС ДВОЙНЫХ СООБЩЕНИЙ
                        self.short_contracts_prev = s_contracts
                        self.short_entry_price = s_entry
                        self.save_state()
                        await send_tg_message(
                            self.http_session,
                            self._format_avg_message(
                                side='SHORT',
                                step=_inferred_race,
                                avg=s_entry,
                                contracts=s_contracts,
                                source='race-guard',
                            )
                        )

                next_step = self.short_loser_step + 1
                if next_step <= GRID_LEVELS:
                    dist = get_grid_step_percent(next_step)
                    gprice_expected = self.round_price(s_entry * (1.0 + (dist / 100.0)))
                    expected_qty = self.calculate_qty_for_usdc(
                        get_step_usdc_volume(next_step, 'SHORT'), gprice_expected)

                    if grids_short and full_check_short:
                        gid, gobj = list(grids_short.items())[0]
                        sz_bad = size_mismatch(gobj, expected_qty)
                        px_bad = price_mismatch(gobj, gprice_expected)
                        if sz_bad or px_bad:
                            try:
                                await self.exchange.cancel_order(gid, SYMBOL)
                                reason = []
                                if sz_bad:
                                    reason.append(f"size {gobj.get('amount')}≠{expected_qty}")
                                if px_bad:
                                    reason.append(f"price {gobj.get('price')}≠{gprice_expected}")
                                logger.info(f"🔁 Grid_SHORT#{next_step} отменён (deploy): {', '.join(reason)}")
                                grids_short.clear()
                                self._known_grid_ids['SHORT'] = None
                            except Exception as e:
                                logger.error(f"❌ cancel grid_SHORT: {e}")

                    if grids_short:
                        gid, gobj = list(grids_short.items())[0]
                        self.active_limit_orders[f"SHORT_{next_step}"] = gid
                        if self._known_grid_ids['SHORT'] != gid:
                            logger.info(f"🔻 Grid_SHORT#{next_step} подхвачен (size={gobj.get('amount')} @ ${float(gobj.get('price')):,.2f})")
                            self._known_grid_ids['SHORT'] = gid

                    if not grids_short:
                        gqty = self.calculate_qty_for_usdc(
                            get_step_usdc_volume(next_step, 'SHORT'), gprice_expected)
                        try:
                            n = await self.exchange.create_order(
                                SYMBOL, 'LIMIT', 'sell', gqty, gprice_expected,
                                params={'positionSide': 'SHORT', 'timeInForce': 'GTC'})
                            self.active_limit_orders[f"SHORT_{next_step}"] = str(n['id'])
                            self._known_grid_ids['SHORT'] = str(n['id'])
                            logger.info(f"📥 Grid_SHORT#{next_step} создан @ ${gprice_expected:,.2f} "
                                        f"({dist}% от avg ${s_entry:,.2f}) size={gqty}")
                        except Exception as e:
                            logger.error(f"❌ create grid_SHORT: {e}")
                else:
                    self._known_grid_ids['SHORT'] = None

        except Exception as e:
            logger.error(f"❌ audit_and_sync_all_orders (mode={mode}): {e}")

    # ============================ RECOVER ============================

    async def recover_state_or_init(self):
        async with self.exec_lock:
            logger.info(f"🔄 Сканирование биржи и подхват позиций для {SYMBOL_DISPLAY}...")
            self.load_state()

            positions = []
            for _ in range(3):
                try:
                    positions = await self.exchange.fetch_positions([SYMBOL])
                    break
                except Exception as e:
                    logger.warning(f"⚠️ Ошибка запроса позиций: {e}")
                    await asyncio.sleep(1)

            ticker = await self.exchange.fetch_ticker(SYMBOL)
            current_price = float(ticker['last'])

            long_pos = next((p for p in positions if p['side'] == 'long' and float(p['contracts']) > 0), None)
            short_pos = next((p for p in positions if p['side'] == 'short' and float(p['contracts']) > 0), None)

            if long_pos:
                contracts = float(long_pos['contracts'])
                avg = float(long_pos['entryPrice'])
                inferred_step = self._infer_step_from_position(contracts, avg, 'LONG')

                base_qty_for_log = BASE_ORDER_USDC_LONG / avg if avg > 0 else 0
                ratio_for_log = contracts / base_qty_for_log if base_qty_for_log > 0 else 0

                if self.initial_long_entry > 0 and self.long_loser_step == inferred_step:
                    logger.info(f"📂 LONG state OK: step={inferred_step}, init=${self.initial_long_entry:,.2f}, "
                                f"entry_oid={self.long_entry_order_id}, avg_oids={len(self.long_avg_order_ids)}")
                else:
                    self.long_loser_step = inferred_step
                    self.initial_long_entry = self._infer_initial_entry(avg, inferred_step)
                    logger.warning(f"⚠️ LONG state скорректирован → step={inferred_step}, "
                                   f"init≈${self.initial_long_entry:,.2f}")

                self.long_entry_price = avg
                self.long_contracts_prev = contracts
                logger.info(f"🟢 [{SYMBOL_DISPLAY}] LONG подхвачен: {contracts} | Avg: ${avg:,.2f} | "
                            f"Step: {inferred_step} (ratio={ratio_for_log:.2f})")
                await send_tg_message(self.http_session,
                    f"🟢 <b>[{SYMBOL_DISPLAY}] LONG подхвачен</b>\n"
                    f"Avg: ${avg:,.2f} | Step: {inferred_step}/{GRID_LEVELS} | Объём: {contracts}")
            else:
                self.long_loser_step = 0
                self.initial_long_entry = 0.0
                self.long_entry_order_id = 0
                self.long_avg_order_ids = []
                logger.info(f"🟢 [{SYMBOL_DISPLAY}] LONG не найден. Открываем базу ${BASE_ORDER_USDC_LONG}...")
                base_qty = self.calculate_qty_for_usdc(BASE_ORDER_USDC_LONG, current_price)
                new_o = await self.exchange.create_order(
                    SYMBOL, 'MARKET', 'buy', base_qty, params={'positionSide': 'LONG'})
                new_oid = 0
                if isinstance(new_o, dict):
                    oid_raw = new_o.get('id')
                    if not oid_raw and isinstance(new_o.get('info'), dict):
                        oid_raw = new_o['info'].get('orderId')
                    if oid_raw:
                        try:
                            new_oid = int(oid_raw)
                        except (ValueError, TypeError):
                            pass
                self.long_entry_order_id = new_oid
                l_entry, l_ct = await self.get_actual_position_entry_price('LONG')
                self.long_entry_price = l_entry if l_entry > 0 else current_price
                self.initial_long_entry = self.long_entry_price
                self.long_contracts_prev = l_ct if l_ct > 0 else base_qty
                logger.info(f"🟢 LONG entry_order_id={new_oid}")
                await send_tg_message(self.http_session,
                    f"🟢 <b>[{SYMBOL_DISPLAY}] ОТКРЫТА НОВАЯ ПОЗИЦИЯ (LONG)</b>\nЦена: ${self.long_entry_price:,.2f}")

            if short_pos:
                contracts = float(short_pos['contracts'])
                avg = float(short_pos['entryPrice'])
                inferred_step = self._infer_step_from_position(contracts, avg, 'SHORT')

                base_qty_for_log = BASE_ORDER_USDC_SHORT / avg if avg > 0 else 0
                ratio_for_log = contracts / base_qty_for_log if base_qty_for_log > 0 else 0

                if self.initial_short_entry > 0 and self.short_loser_step == inferred_step:
                    logger.info(f"📂 SHORT state OK: step={inferred_step}, "
                                f"entry_oid={self.short_entry_order_id}, avg_oids={len(self.short_avg_order_ids)}")
                else:
                    self.short_loser_step = inferred_step
                    self.initial_short_entry = self._infer_initial_entry(avg, inferred_step)
                    logger.warning(f"⚠️ SHORT state скорректирован → step={inferred_step}, "
                                   f"init≈${self.initial_short_entry:,.2f}")

                self.short_entry_price = avg
                self.short_contracts_prev = contracts
                logger.info(f"🔻 [{SYMBOL_DISPLAY}] SHORT подхвачен: {contracts} | Avg: ${avg:,.2f} | "
                            f"Step: {inferred_step} (ratio={ratio_for_log:.2f})")
                await send_tg_message(self.http_session,
                    f"🔻 <b>[{SYMBOL_DISPLAY}] SHORT подхвачен</b>\n"
                    f"Avg: ${avg:,.2f} | Step: {inferred_step}/{GRID_LEVELS} | Объём: {contracts}")
            else:
                self.short_loser_step = 0
                self.initial_short_entry = 0.0
                self.short_entry_order_id = 0
                self.short_avg_order_ids = []
                logger.info(f"🔻 [{SYMBOL_DISPLAY}] SHORT не найден. Открываем базу ${BASE_ORDER_USDC_SHORT}...")
                base_qty = self.calculate_qty_for_usdc(BASE_ORDER_USDC_SHORT, current_price)
                new_o = await self.exchange.create_order(
                    SYMBOL, 'MARKET', 'sell', base_qty, params={'positionSide': 'SHORT'})
                new_oid = 0
                if isinstance(new_o, dict):
                    oid_raw = new_o.get('id')
                    if not oid_raw and isinstance(new_o.get('info'), dict):
                        oid_raw = new_o['info'].get('orderId')
                    if oid_raw:
                        try:
                            new_oid = int(oid_raw)
                        except (ValueError, TypeError):
                            pass
                self.short_entry_order_id = new_oid
                s_entry, s_ct = await self.get_actual_position_entry_price('SHORT')
                self.short_entry_price = s_entry if s_entry > 0 else current_price
                self.initial_short_entry = self.short_entry_price
                self.short_contracts_prev = s_ct if s_ct > 0 else base_qty
                logger.info(f"🔻 SHORT entry_order_id={new_oid}")
                await send_tg_message(self.http_session,
                    f"🔻 <b>[{SYMBOL_DISPLAY}] ОТКРЫТА НОВАЯ ПОЗИЦИЯ (SHORT)</b>\nЦена: ${self.short_entry_price:,.2f}")

            self.save_state()

            self._known_grid_ids = {'LONG': None, 'SHORT': None}
            self._last_audit_time = 0.0
            await self.audit_and_sync_all_orders(mode="deploy")

    # ============================ REOPEN ============================

    async def reopen_winner_position(self, current_price, winner_side, tp_detected_at_ms=None):
        async with self.exec_lock:
            triggered_step = self.long_loser_step if winner_side == 'LONG' else self.short_loser_step
            step_desc = "Базовый ордер" if triggered_step == 0 else f"Усреднение №{triggered_step}"

            captured_tp_id = self.long_tp_order_id if winner_side == 'LONG' else self.short_tp_order_id
            captured_ct = self.long_contracts_prev if winner_side == 'LONG' else self.short_contracts_prev
            captured_entry_oid = self.long_entry_order_id if winner_side == 'LONG' else self.short_entry_order_id
            captured_avg_oids = list(self.long_avg_order_ids) if winner_side == 'LONG' else list(self.short_avg_order_ids)

            base_usdc_for_side = get_base_usdc(winner_side)

            if not captured_tp_id:
                logger.warning(f"⚠️ captured_tp_id is None для {winner_side}!")

            logger.info(f"🔍 Captured for {winner_side}: tp={captured_tp_id}, "
                        f"entry_oid={captured_entry_oid}, avg_oids={captured_avg_oids}")

            fallback_notional = base_usdc_for_side

            await self._cancel_all_orders_for_side(winner_side)

            if winner_side == 'LONG':
                self.long_tp_order_id = None
                self.long_contracts_prev = 0
                self.long_loser_step = 0
                self.initial_long_entry = 0
                self.long_entry_order_id = 0
                self.long_avg_order_ids = []
                self._known_grid_ids['LONG'] = None
            else:
                self.short_tp_order_id = None
                self.short_contracts_prev = 0
                self.short_loser_step = 0
                self.initial_short_entry = 0
                self.short_entry_order_id = 0
                self.short_avg_order_ids = []
                self._known_grid_ids['SHORT'] = None
            self.save_state()

            logger.info(f"🎉 [{SYMBOL_DISPLAY}] TP {winner_side} ({step_desc}) исполнен. "
                        f"Все ордера отменены. Переоткрытие...")
            qty = self.calculate_qty_for_usdc(base_usdc_for_side, current_price)
            side = 'buy' if winner_side == 'LONG' else 'sell'

            success = False
            for attempt in range(5):
                try:
                    new_order = await self.exchange.create_order(
                        SYMBOL, 'MARKET', side, qty,
                        params={'positionSide': winner_side})
                    new_order_id = None
                    if isinstance(new_order, dict):
                        new_order_id = new_order.get('id')
                        if not new_order_id and isinstance(new_order.get('info'), dict):
                            new_order_id = new_order['info'].get('orderId')

                    await asyncio.sleep(0.15)
                    entry, contracts = await self.get_actual_position_entry_price(winner_side)
                    if entry > 0 and contracts > 0:
                        if winner_side == 'LONG':
                            self.long_entry_price = entry
                            self.initial_long_entry = entry
                            self.long_contracts_prev = contracts
                            try:
                                self.long_entry_order_id = int(new_order_id) if new_order_id else 0
                            except (ValueError, TypeError):
                                self.long_entry_order_id = 0
                            self.long_avg_order_ids = []
                        else:
                            self.short_entry_price = entry
                            self.initial_short_entry = entry
                            self.short_contracts_prev = contracts
                            try:
                                self.short_entry_order_id = int(new_order_id) if new_order_id else 0
                            except (ValueError, TypeError):
                                self.short_entry_order_id = 0
                            self.short_avg_order_ids = []
                        self.save_state()
                        success = True

                        # Sync opposite side state before deploy audit
                        other_side = 'SHORT' if winner_side == 'LONG' else 'LONG'
                        try:
                            _p_now = await self.exchange.fetch_positions([SYMBOL])
                            _o_pos = next((p for p in _p_now if p['side'] == other_side.lower() and float(p['contracts']) > 0), None)
                            if _o_pos:
                                _o_ct = float(_o_pos['contracts'])
                                _o_avg = float(_o_pos['entryPrice'])
                                _inferred = self._infer_step_from_position(_o_ct, _o_avg, other_side)

                                if other_side == 'SHORT':
                                    _curr = self.short_loser_step
                                else:
                                    _curr = self.long_loser_step

                                try:
                                    _open_check = await self.exchange.fetch_open_orders(SYMBOL)
                                    _grid_side = 'SELL' if other_side == 'SHORT' else 'BUY'
                                    _resting_grids = [
                                        o for o in _open_check
                                        if str(o.get('info', {}).get('positionSide', '')).upper() == other_side
                                        and str(o['side']).upper() == _grid_side
                                    ]
                                except Exception as e:
                                    logger.warning(f"⚠️ fetch_open_orders check для {other_side}: {e}")
                                    _resting_grids = []

                                if _resting_grids or _inferred <= _curr:
                                    if _resting_grids and _inferred > _curr:
                                        logger.info(
                                            f"ℹ️ {other_side}: resting grid "
                                            f"{[o['id'] for o in _resting_grids]} в стакане → "
                                            f"step остаётся {_curr} "
                                            f"(inferred было {_inferred}, ct={_o_ct})"
                                        )
                                    if other_side == 'SHORT':
                                        self.short_entry_price = _o_avg
                                        self.short_contracts_prev = _o_ct
                                    else:
                                        self.long_entry_price = _o_avg
                                        self.long_contracts_prev = _o_ct
                                    self.save_state()

                                else:
                                    logger.info(
                                        f"🔄 {other_side} state auto-synced "
                                        f"(before deploy audit): step {_curr} → {_inferred} "
                                        f"(ct: {_o_ct})"
                                    )

                                    _grid_oid_now = self._known_grid_ids[other_side]
                                    if _grid_oid_now:
                                        try:
                                            oid_int = int(_grid_oid_now)
                                            target_list = (self.short_avg_order_ids if other_side == 'SHORT'
                                                           else self.long_avg_order_ids)
                                            if oid_int not in target_list:
                                                target_list.append(oid_int)
                                                logger.info(f"📝 {other_side} grid orderId "
                                                            f"{_grid_oid_now} → avg_order_ids (auto-sync)")
                                            else:
                                                logger.info(f"ℹ️ {other_side} grid orderId "
                                                            f"{_grid_oid_now} уже в avg_order_ids — пропуск")
                                        except (ValueError, TypeError):
                                            pass

                                    if other_side == 'SHORT':
                                        self.short_loser_step = _inferred
                                        self.short_entry_price = _o_avg
                                        self.short_contracts_prev = _o_ct
                                    else:
                                        self.long_loser_step = _inferred
                                        self.long_entry_price = _o_avg
                                        self.long_contracts_prev = _o_ct
                                    self.save_state()

                                    # 🆕 УНИФИЦИРОВАНО: единый формат сообщения.
                                    await send_tg_message(
                                        self.http_session,
                                        self._format_avg_message(
                                            side=other_side,
                                            step=_inferred,
                                            avg=_o_avg,
                                            contracts=_o_ct,
                                            source='auto-detected',
                                        )
                                    )
                        except Exception as e:
                            logger.warning(f"⚠️ {other_side} auto-sync failed: {e}")

                        await self.audit_and_sync_all_orders(mode="deploy", full_check_sides=[winner_side])

                        new_entry_notional = entry * contracts
                        asyncio.create_task(self._delayed_pnl_report(
                            tp_order_id=captured_tp_id,
                            side=winner_side,
                            step_desc=step_desc,
                            fallback_entry_notional=fallback_notional,
                            new_entry_order_id=new_order_id,
                            new_entry_notional=new_entry_notional,
                            entry_price=entry,
                            contracts=contracts,
                            base_usdc_for_side=base_usdc_for_side,
                            tp_detected_at_ms=tp_detected_at_ms,
                            target_entry_qty=captured_ct,
                            entry_order_id=captured_entry_oid,
                            avg_order_ids=captured_avg_oids,
                        ))
                        break
                    await asyncio.sleep(0.5)
                except Exception as e:
                    err_str = str(e)
                    if '-1021' in err_str or 'Timestamp' in err_str:
                        logger.warning(f"⏳ [{winner_side}] Рассинхронизация времени при reopen "
                                       f"(попытка #{attempt+1}), пересинхронизация...")
                        try:
                            await self.exchange.load_time_difference()
                            logger.info(f"✅ Время пересинхронизировано, повтор открытия {winner_side}")
                        except Exception as se:
                            logger.error(f"⚠️ load_time_difference failed: {se}")
                        await asyncio.sleep(0.5)
                        continue
                    logger.warning(f"⚠️ reopen {winner_side} try#{attempt+1}: {e}")
                    await asyncio.sleep(1.0 + attempt * 0.3)

            if not success:
                logger.error(f"❌ Не удалось переоткрыть {winner_side} после 5 попыток! Синхронизация...")
                try:
                    positions = await self.exchange.fetch_positions([SYMBOL])
                    pos = next((p for p in positions if p['side'] == winner_side.lower()
                                and float(p['contracts']) > 0), None)
                    if pos:
                        contracts = float(pos['contracts'])
                        avg = float(pos['entryPrice'])
                        inferred = self._infer_step_from_position(contracts, avg, winner_side)
                        if winner_side == 'LONG':
                            self.long_contracts_prev = contracts
                            self.long_entry_price = avg
                            self.long_loser_step = inferred
                            self.initial_long_entry = self._infer_initial_entry(avg, inferred)
                        else:
                            self.short_contracts_prev = contracts
                            self.short_entry_price = avg
                            self.short_loser_step = inferred
                            self.initial_short_entry = self._infer_initial_entry(avg, inferred)
                        logger.warning(f"🔁 {winner_side} восстановлена: {contracts} @ ${avg:,.2f}")
                except Exception as e:
                    logger.error(f"⚠️ sync after failed reopen: {e}")
                self.save_state()

                await send_tg_message(self.http_session,
                    f"⚠️ <b>[{SYMBOL_DISPLAY}] Не удалось переоткрыть {winner_side}</b>\n"
                    f"Синхронизация выполнена. Проверьте позицию вручную.")

                await self.audit_and_sync_all_orders(mode="deploy", full_check_sides=[winner_side])

    # ============================ MAIN LOOP ============================

    async def main_loop(self):
        logger.info(f"✅ Главный цикл мониторинга для {SYMBOL_DISPLAY} запущен.")
        while self.is_running:
            try:
                current_time = time.time()
                open_orders = await self.exchange.fetch_open_orders(SYMBOL)
                positions = await self.exchange.fetch_positions([SYMBOL])

                open_order_ids = {str(o['id']) for o in open_orders}
                open_long_grid_ids = {
                    str(o['id']) for o in open_orders
                    if str(o.get('info', {}).get('positionSide', '')).upper() == 'LONG'
                    and str(o['side']).upper() == 'BUY'
                }
                open_short_grid_ids = {
                    str(o['id']) for o in open_orders
                    if str(o.get('info', {}).get('positionSide', '')).upper() == 'SHORT'
                    and str(o['side']).upper() == 'SELL'
                }

                long_pos = next((p for p in positions if p['side'] == 'long' and float(p['contracts']) > 0), None)
                short_pos = next((p for p in positions if p['side'] == 'short' and float(p['contracts']) > 0), None)

                long_contracts = float(long_pos['contracts']) if long_pos else 0.0
                short_contracts = float(short_pos['contracts']) if short_pos else 0.0

                if self.long_contracts_prev > 0 and long_contracts < self.long_contracts_prev - 1e-9:
                    drop_diff = self.long_contracts_prev - long_contracts
                    is_full_close = (long_contracts == 0) or (long_contracts / self.long_contracts_prev < 0.05)

                    if is_full_close and (current_time - self.last_long_tp_time > 5.0):
                        self.last_long_tp_time = current_time
                        tp_detected_at_ms = int(current_time * 1000)
                        logger.info(f"✅ LONG TP (полное закрытие, drop={drop_diff:.6f})")
                        ticker = await self.exchange.fetch_ticker(SYMBOL)
                        await self.reopen_winner_position(
                            float(ticker['last']), 'LONG', tp_detected_at_ms=tp_detected_at_ms)
                        await asyncio.sleep(1)
                        continue
                    else:
                        logger.info(f"ℹ️ LONG частичный TP: {self.long_contracts_prev:.6f} → {long_contracts:.6f}")
                        self.long_contracts_prev = long_contracts

                if self.short_contracts_prev > 0 and short_contracts < self.short_contracts_prev - 1e-9:
                    drop_diff = self.short_contracts_prev - short_contracts
                    is_full_close = (short_contracts == 0) or (short_contracts / self.short_contracts_prev < 0.05)

                    if is_full_close and (current_time - self.last_short_tp_time > 5.0):
                        self.last_short_tp_time = current_time
                        tp_detected_at_ms = int(current_time * 1000)
                        logger.info(f"✅ SHORT TP (полное закрытие, drop={drop_diff:.6f})")
                        ticker = await self.exchange.fetch_ticker(SYMBOL)
                        await self.reopen_winner_position(
                            float(ticker['last']), 'SHORT', tp_detected_at_ms=tp_detected_at_ms)
                        await asyncio.sleep(1)
                        continue
                    else:
                        logger.info(f"ℹ️ SHORT частичный TP: {self.short_contracts_prev:.6f} → {short_contracts:.6f}")
                        self.short_contracts_prev = short_contracts

                # LONG averaging — с защитой от partial-fill и double-increment
                if long_contracts > self.long_contracts_prev + 1e-9 and self.long_contracts_prev > 0:
                    async with self.exec_lock:
                        grid_oid = self._known_grid_ids['LONG']

                        is_partial = bool(grid_oid and str(grid_oid) in open_long_grid_ids) or bool(open_long_grid_ids)
                        if is_partial:
                            if long_pos:
                                self.long_entry_price = float(long_pos['entryPrice'])
                            self.long_contracts_prev = long_contracts
                            self.save_state()
                            logger.info(f"ℹ️ LONG partial-fill grid (позиция {long_contracts:.6f}, "
                                        f"шаг остаётся {self.long_loser_step})")
                            continue

                        if grid_oid:
                            try:
                                oid_int = int(grid_oid)
                                if oid_int not in self.long_avg_order_ids:
                                    self.long_avg_order_ids.append(oid_int)
                                    logger.info(f"📝 LONG grid orderId {grid_oid} → avg_order_ids "
                                                f"(всего: {len(self.long_avg_order_ids)})")
                                else:
                                    logger.info(f"ℹ️ LONG grid orderId {grid_oid} уже в avg_order_ids — пропуск")
                            except (ValueError, TypeError):
                                pass

                        step_advanced = False
                        if long_pos:
                            _new_avg = float(long_pos['entryPrice'])
                            _inferred = self._infer_step_from_position(long_contracts, _new_avg, 'LONG')
                            _prev_step = self.long_loser_step
                            if _inferred > _prev_step:
                                self.long_loser_step = min(GRID_LEVELS, max(_prev_step + 1, _inferred))
                                if _inferred > _prev_step + 1:
                                    logger.warning(f"⚠️ LONG multi-fill: +{_inferred - _prev_step} шагов за 1 цикл (step {_prev_step} → {self.long_loser_step})")
                                step_advanced = True
                            else:
                                logger.info(f"ℹ️ LONG step уже синхронизирован ({_prev_step}, inferred={_inferred}) — не инкрементим")
                            self.long_entry_price = _new_avg
                        else:
                            self.long_loser_step = min(GRID_LEVELS, self.long_loser_step + 1)
                            step_advanced = True
                        self.long_contracts_prev = long_contracts
                        self.save_state()
                        if step_advanced:
                            # 🆕 УНИФИЦИРОВАНО: единый формат сообщения.
                            logger.info(
                                f"🎯 🟢 [{SYMBOL_DISPLAY}] УСРЕДНЕНИЕ УРОВНЯ "
                                f"{self.long_loser_step}/{GRID_LEVELS} ВЫПОЛНЕНО! (main_loop)"
                            )
                            await send_tg_message(
                                self.http_session,
                                self._format_avg_message(
                                    side='LONG',
                                    step=self.long_loser_step,
                                    avg=self.long_entry_price,
                                    contracts=long_contracts,
                                    source='main_loop',
                                )
                            )
                        await self.audit_and_sync_all_orders()
                        self._last_audit_time = time.time()
                        continue

                # SHORT averaging — с защитой от partial-fill и double-increment
                if short_contracts > self.short_contracts_prev + 1e-9 and self.short_contracts_prev > 0:
                    async with self.exec_lock:
                        grid_oid = self._known_grid_ids['SHORT']

                        is_partial = bool(grid_oid and str(grid_oid) in open_short_grid_ids) or bool(open_short_grid_ids)
                        if is_partial:
                            if short_pos:
                                self.short_entry_price = float(short_pos['entryPrice'])
                            self.short_contracts_prev = short_contracts
                            self.save_state()
                            logger.info(f"ℹ️ SHORT partial-fill grid (позиция {short_contracts:.6f}, "
                                        f"шаг остаётся {self.short_loser_step})")
                            continue

                        if grid_oid:
                            try:
                                oid_int = int(grid_oid)
                                if oid_int not in self.short_avg_order_ids:
                                    self.short_avg_order_ids.append(oid_int)
                                    logger.info(f"📝 SHORT grid orderId {grid_oid} → avg_order_ids "
                                                f"(всего: {len(self.short_avg_order_ids)})")
                                else:
                                    logger.info(f"ℹ️ SHORT grid orderId {grid_oid} уже в avg_order_ids — пропуск")
                            except (ValueError, TypeError):
                                pass

                        step_advanced = False
                        if short_pos:
                            _new_avg = float(short_pos['entryPrice'])
                            _inferred = self._infer_step_from_position(short_contracts, _new_avg, 'SHORT')
                            _prev_step = self.short_loser_step
                            if _inferred > _prev_step:
                                self.short_loser_step = min(GRID_LEVELS, max(_prev_step + 1, _inferred))
                                if _inferred > _prev_step + 1:
                                    logger.warning(f"⚠️ SHORT multi-fill: +{_inferred - _prev_step} шагов за 1 цикл (step {_prev_step} → {self.short_loser_step})")
                                step_advanced = True
                            else:
                                logger.info(f"ℹ️ SHORT step уже синхронизирован ({_prev_step}, inferred={_inferred}) — не инкрементим")
                            self.short_entry_price = _new_avg
                        else:
                            self.short_loser_step = min(GRID_LEVELS, self.short_loser_step + 1)
                            step_advanced = True
                        self.short_contracts_prev = short_contracts
                        self.save_state()
                        if step_advanced:
                            # 🆕 УНИФИЦИРОВАНО: единый формат сообщения.
                            logger.info(
                                f"🎯 🔻 [{SYMBOL_DISPLAY}] УСРЕДНЕНИЕ УРОВНЯ "
                                f"{self.short_loser_step}/{GRID_LEVELS} ВЫПОЛНЕНО! (main_loop)"
                            )
                            await send_tg_message(
                                self.http_session,
                                self._format_avg_message(
                                    side='SHORT',
                                    step=self.short_loser_step,
                                    avg=self.short_entry_price,
                                    contracts=short_contracts,
                                    source='main_loop',
                                )
                            )
                        await self.audit_and_sync_all_orders()
                        self._last_audit_time = time.time()
                        continue

                self.long_contracts_prev = long_contracts
                self.short_contracts_prev = short_contracts

                if current_time - self._last_audit_time > AUDIT_INTERVAL:
                    await self.audit_and_sync_all_orders(open_orders=open_orders, positions=positions)
                    self._last_audit_time = current_time

            except Exception as e:
                err_str = str(e)
                if '-1021' in err_str or 'Timestamp' in err_str:
                    logger.warning(f"⏳ Рассинхронизация времени в main_loop: {err_str} → пересинхронизация...")
                    try:
                        await self.exchange.load_time_difference()
                        logger.info("✅ Время пересинхронизировано, повтор итерации")
                    except Exception as se:
                        logger.error(f"⚠️ load_time_difference failed: {se}")
                    await asyncio.sleep(0.5)
                    continue
                logger.error(f"⚠️ Ошибка в main_loop: {e}")
                await asyncio.sleep(2)

            await asyncio.sleep(1)

    async def run(self):
        while self.is_running:
            try:
                await self.initialize()
                await self.recover_state_or_init()
                await self.main_loop()
            except Exception as err:
                logger.error(f"❌ Критическая ошибка: {err}")
                await self.safe_close_exchange()
                await asyncio.sleep(5)


bot = CCXTUsdcHedgeBot()


@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()
    task = loop.create_task(bot.run())
    yield
    bot.is_running = False
    task.cancel()
    if bot.exchange:
        await bot.exchange.close()


app = FastAPI(lifespan=lifespan)


@app.get("/")
@app.get("/health")
async def root():
    return {"status": "ok", "symbol": SYMBOL_DISPLAY}


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8080))
    uvicorn.run(app, host="0.0.0.0", port=port)



















































































































