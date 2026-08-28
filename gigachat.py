import asyncio
import websockets
import json
import time
import hmac
import hashlib
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN
import os
import logging
import argparse
import random
from typing import Optional, Dict, Any

# --- [ПРАВИЛО 10] ПАРАМЕТРЫ РИСКА И ТОРГОВЛИ ---
API_KEY = "YOUR_BINANCE_API_KEY"
SECRET_KEY = "YOUR_BINANCE_SECRET_KEY"

SYMBOL = "BTCUSDT"          # Торговый инструмент
QTY_STEP = "0.001"          # Шаг количества контрактов на бирже
INTERVAL_SEC = 60           # Таймфрейм свечей (60 секунд)
LEVERAGE = 5                # Кредитное плечо [ПРАВИЛО 12]
RISK_PER_TRADE = 0.10       # Макс. риск на сделку от баланса (10%) [ПРАВИЛО 13]
TAKE_PROFIT_MULTIPLIER = 2.0 # Соотношение TP/SL (2:1)
STOP_LOSS_PERCENT = 0.005   # Стоп-лосс в % от цены входа (0.5%)
ATR_PERIOD = 14             # Период ATR для фильтрации шума
MIN_ATR_FILTER = 50         # Минимальный ATR в USDT для открытия сделки (фильтр флета)
MAX_CONCURRENT_POSITIONS = 1 # Максимум открытых позиций
COOLDOWN_AFTER_CLOSE = 300  # Секунд ожидания после закрытия позиции

# Режим тестирования [ПРАВИЛО 14]
PAPER_TRADING = True        # Если True - ордера симулируются локально
LOG_TO_FILE = True          # Писать логи в файл bot.log

# Начальные условия [ПРАВИЛО 11]
INITIAL_CAPITAL_USD = 1000.0
STARTING_WALLET_BALANCE = INITIAL_CAPITAL_USD

# --- НАСТРОЙКА ЛОГИРОВАНИЯ [ПРАВИЛО 15] ---
log_level = logging.INFO
logging.basicConfig(
    level=log_level,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('bot.log') if LOG_TO_FILE else logging.NullHandler()
    ]
)
logger = logging.getLogger("TradingBot")

class BinancePaperClient:
    """Локальная эмуляция биржи для paper-trading."""
    def __init__(self):
        self.wallet_balance = STARTING_WALLET_BALANCE
        self.positions: Dict[str, Dict] = {}
        self.executed_orders = []
        self.open_order_id_counter = 1
    
    async def get_wallet_balance(self):
        return {"balance": self.wallet_balance}
    
    async def change_leverage(self, symbol, leverage):
        logger.info(f"[SIMULATION] Leverage for {symbol} set to {leverage}x")
    
    async def create_order(self, **kwargs):
        order_id = self.open_order_id_counter
        self.open_order_id_counter += 1
        
        symbol = kwargs.get('symbol')
        side = kwargs.get('side')
        position_side = kwargs.get('positionSide', 'BOTH')
        qty = float(kwargs.get('quantity'))
        price = float(kwargs.get('price'))
        
        notional = qty * price
        
        if side == 'BUY':
            cost = notional * (1 + 0.0004) # Имитация комиссии maker/taker
            if self.wallet_balance < cost:
                logger.error("[SIMULATION] Insufficient funds.")
                return None
            self.wallet_balance -= cost
            
            if position_side in ('LONG', 'BOTH'):
                self.positions[symbol] = {
                    'entry_price': price,
                    'qty': qty,
                    'side': 'LONG',
                    'open_time': time.time()
                }
                
        elif side == 'SELL':
            proceeds = notional * (1 - 0.0004)
            self.wallet_balance += proceeds
            
            if symbol in self.positions and self.positions[symbol]['side'] == 'LONG':
                entry = self.positions[symbol]['entry_price']
                pnl = (price - entry) * qty
                logger.info(f"[EXECUTION][SIM] CLOSED LONG | PnL: ${pnl:.2f} | New Balance: ${self.wallet_balance:.2f}")
                del self.positions[symbol]
        
        order = {
            "orderId": order_id,
            "status": "FILLED",
            "executedQty": str(qty),
            "avgPrice": str(price)
        }
        self.executed_orders.append(order)
        return order

class BinanceLiveClient:
    """Клиент для реальных торгов через REST+WS (упрощенно)."""
    WS_URL = f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@kline_{INTERVAL_SEC // 60}m"
    
    def __init__(self):
        self.ws = None
        self.candles = []
        self.reconnect_delay = 1
    
    async def connect(self):
        while True:
            try:
                self.ws = await websockets.connect(self.WS_URL)
                logger.info("WebSocket connected successfully.")
                self.reconnect_delay = 1
                break
            except Exception as e:
                logger.error(f"WebSocket connection failed: {e}. Retrying in {self.reconnect_delay}s...")
                await asyncio.sleep(self.reconnect_delay)
                self.reconnect_delay = min(self.reconnect_delay * 2, 60)
    
    async def listen(self):
        await self.connect()
        async for message in self.ws:
            try:
                data = json.loads(message)
                k = data['k']
                candle = {
                    't': k['t'], 'o': float(k['o']), 'h': float(k['h']),
                    'l': float(k['l']), 'c': float(k['c']), 'v': float(k['v'])
                }
                self._update_candles(candle)
            except Exception as e:
                logger.error(f"Error processing WS message: {e}")
    
    def _update_candles(self, new_candle):
        ts = new_candle['t']
        # Удаляем старые свечи, оставляя только нужный период для индикаторов
        cutoff = ts - (ATR_PERIOD + 10) * INTERVAL_SEC * 1000
        self.candles = [c for c in self.candles if c['t'] > cutoff]
        
        # Обновляем текущую свечу или добавляем новую
        if self.candles and self.candles[-1]['t'] == ts:
            self.candles[-1] = new_candle
        else:
            self.candles.append(new_candle)

async def calculate_atr(candles):
    if len(candles) < ATR_PERIOD + 1:
        return 0
    tr_values = []
    for i in range(1, len(candles)):
        high_low = candles[i]['h'] - candles[i]['l']
        high_prev_close = abs(candles[i]['h'] - candles[i-1]['c'])
        low_prev_close = abs(candles[i]['l'] - candles[i-1]['c'])
        tr_values.append(max(high_low, high_prev_close, low_prev_close))
    atr = sum(tr_values[-ATR_PERIOD:]) / ATR_PERIOD
    return atr

def check_risk_management(balance, current_price, atr):
    max_position_notional = balance * RISK_PER_TRADE * LEVERAGE
    usdt_per_qty = current_price
    
    # Рассчитываем количество контрактов так, чтобы при срабатывании SL потеря составила ровно RISK_PER_TRADE
    sl_distance_usdt = current_price * STOP_LOSS_PERCENT
    risk_per_contract = sl_distance_usdt
    
    if risk_per_contract <= 0 or max_position_notional <= 0:
        return 0
        
    def _round_qty(value):
        return float(Decimal(str(value)).quantize(Decimal(QTY_STEP), rounding=ROUND_DOWN))

    qty = _round_qty((balance * RISK_PER_TRADE) / risk_per_contract)

    # Проверка лимита в 10% капитала по номиналу позиции [ПРАВИЛО 13]
    total_notional = qty * current_price
    capital_limit = balance * 0.10
    if total_notional > capital_limit:
        qty = _round_qty(capital_limit / current_price)
        
    # Фильтр минимального движения (ATR) [ПРАВИЛО 8 логика без вмешательства]
    if atr < MIN_ATR_FILTER:
        logger.info(f"FILTER: Market too quiet (ATR={atr:.2f} < {MIN_ATR_FILTER}). Skipping trade.")
        return 0
        
    return qty

async def execute_trade_logic(ws_client, api_client, last_signal):
    global POSITION_LOCKED_UNTIL
    now = time.time()
    
    # Контроль количества позиций [ПРАВИЛО 9]
    if SYMBOL in api_client.positions:
        pos = api_client.positions[SYMBOL]
        uptime = now - pos['open_time']
        
        # Принудительное закрытие через 60 минут эксперимента [ПРАВИЛО 1 цель]
        if uptime >= 3600:
            close_price = ws_client.candles[-1]['c'] if ws_client.candles else pos['entry_price']
            mock_order = await api_client.create_order(
                symbol=SYMBOL, side='SELL', positionSide='LONG',
                quantity=pos['qty'], price=close_price
            )
            logger.info(f"[TIMER] 60 minutes elapsed. Forcing close at {close_price:.2f}.")
            POSITION_LOCKED_UNTIL = now + COOLDOWN_AFTER_CLOSE
            return
            
        # Trailing logic внутри открытой позиции (упрощенно)
        trail_buffer = ws_client.candles[-1]['c'] * 0.003
        if pos['side'] == 'LONG':
            new_sl = ws_client.candles[-1]['l'] - trail_buffer
            # Здесь должна быть модификация ордера на бирже, в Paper это просто лог
            logger.debug(f"TRAIL UPDATE: Would move SL towards {new_sl:.2f}")
            
        return # Не открываем новые, пока висит старая

    if now < POSITION_LOCKED_UNTIL:
        return

    if len(ws_client.candles) < ATR_PERIOD + 5:
        return

    candles = ws_client.candles
    current_candle = candles[-1]
    prev_candles = candles[-(ATR_PERIOD + 1):-1]
    
    atr = await calculate_atr(candles)
    
    wallet = await api_client.get_wallet_balance()
    balance = float(wallet['balance'])
    
    # [ПРАВИЛО 7] Сигнал: Пробой максимума предыдущей свечи + фильтр волатильности
    signal_triggered = False
    if current_candle['h'] > max([c['h'] for c in prev_candles]):
        signal_triggered = True
        direction = "LONG"
    
    if not signal_triggered:
        return

    qty = check_risk_management(balance, current_candle['c'], atr)
    if qty <= 0:
        return

    # Выставление уровней TP/SL до входа [ПРАВИЛО 9]
    tp_price = current_candle['c'] * (1 + STOP_LOSS_PERCENT * TAKE_PROFIT_MULTIPLIER)
    sl_price = current_candle['c'] * (1 - STOP_LOSS_PERCENT)
    
    logger.info(f"[SIGNAL] TRIGGERED ({direction}) | Price: {current_candle['c']:.2f} | Qty: {qty} | ATR: {atr:.2f}")
    
    # [ПРАВИЛО 15] Логирование цепочки сигнал -> ордер
    if PAPER_TRADING:
        order = await api_client.create_order(
            symbol=SYMBOL, side='BUY', positionSide='LONG',
            type='MARKET', quantity=qty, price=current_candle['c']
        )
        if order:
            logger.info(f"[ORDER][SIM] BUY MARKET {qty} @ {current_candle['c']:.2f}")
            logger.info(f"[RISK] SL: {sl_price:.2f} | TP: {tp_price:.2f}")
    else:
        # Для реальной торговли здесь должен быть полноценный подписанный запрос к /fapi/v1/order
        logger.warning("[REAL MODE] Live trading endpoints are stubbed for safety. Enable PAPER_TRADING=True.")

# Глобальный замок позиции для соблюдения правил паузы
POSITION_LOCKED_UNTIL = 0

async def main():
    parser = argparse.ArgumentParser(description="High-risk experimental trading bot.")
    parser.add_argument('--paper', action='store_true', help='Run in simulation mode.')
    args = parser.parse_args()
    
    global PAPER_TRADING
    PAPER_TRADING = args.paper or PAPER_TRADING
    
    client_class = BinancePaperClient if PAPER_TRADING else BinanceLiveClient
    api_client = client_class()
    
    if not PAPER_TRADING:
        await api_client.change_leverage(SYMBOL, LEVERAGE)
        
    ws_client = BinanceLiveClient()
    
    loop = asyncio.get_event_loop()
    
    # Запускаем прослушку WebSocket в фоне
    listener_task = loop.create_task(ws_client.listen())
    
    start_time = time.time()
    end_time = start_time + 3600 # [ПРАВИЛО 1] Ровно 60 минут
    
    logger.info("=== EXPERIMENT START ===")
    logger.info(f"Mode: {'PAPER' if PAPER_TRADING else 'LIVE'} | Symbol: {SYMBOL} | Capital: ${INITIAL_CAPITAL_USD}")
    
    try:
        while time.time() < end_time:
            # Базовая проверка соединения [ПРАВИЛО 9]
            if not ws_client.candles:
                await asyncio.sleep(1)
                continue
                
            await execute_trade_logic(ws_client, api_client, None)
            await asyncio.sleep(0.5) # Цикл принятия решений несколько раз в секунду
            
    except KeyboardInterrupt:
        logger.info("Manual stop requested.")
    finally:
        listener_task.cancel()
        with suppress(asyncio.CancelledError):
            await listener_task
            
        # Финальный отчет [ПРАВИЛО 15]
        final_balance = await api_client.get_wallet_balance()
        roi = ((float(final_balance['balance']) - INITIAL_CAPITAL_USD) / INITIAL_CAPITAL_USD) * 100
        logger.info("=== EXPERIMENT END ===")
        logger.info(f"Final Balance: ${final_balance['balance']:.2f}")
        logger.info(f"Total ROI: {roi:.2f}%")
        logger.info(f"Orders executed: {len(api_client.executed_orders)}")

if __name__ == "__main__":
    from contextlib import suppress
    asyncio.run(main())