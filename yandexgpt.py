import asyncio
import websockets
import json
import time
import logging
import hmac
import hashlib
from datetime import datetime

# === НАСТРОЙКИ ===
API_KEY = 'your_api_key_here'  # Замените на ваш API‑ключ
API_SECRET = 'your_api_secret_here'  # Замените на ваш секретный ключ
PAPER_TRADING = True  # True — демо‑режим, False — реальный режим
INITIAL_CAPITAL = 1000  # Начальный капитал в USD
MAX_LEVERAGE = 5  # Максимальное кредитное плечо
MAX_POSITION_SIZE_PCT = 10  # Максимальный размер позиции в % от капитала
SYMBOL = 'BTCUSDT'  # Торгуемая пара
INTERVAL = '1m'  # Временной интервал для свечей
QUANTITY_MULTIPLIER = 0.001  # Множитель для расчёта объёма сделки
LOG_FILE = 'trading_bot.log'  # Файл для логирования

# === ЛОГИРОВАНИЕ ===
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)

# === ГЛОБАЛЬНЫЕ ПЕРЕМЕННЫЕ ===
position = None  # Текущая позиция (None — нет позиции, 'long'/'short' — есть позиция)
position_info = None  # Параметры открытой позиции (цена входа)
capital = INITIAL_CAPITAL
last_signal = None

# === ФУНКЦИИ ===

def calculate_position_size(price):
    """Расчёт размера позиции с учётом ограничений."""
    max_position_value = capital * (MAX_POSITION_SIZE_PCT / 100)
    quantity = max_position_value / price
    return quantity * QUANTITY_MULTIPLIER

def generate_signature(secret, params_str):
    """Генерация подписи для API‑запросов."""
    return hmac.new(
        secret.encode('utf-8'),
        params_str.encode('utf-8'),
        hashlib.sha256
    ).hexdigest()

async def send_order(side, price, quantity):
    """Отправка ордера (реальная или демо‑торговля)."""
    order_info = {
        'symbol': SYMBOL,
        'side': side,
        'type': 'MARKET',
        'quantity': quantity,
        'price': price,
        'timestamp': int(time.time() * 1000)
    }

    if PAPER_TRADING:
        logging.info(f"Демо‑ордер: {side}, цена: {price}, объём: {quantity}")
        return True
    else:
        # Здесь должен быть код для отправки реального ордера через API биржи
        # Например, для Binance:
        # params = {
        #     'symbol': SYMBOL,
        #     'side': side,
        #     'type': 'MARKET',
        #     'quantity': quantity,
        #     'timestamp': int(time.time() * 1000)
        # }
        # params['signature'] = generate_signature(API_SECRET, '&'.join([f"{k}={v}" for k, v in params.items()]))
        # response = requests.post(f'https://api.binance.com/api/v3/order', params=params, headers={'X-MBX-APIKEY': API_KEY})
        # return response.status_code == 200
        logging.info(f"Реальный ордер (не реализован): {side}, цена: {price}, объём: {quantity}")
        return False

async def close_position(price, quantity):
    """Закрытие позиции."""
    global position, capital, position_info
    if position == 'long':
        side = 'SELL'
    elif position == 'short':
        side = 'BUY'
    else:
        return

    success = await send_order(side, price, quantity)
    if success:
        entry_price = position_info['entry_price']
        pnl = (price - entry_price) * quantity if position == 'long' else (entry_price - price) * quantity
        capital += pnl
        logging.info(f"Позиция закрыта. PnL: {pnl:.2f}, капитал: {capital:.2f}")
        position = None
        position_info = None

async def handle_signal(signal, price, quantity):
    """Обработка торгового сигнала."""
    global position, last_signal, position_info
    logging.info(f"Сигнал: {signal}, цена: {price}, объём: {quantity}")

    if signal == 'buy' and position != 'long':
        if position == 'short':
            await close_position(price, quantity)
        success = await send_order('BUY', price, quantity)
        if success:
            position = 'long'
            position_info = {'entry_price': price}
            logging.info("Открыта длинная позиция")
    elif signal == 'sell' and position != 'short':
        if position == 'long':
            await close_position(price, quantity)
        success = await send_order('SELL', price, quantity)
        if success:
            position = 'short'
            position_info = {'entry_price': price}
            logging.info("Открыта короткая позиция")

    last_signal = signal

async def process_kline(kline):
    """Обработка свечных данных и генерация сигналов."""
    close_price = float(kline['c'])
    open_price = float(kline['o'])
    high_price = float(kline['h'])
    low_price = float(kline['l'])

    # Простая стратегия: если цена закрытия выше цены открытия — покупаем, иначе — продаём
    if close_price > open_price:
        signal = 'buy'
    else:
        signal = 'sell'

    quantity = calculate_position_size(close_price)
    await handle_signal(signal, close_price, quantity)

async def connect_websocket():
    """Подключение к WebSocket‑потоку биржи."""
    url = f"wss://stream.binance.com:9443/ws/{SYMBOL.lower()}@kline_{INTERVAL}"
    while True:
        try:
            async with websockets.connect(url) as websocket:
                logging.info("Подключено к WebSocket")
                async for message in websocket:
                    data = json.loads(message)
                    if data['e'] == 'kline':
                        kline = data['k']
                        if kline['x']:  # Свеча закрыта
                            await process_kline(kline)
        except Exception as e:
            logging.error(f"Ошибка WebSocket: {e}")
            await asyncio.sleep(5)  # Переподключение через 5 секунд

async def main():
    """Основная функция."""
    logging.info("Запуск торгового бота")
    logging.info(f"Режим: {'демо' if PAPER_TRADING else 'реальный'}")
    logging.info(f"Начальный капитал: {INITIAL_CAPITAL} USD")

    await connect_websocket()

if __name__ == "__main__":
    asyncio.run(main())