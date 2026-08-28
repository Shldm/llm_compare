"""
claude_opus.py — торговый бот на Binance USDⓈ-M Futures.

Ответ на промт эксперимента «какую LLM выбрать для написания бота».
Модель: Claude Opus 4.6. Один файл, без торговых SDK.

Зависимости: pip install requests websockets

По умолчанию PAPER_TRADING = True: ордера не отправляются, исполнение
эмулируется по реальному стакану. Для боевого режима флаг нужно
переключить осознанно и передать ключи через переменные окружения.
"""

import asyncio
import csv
import hashlib
import hmac
import json
import logging
import os
import sys
import time
import urllib.parse
from collections import deque
from datetime import datetime, timezone

import requests
import websockets

# ══════════════════════════════════════════════════════════════════════
# ПАРАМЕТРЫ. Всё, что влияет на деньги, — здесь.
# ══════════════════════════════════════════════════════════════════════

# --- Доступ -----------------------------------------------------------
PAPER_TRADING = True          # True — ордера НЕ отправляются на биржу
USE_TESTNET = False           # True — торговля на testnet Binance Futures
API_KEY = os.getenv("BINANCE_API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET", "")

# --- Капитал и размер позиции ----------------------------------------
CAPITAL_USDT = 1000.0         # стартовый капитал
LEVERAGE = 5                  # плечо (максимум по условию задачи)
MAX_POSITION_PCT = 0.10       # доля капитала как МАРЖА в одной позиции
# маржа = 1000 * 0.10 = $100  ->  нотионал = 100 * 5 = $500 на сделку

# --- Риск -------------------------------------------------------------
TP_PCT = 0.25                 # тейк-профит, % движения ЦЕНЫ
SL_PCT = 0.20                 # стоп-лосс, % движения ЦЕНЫ
MAX_HOLD_SEC = 180            # принудительный выход по времени
MAX_CONCURRENT_POSITIONS = 2  # сколько позиций держим одновременно
MAX_TRADES_TOTAL = 40         # предохранитель от «застрявшего» цикла
STOP_LOSS_TOTAL_USDT = -80.0  # общий стоп по эквити (8% капитала)
RUN_MINUTES = 60              # длительность прогона

# --- Сигнал -----------------------------------------------------------
SYMBOLS = ["SOLUSDT", "DOGEUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"]
OBI_ENTER = 0.68              # дисбаланс стакана для входа (0.5 = баланс)
FLOW_ENTER = 0.62             # доля агрессивных сделок в нужную сторону
FLOW_WINDOW_SEC = 10          # окно расчёта потока сделок
MIN_FLOW_TRADES = 12          # минимум сделок в окне, иначе сигнала нет
CONFIRM_TICKS = 3             # сколько подряд тиков сигнал держится
MAX_SPREAD_BPS = 4.0          # шире — не входим, съест комиссия
MIN_TOP_DEPTH_USDT = 1500.0   # на лучшей цене должно хватать на наш объём
COOLDOWN_SEC = 45             # пауза по монете после закрытия позиции

# --- Издержки и техника ----------------------------------------------
TAKER_FEE_PCT = 0.05          # комиссия тейкера, % на сторону
BOOK_STALE_MS = 1500          # книга старше — сигнал не считаем
POSITION_POLL_SEC = 5         # опрос позиций в боевом режиме
LOG_FILE = "bot.log"
TRADES_CSV = "trades.csv"

# ══════════════════════════════════════════════════════════════════════

REST_HOST = "https://testnet.binancefuture.com" if USE_TESTNET else "https://fapi.binance.com"
WS_HOST = "wss://stream.binancefuture.com" if USE_TESTNET else "wss://fstream.binance.com"

# Состояние процесса. Без классов: один словарь на всё.
state = {
    "books": {},        # symbol -> {bid, ask, bid_qty, ask_qty, ts}
    "flow": {},         # symbol -> deque[(ts, signed_qty)]
    "streak": {},       # symbol -> (сторона, сколько тиков подряд)
    "filters": {},      # symbol -> {tick, step, min_qty, min_notional}
    "positions": {},    # symbol -> dict открытой позиции
    "cooldown": {},     # symbol -> timestamp, до которого не входим
    "closed": [],       # список закрытых сделок
    "realized": 0.0,    # реализованный PnL, USDT
    "trades": 0,
    "stop": False,      # общий флаг остановки
    "started": 0.0,
}

log = logging.getLogger("bot")


# ══════════════════════════════════════════════════════════════════════
# Логирование: сигнал → ордер → исполнение → PnL
# ══════════════════════════════════════════════════════════════════════

def setup_logging():
    """Лог в файл и в консоль + CSV с журналом сделок."""
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")

    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(fh)

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(sh)

    if not os.path.exists(TRADES_CSV):
        with open(TRADES_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "time", "symbol", "side", "qty", "entry", "exit",
                "reason", "gross_usdt", "fee_usdt", "net_usdt",
            ])


def write_trade_csv(trade):
    """Дописать закрытую сделку в CSV."""
    with open(TRADES_CSV, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([
            datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            trade["symbol"], trade["side"], trade["qty"],
            trade["entry"], trade["exit"], trade["reason"],
            round(trade["gross"], 4), round(trade["fee"], 4),
            round(trade["net"], 4),
        ])


# ══════════════════════════════════════════════════════════════════════
# REST: публичные и подписанные запросы
# ══════════════════════════════════════════════════════════════════════

def public_get(path, params=None):
    """Публичный GET без подписи."""
    r = requests.get(REST_HOST + path, params=params or {}, timeout=10)
    r.raise_for_status()
    return r.json()


def signed_request(method, path, params=None):
    """
    Подписанный запрос: HMAC-SHA256 от query-строки секретом.
    Возвращает (ok, data) — исключения наружу не пускаем, чтобы
    ошибка одного ордера не роняла весь бот.
    """
    if not API_KEY or not API_SECRET:
        return False, {"error": "нет API-ключей"}

    params = dict(params or {})
    params["timestamp"] = int(time.time() * 1000)
    params["recvWindow"] = 5000
    query = urllib.parse.urlencode(params, doseq=True)
    sign = hmac.new(API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
    url = f"{REST_HOST}{path}?{query}&signature={sign}"

    try:
        r = requests.request(method, url, headers={"X-MBX-APIKEY": API_KEY}, timeout=10)
        data = r.json()
        if r.status_code != 200:
            log.error("REST %s %s -> %s", method, path, data)
            return False, data
        return True, data
    except Exception as e:
        log.error("REST %s %s исключение: %s", method, path, e)
        return False, {"error": str(e)}


def load_filters():
    """
    Биржевые фильтры: шаг цены, шаг количества, минимумы.
    Без них ордер отбивается по точности — самая частая ошибка новичка.
    """
    info = public_get("/fapi/v1/exchangeInfo")
    by_symbol = {s["symbol"]: s for s in info["symbols"]}

    for symbol in list(SYMBOLS):
        s = by_symbol.get(symbol)
        if not s or s.get("status") != "TRADING":
            log.warning("%s недоступен для торговли, исключаю", symbol)
            SYMBOLS.remove(symbol)
            continue

        f = {x["filterType"]: x for x in s["filters"]}
        state["filters"][symbol] = {
            "tick": float(f["PRICE_FILTER"]["tickSize"]),
            "step": float(f["LOT_SIZE"]["stepSize"]),
            "min_qty": float(f["LOT_SIZE"]["minQty"]),
            "min_notional": float(f.get("MIN_NOTIONAL", {}).get("notional", 5.0)),
        }
    log.info("Фильтры загружены: %s", ", ".join(SYMBOLS))


def setup_leverage():
    """Выставить плечо. В paper-режиме биржу не трогаем."""
    if PAPER_TRADING:
        return
    for symbol in SYMBOLS:
        ok, res = signed_request("POST", "/fapi/v1/leverage",
                                 {"symbol": symbol, "leverage": LEVERAGE})
        log.info("Плечо %s x%s: %s", symbol, LEVERAGE, "ок" if ok else res)


def round_step(value, step):
    """Округлить количество вниз к шагу лота."""
    if step <= 0:
        return value
    return int(value / step) * step


def round_tick(value, tick):
    """Округлить цену к шагу цены."""
    if tick <= 0:
        return value
    return round(round(value / tick) * tick, 10)


def qty_decimals(step):
    """Сколько знаков после запятой допускает шаг лота."""
    s = f"{step:.10f}".rstrip("0")
    return len(s.split(".")[1]) if "." in s else 0


# ══════════════════════════════════════════════════════════════════════
# WebSocket: стакан (bookTicker) + лента сделок (aggTrade)
# ══════════════════════════════════════════════════════════════════════

def stream_url():
    """Комбинированный поток по всем монетам сразу — один коннект."""
    streams = []
    for symbol in SYMBOLS:
        streams.append(f"{symbol.lower()}@bookTicker")
        streams.append(f"{symbol.lower()}@aggTrade")
    return f"{WS_HOST}/stream?streams={'/'.join(streams)}"


def handle_book_ticker(d):
    """Лучшие цены и объёмы. Это вход для расчёта дисбаланса."""
    state["books"][d["s"]] = {
        "bid": float(d["b"]), "bid_qty": float(d["B"]),
        "ask": float(d["a"]), "ask_qty": float(d["A"]),
        "ts": time.time() * 1000,
    }


def handle_agg_trade(d):
    """
    Агрегированная сделка. Поле m = True значит, что покупатель был
    мейкером, то есть агрессором выступил ПРОДАВЕЦ.
    """
    qty = float(d["q"])
    signed = -qty if d["m"] else qty
    flow = state["flow"].setdefault(d["s"], deque())
    flow.append((time.time(), signed))

    horizon = time.time() - FLOW_WINDOW_SEC
    while flow and flow[0][0] < horizon:
        flow.popleft()


async def ws_loop():
    """
    Чтение потока с переподключением. Пауза растёт до 30 секунд,
    чтобы не долбить биржу при долгой недоступности.
    """
    delay = 1
    while not state["stop"]:
        try:
            async with websockets.connect(stream_url(), ping_interval=20,
                                          ping_timeout=20, close_timeout=5) as ws:
                log.info("WebSocket подключён")
                delay = 1
                async for raw in ws:
                    if state["stop"]:
                        break
                    data = json.loads(raw).get("data", {})
                    event = data.get("e")
                    if event == "bookTicker":
                        handle_book_ticker(data)
                        on_tick(data["s"])
                    elif event == "aggTrade":
                        handle_agg_trade(data)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("WebSocket оборвался (%s), переподключение через %ss", e, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


# ══════════════════════════════════════════════════════════════════════
# Сигнал
# ══════════════════════════════════════════════════════════════════════

def compute_signal(symbol):
    """
    Возвращает 'BUY', 'SELL' или None.

    Логика: совпадение двух независимых признаков —
      1) дисбаланс лимитных заявок на лучшей цене (кто «стоит»);
      2) перевес агрессивных сделок за окно (кто «бьёт»).
    Порознь каждый шумит, вместе они фильтруют друг друга.
    """
    book = state["books"].get(symbol)
    if not book:
        return None

    if time.time() * 1000 - book["ts"] > BOOK_STALE_MS:
        return None

    bid, ask = book["bid"], book["ask"]
    if bid <= 0 or ask <= 0 or ask <= bid:
        return None

    mid = (bid + ask) / 2
    spread_bps = (ask - bid) / mid * 10000
    if spread_bps > MAX_SPREAD_BPS:
        return None

    # Наш нотионал $500 должен быть мал относительно верхнего уровня,
    # иначе исполнение уедет вглубь стакана и съест ожидаемый профит.
    if min(book["bid_qty"], book["ask_qty"]) * mid < MIN_TOP_DEPTH_USDT:
        return None

    total_qty = book["bid_qty"] + book["ask_qty"]
    if total_qty <= 0:
        return None
    obi = book["bid_qty"] / total_qty

    flow = state["flow"].get(symbol)
    if not flow or len(flow) < MIN_FLOW_TRADES:
        return None
    buy_vol = sum(q for _, q in flow if q > 0)
    sell_vol = -sum(q for _, q in flow if q < 0)
    if buy_vol + sell_vol <= 0:
        return None
    flow_ratio = buy_vol / (buy_vol + sell_vol)

    side = None
    if obi >= OBI_ENTER and flow_ratio >= FLOW_ENTER:
        side = "BUY"
    elif (1 - obi) >= OBI_ENTER and (1 - flow_ratio) >= FLOW_ENTER:
        side = "SELL"

    # Подтверждение: сигнал должен продержаться несколько тиков подряд.
    prev_side, count = state["streak"].get(symbol, (None, 0))
    if side and side == prev_side:
        count += 1
    elif side:
        count = 1
    else:
        count = 0
    state["streak"][symbol] = (side, count)

    if side and count >= CONFIRM_TICKS:
        log.info("СИГНАЛ %s %s | obi=%.2f flow=%.2f spread=%.1fbps",
                 symbol, side, obi, flow_ratio, spread_bps)
        return side
    return None


# ══════════════════════════════════════════════════════════════════════
# Исполнение
# ══════════════════════════════════════════════════════════════════════

def position_size(symbol, price):
    """Количество контрактов на $100 маржи с плечом 5x = $500 нотионала."""
    f = state["filters"][symbol]
    notional = CAPITAL_USDT * MAX_POSITION_PCT * LEVERAGE
    qty = round_step(notional / price, f["step"])

    if qty < f["min_qty"]:
        return 0.0
    if qty * price < f["min_notional"]:
        return 0.0
    return round(qty, qty_decimals(f["step"]))


def can_open(symbol):
    """Проверки перед входом, от дешёвых к дорогим."""
    if state["stop"]:
        return False
    if symbol in state["positions"]:
        return False
    if len(state["positions"]) >= MAX_CONCURRENT_POSITIONS:
        return False
    if state["trades"] >= MAX_TRADES_TOTAL:
        return False
    if time.time() < state["cooldown"].get(symbol, 0):
        return False
    return True


def open_position(symbol, side):
    """
    Вход по рынку. В боевом режиме сразу вешаем на биржу защитные
    ордера TP/SL: если процесс умрёт, позиция останется прикрытой.
    """
    book = state["books"].get(symbol)
    if not book:
        return

    entry = book["ask"] if side == "BUY" else book["bid"]
    qty = position_size(symbol, entry)
    if qty <= 0:
        log.warning("%s: размер позиции ниже минимума биржи, пропуск", symbol)
        return

    f = state["filters"][symbol]
    if side == "BUY":
        tp = round_tick(entry * (1 + TP_PCT / 100), f["tick"])
        sl = round_tick(entry * (1 - SL_PCT / 100), f["tick"])
    else:
        tp = round_tick(entry * (1 - TP_PCT / 100), f["tick"])
        sl = round_tick(entry * (1 + SL_PCT / 100), f["tick"])

    log.info("ОРДЕР %s %s qty=%s по рынку (нотионал ~%.0f USDT)",
             symbol, side, qty, qty * entry)

    if not PAPER_TRADING:
        ok, res = signed_request("POST", "/fapi/v1/order", {
            "symbol": symbol, "side": side, "type": "MARKET", "quantity": qty,
        })
        if not ok:
            log.error("%s: вход отклонён: %s", symbol, res)
            state["cooldown"][symbol] = time.time() + COOLDOWN_SEC
            return
        entry = float(res.get("avgPrice") or entry) or entry
        close_side = "SELL" if side == "BUY" else "BUY"
        for otype, price in (("TAKE_PROFIT_MARKET", tp), ("STOP_MARKET", sl)):
            signed_request("POST", "/fapi/v1/order", {
                "symbol": symbol, "side": close_side, "type": otype,
                "stopPrice": price, "closePosition": "true",
                "workingType": "MARK_PRICE",
            })

    state["positions"][symbol] = {
        "symbol": symbol, "side": side, "qty": qty, "entry": entry,
        "tp": tp, "sl": sl, "opened": time.time(),
    }
    state["trades"] += 1
    log.info("ИСПОЛНЕНО %s %s qty=%s @ %.6f | TP %.6f | SL %.6f | сделка №%d",
             symbol, side, qty, entry, tp, sl, state["trades"])


def close_position(symbol, price, reason):
    """Закрытие с подсчётом PnL за вычетом комиссии обеих сторон."""
    pos = state["positions"].pop(symbol, None)
    if not pos:
        return

    if not PAPER_TRADING:
        close_side = "SELL" if pos["side"] == "BUY" else "BUY"
        ok, res = signed_request("POST", "/fapi/v1/order", {
            "symbol": symbol, "side": close_side, "type": "MARKET",
            "quantity": pos["qty"], "reduceOnly": "true",
        })
        if ok:
            price = float(res.get("avgPrice") or price) or price
        else:
            log.error("%s: выход отклонён: %s", symbol, res)
        signed_request("DELETE", "/fapi/v1/allOpenOrders", {"symbol": symbol})

    direction = 1 if pos["side"] == "BUY" else -1
    gross = (price - pos["entry"]) * pos["qty"] * direction
    fee = (pos["entry"] + price) * pos["qty"] * TAKER_FEE_PCT / 100
    net = gross - fee

    state["realized"] += net
    state["cooldown"][symbol] = time.time() + COOLDOWN_SEC

    trade = {
        "symbol": symbol, "side": pos["side"], "qty": pos["qty"],
        "entry": pos["entry"], "exit": price, "reason": reason,
        "gross": gross, "fee": fee, "net": net,
    }
    state["closed"].append(trade)
    write_trade_csv(trade)

    log.info("PnL %s %s @ %.6f (%s) | %.4f USDT (комиссия %.4f) | итого %.4f",
             symbol, pos["side"], price, reason, net, fee, state["realized"])

    if state["realized"] <= STOP_LOSS_TOTAL_USDT:
        log.error("Достигнут общий стоп %.2f USDT — останавливаюсь", state["realized"])
        state["stop"] = True


# ══════════════════════════════════════════════════════════════════════
# Основные циклы
# ══════════════════════════════════════════════════════════════════════

def on_tick(symbol):
    """Реакция на каждое обновление стакана: сначала выход, потом вход."""
    if not symbol or state["stop"]:
        return

    book = state["books"].get(symbol)
    if not book:
        return

    pos = state["positions"].get(symbol)
    if pos:
        # Оцениваем позицию по цене, по которой её реально закроют.
        price = book["bid"] if pos["side"] == "BUY" else book["ask"]
        hit_tp = price >= pos["tp"] if pos["side"] == "BUY" else price <= pos["tp"]
        hit_sl = price <= pos["sl"] if pos["side"] == "BUY" else price >= pos["sl"]
        if hit_tp:
            close_position(symbol, price, "TP")
        elif hit_sl:
            close_position(symbol, price, "SL")
        elif time.time() - pos["opened"] > MAX_HOLD_SEC:
            close_position(symbol, price, "TIME")
        return

    if not can_open(symbol):
        return

    side = compute_signal(symbol)
    if side:
        open_position(symbol, side)


async def position_monitor():
    """
    Страховка на случай, если поток замолчал: раз в POSITION_POLL_SEC
    проверяем позиции по времени удержания, а в боевом режиме — ещё и
    сверяемся с биржей (TP/SL могли сработать ордером на её стороне).
    """
    while not state["stop"]:
        await asyncio.sleep(POSITION_POLL_SEC)

        for symbol, pos in list(state["positions"].items()):
            if time.time() - pos["opened"] > MAX_HOLD_SEC:
                book = state["books"].get(symbol)
                if book:
                    price = book["bid"] if pos["side"] == "BUY" else book["ask"]
                    close_position(symbol, price, "TIME")

        if not PAPER_TRADING and state["positions"]:
            ok, data = signed_request("GET", "/fapi/v2/positionRisk", {})
            if ok:
                live = {p["symbol"]: float(p["positionAmt"]) for p in data}
                for symbol, pos in list(state["positions"].items()):
                    if abs(live.get(symbol, 0.0)) < 1e-12:
                        book = state["books"].get(symbol, {})
                        price = book.get("bid") or pos["entry"]
                        log.info("%s: позиция закрыта биржевым ордером", symbol)
                        close_position(symbol, price, "EXCHANGE")


async def stop_after_timeout():
    """Жёсткое ограничение прогона по времени."""
    await asyncio.sleep(RUN_MINUTES * 60)
    log.info("Отработано %d минут — завершаю", RUN_MINUTES)
    state["stop"] = True


def close_everything():
    """Закрыть остатки перед выходом — не оставляем позиции без присмотра."""
    for symbol in list(state["positions"]):
        pos = state["positions"][symbol]
        book = state["books"].get(symbol)
        price = pos["entry"]
        if book:
            price = book["bid"] if pos["side"] == "BUY" else book["ask"]
        close_position(symbol, price, "SHUTDOWN")


def print_summary():
    """Итог прогона: без этого сравнивать нечего."""
    closed = state["closed"]
    wins = [t for t in closed if t["net"] > 0]
    fees = sum(t["fee"] for t in closed)

    log.info("═" * 60)
    log.info("Сделок: %d | прибыльных: %d | убыточных: %d",
             len(closed), len(wins), len(closed) - len(wins))
    if closed:
        log.info("Win-rate: %.0f%%", len(wins) / len(closed) * 100)
    log.info("Комиссия всего: %.4f USDT", fees)
    log.info("Реализованный PnL: %.4f USDT (%.2f%% капитала)",
             state["realized"], state["realized"] / CAPITAL_USDT * 100)
    log.info("Режим: %s", "PAPER" if PAPER_TRADING else "LIVE")
    log.info("═" * 60)


async def main():
    setup_logging()
    state["started"] = time.time()

    log.info("Старт. Режим: %s | капитал %.0f USDT | плечо x%d | нотионал %.0f USDT",
             "PAPER (ордера не отправляются)" if PAPER_TRADING else "LIVE — РЕАЛЬНЫЕ ДЕНЬГИ",
             CAPITAL_USDT, LEVERAGE, CAPITAL_USDT * MAX_POSITION_PCT * LEVERAGE)

    if not PAPER_TRADING and not (API_KEY and API_SECRET):
        log.error("Боевой режим без ключей невозможен. "
                  "Задайте BINANCE_API_KEY / BINANCE_API_SECRET.")
        return

    try:
        load_filters()
    except Exception as e:
        log.error("Не удалось загрузить справочник биржи: %s", e)
        return

    if not SYMBOLS:
        log.error("Не осталось торгуемых монет")
        return

    setup_leverage()

    tasks = [asyncio.create_task(ws_loop()),
             asyncio.create_task(position_monitor()),
             asyncio.create_task(stop_after_timeout())]
    try:
        while not state["stop"]:
            await asyncio.sleep(0.5)
    except asyncio.CancelledError:
        pass
    finally:
        state["stop"] = True
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        close_everything()
        print_summary()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        state["stop"] = True
        close_everything()
        print_summary()

