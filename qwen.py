#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SCALPER-60 — бот для максимизации PnL за первые 60 минут работы.
Биржа: Binance (публичный REST + WebSocket).
Стратегия: агрессивный скальпинг на 1m свечах по топ-волатильным парам.
Режим: paper-trading (по умолчанию) / live (при наличии API-ключей).
"""

# ============================================================================
# 1. РИСК-ПАРАМЕТРЫ И КОНФИГУРАЦИЯ (вынесены в начало файла)
# ============================================================================
CONFIG = {
    # Режим: "paper" (эмуляция) или "live" (реальные ордера)
    "MODE": "paper",

    # API-ключи Binance (нужны только для live-режима)
    "API_KEY": "",
    "API_SECRET": "",

    # Капитал и риск
    "INITIAL_CAPITAL": 1000.0,          # стартовый депозит, USD
    "MAX_LEVERAGE": 5,                  # максимальное плечо
    "POSITION_SIZE_PCT": 0.10,          # доля капитала в одной позиции (10%)
    "MAX_OPEN_POSITIONS": 5,            # максимум одновременных позиций
    "RISK_PER_TRADE_ATR": 1.0,          # стоп = 1 * ATR
    "REWARD_PER_TRADE_ATR": 1.8,        # тейк = 1.8 * ATR (R:R ≈ 1:1.8)
    "TRAILING_STOP_ATR": 1.2,           # трейлинг-стоп после активации тейка
    "TRAILING_ACTIVATE_ATR": 1.0,       # активация трейла при +1.0 ATR

    # Таймфрейм и сессия
    "TIMEFRAME": "1m",                  # рабочая свеча
    "SESSION_MINUTES": 60,              # длительность сессии
    "TOP_SYMBOLS_COUNT": 6,             # сколько пар отбирать

    # Параметры индикаторов
    "EMA_FAST": 9,
    "EMA_SLOW": 21,
    "RSI_PERIOD": 14,
    "RSI_LONG_ZONE": (25, 42),          # зона входа в лонг
    "RSI_SHORT_ZONE": (58, 75),         # зона входа в шорт
    "BB_PERIOD": 20,
    "BB_STD": 2.0,
    "VOL_MA_PERIOD": 20,                # период MA объёма
    "VOL_MULT": 1.2,                    # объём должен быть выше среднего в X раз
    "MIN_CANDLES": 30,                  # минимум свечей для старта торговли

    # Сеть
    "REST_BASE": "https://fapi.binance.com",
    "WS_BASE": "wss://fstream.binance.com/ws",
    "REQUEST_TIMEOUT": 10,
    "WS_PING_INTERVAL": 20,
    "WS_RECONNECT_BASE": 2,
    "WS_RECONNECT_MAX": 30,

    # Логирование
    "LOG_FILE": "scalper_60.log",
    "TRADES_FILE": "trades.csv",
}

# ============================================================================
# 2. ИМПОРТЫ
# ============================================================================
import os
import sys
import time
import json
import hmac
import hashlib
import logging
import threading
import traceback
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlencode

import requests
import websocket
import numpy as np

# ============================================================================
# 3. ЛОГГЕР
# ============================================================================
def setup_logger() -> logging.Logger:
    logger = logging.getLogger("SCALPER")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)
    try:
        fh = logging.FileHandler(CONFIG["LOG_FILE"], encoding="utf-8")
        fh.setFormatter(fmt)
        logger.addHandler(fh)
    except Exception as e:
        logger.warning(f"Не удалось открыть файл лога: {e}")
    return logger

log = setup_logger()

# ============================================================================
# 4. ИНДИКАТОРЫ (чистый numpy, без TA-Lib)
# ============================================================================
class Indicators:
    @staticmethod
    def ema(values: np.ndarray, period: int) -> np.ndarray:
        if len(values) < period:
            return np.full_like(values, np.nan, dtype=float)
        out = np.empty_like(values, dtype=float)
        out[:period] = np.nan
        k = 2.0 / (period + 1)
        out[period - 1] = np.mean(values[:period])
        for i in range(period, len(values)):
            out[i] = values[i] * k + out[i - 1] * (1 - k)
        return out

    @staticmethod
    def rsi(values: np.ndarray, period: int) -> np.ndarray:
        if len(values) < period + 1:
            return np.full_like(values, np.nan, dtype=float)
        deltas = np.diff(values)
        gains = np.where(deltas > 0, deltas, 0.0)
        losses = np.where(deltas < 0, -deltas, 0.0)
        out = np.full(len(values), np.nan, dtype=float)
        avg_gain = np.mean(gains[:period])
        avg_loss = np.mean(losses[:period])
        if avg_loss == 0:
            out[period] = 100.0
        else:
            out[period] = 100.0 - 100.0 / (1 + avg_gain / avg_loss)
        for i in range(period, len(deltas)):
            avg_gain = (avg_gain * (period - 1) + gains[i]) / period
            avg_loss = (avg_loss * (period - 1) + losses[i]) / period
            if avg_loss == 0:
                out[i + 1] = 100.0
            else:
                out[i + 1] = 100.0 - 100.0 / (1 + avg_gain / avg_loss)
        return out

    @staticmethod
    def bollinger(values: np.ndarray, period: int, std_mult: float
                  ) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
        out_mid = np.full_like(values, np.nan, dtype=float)
        out_up = np.full_like(values, np.nan, dtype=float)
        out_dn = np.full_like(values, np.nan, dtype=float)
        for i in range(period - 1, len(values)):
            window = values[i - period + 1:i + 1]
            m = float(np.mean(window))
            s = float(np.std(window, ddof=0))
            out_mid[i] = m
            out_up[i] = m + std_mult * s
            out_dn[i] = m - std_mult * s
        return out_mid, out_up, out_dn

    @staticmethod
    def atr(high: np.ndarray, low: np.ndarray, close: np.ndarray,
            period: int) -> np.ndarray:
        if len(close) < 2:
            return np.full_like(close, np.nan, dtype=float)
        prev_c = np.roll(close, 1)
        prev_c[0] = close[0]
        tr = np.maximum(high - low,
                        np.maximum(np.abs(high - prev_c),
                                   np.abs(low - prev_c)))
        out = np.full_like(close, np.nan, dtype=float)
        if len(tr) < period:
            return out
        out[period - 1] = float(np.mean(tr[:period]))
        for i in range(period, len(tr)):
            out[i] = (out[i - 1] * (period - 1) + tr[i]) / period
        return out

    @staticmethod
    def sma(values: np.ndarray, period: int) -> np.ndarray:
        out = np.full_like(values, np.nan, dtype=float)
        if len(values) < period:
            return out
        cs = np.cumsum(values)
        out[period - 1] = cs[period - 1] / period
        out[period:] = (cs[period:] - cs[:-period]) / period
        return out

# ============================================================================
# 5. BINANCE REST CLIENT
# ============================================================================
class BinanceClient:
    def __init__(self, api_key: str = "", api_secret: str = ""):
        self.base = CONFIG["REST_BASE"]
        self.api_key = api_key
        self.api_secret = api_secret
        self.session = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": self.api_key})

    # ---------- публичные методы ----------
    def get(self, path: str, params: Optional[Dict] = None,
            signed: bool = False) -> dict:
        params = params or {}
        url = self.base + path
        if signed:
            params["timestamp"] = int(time.time() * 1000)
            params["recvWindow"] = 5000
            query = urlencode(params)
            sig = hmac.new(self.api_secret.encode(), query.encode(),
                           hashlib.sha256).hexdigest()
            params["signature"] = sig
        for attempt in range(3):
            try:
                r = self.session.get(url, params=params,
                                     timeout=CONFIG["REQUEST_TIMEOUT"])
                if r.status_code == 429 or r.status_code == 418:
                    wait = int(r.headers.get("Retry-After", 5))
                    log.warning(f"Rate limit, ждём {wait}с")
                    time.sleep(wait)
                    continue
                r.raise_for_status()
                return r.json()
            except requests.RequestException as e:
                log.warning(f"REST GET {path} ошибка (попытка {attempt+1}): {e}")
                time.sleep(1 + attempt)
        raise RuntimeError(f"REST GET {path} провалился")

    def post(self, path: str, params: Optional[Dict] = None) -> dict:
        params = params or {}
        url = self.base + path
        params["timestamp"] = int(time.time() * 1000)
        params["recvWindow"] = 5000
        query = urlencode(params)
        sig = hmac.new(self.api_secret.encode(), query.encode(),
                       hashlib.sha256).hexdigest()
        params["signature"] = sig
        for attempt in range(3):
            try:
                r = self.session.post(url, params=params,
                                      timeout=CONFIG["REQUEST_TIMEOUT"])
                r.raise_for_status()
                return r.json()
            except requests.RequestException as e:
                log.warning(f"REST POST {path} ошибка (попытка {attempt+1}): {e}")
                time.sleep(1 + attempt)
        raise RuntimeError(f"REST POST {path} провалился")

    # ---------- рыночные данные ----------
    def get_exchange_info(self) -> dict:
        return self.get("/fapi/v1/exchangeInfo")

    def get_ticker_24h(self) -> List[dict]:
        return self.get("/fapi/v1/ticker/24hr")

    def get_klines(self, symbol: str, interval: str = "1m",
                   limit: int = 100) -> List[list]:
        return self.get("/fapi/v1/klines",
                        {"symbol": symbol, "interval": interval,
                         "limit": limit})

    # ---------- торговые методы (только для live) ----------
    def set_leverage(self, symbol: str, leverage: int) -> dict:
        return self.post("/fapi/v1/leverage",
                         {"symbol": symbol, "leverage": leverage})

    def place_order(self, symbol: str, side: str, order_type: str,
                    quantity: float, price: Optional[float] = None,
                    stop_price: Optional[float] = None,
                    close_position: bool = False) -> dict:
        p = {"symbol": symbol, "side": side, "type": order_type,
             "quantity": f"{quantity}"}
        if order_type == "LIMIT" and price is not None:
            p["price"] = f"{price}"
            p["timeInForce"] = "GTC"
        if order_type == "STOP_MARKET" and stop_price is not None:
            p["stopPrice"] = f"{stop_price}"
            p["closePosition"] = "true" if close_position else "false"
        if order_type == "TAKE_PROFIT_MARKET" and stop_price is not None:
            p["stopPrice"] = f"{stop_price}"
            p["closePosition"] = "true" if close_position else "false"
        return self.post("/fapi/v1/order", p)

    def cancel_symbol_orders(self, symbol: str) -> dict:
        return self.post("/fapi/v1/allOpenOrders", {"symbol": symbol})

# ============================================================================
# 6. PAPER TRADER (эмуляция исполнения)
# ============================================================================
class PaperTrader:
    """Эмулирует исполнение по рыночной цене с учётом комиссии и проскальзывания."""
    def __init__(self, initial_capital: float):
        self.cash = float(initial_capital)
        self.initial_capital = float(initial_capital)
        self.commission = 0.0004  # 0.04% taker
        self.slippage = 0.0002    # 0.02% проскальзывание

    def equity(self, positions: Dict[str, dict], prices: Dict[str, float]) -> float:
        eq = self.cash
        for sym, pos in positions.items():
            if sym in prices:
                price = prices[sym]
                if pos["side"] == "BUY":
                    eq += pos["qty"] * (price - pos["entry"])
                else:
                    eq += pos["qty"] * (pos["entry"] - price)
        return eq

    def open_position(self, symbol: str, side: str, qty: float,
                      price: float) -> dict:
        slip = price * (1 + self.slippage) if side == "BUY" \
            else price * (1 - self.slippage)
        cost = qty * slip
        fee = cost * self.commission
        self.cash -= fee
        return {"entry": slip, "qty": qty, "side": side,
                "fee_open": fee, "opened_at": time.time()}

    def close_position(self, pos: dict, price: float) -> Tuple[float, float]:
        slip = price * (1 - self.slippage) if pos["side"] == "BUY" \
            else price * (1 + self.slippage)
        gross = pos["qty"] * (slip - pos["entry"]) if pos["side"] == "BUY" \
            else pos["qty"] * (pos["entry"] - slip)
        fee = abs(pos["qty"] * slip) * self.commission
        net = gross - fee - pos.get("fee_open", 0.0)
        self.cash += net
        return net, fee

# ============================================================================
# 7. СТРАТЕГИЯ
# ============================================================================
class Strategy:
    """
    Скальпинг по 1m свечам:
    - Лонг:  тренд вверх (EMA9 > EMA21), откат в зону RSI (25..42),
             касание/пробой нижней BB, подтверждение объёмом.
    - Шорт:  тренд вниз (EMA9 < EMA21), откат в зону RSI (58..75),
             касание/пробой верхней BB, подтверждение объёмом.
    """
    def __init__(self):
        self.c = CONFIG

    def compute(self, candles: np.ndarray) -> Optional[dict]:
        """
        candles: shape (N, 6) -> [open, high, low, close, volume, close_time]
        Возвращает {'signal': 'LONG'|'SHORT'|None, 'sl': float, 'tp': float}
        """
        if candles.shape[0] < self.c["MIN_CANDLES"]:
            return None
        o, h, l, c, v, _ = candles.T
        ema_f = Indicators.ema(c, self.c["EMA_FAST"])
        ema_s = Indicators.ema(c, self.c["EMA_SLOW"])
        rsi = Indicators.rsi(c, self.c["RSI_PERIOD"])
        mid, up, dn = Indicators.bollinger(c, self.c["BB_PERIOD"],
                                           self.c["BB_STD"])
        atr = Indicators.atr(h, l, c, self.c["BB_PERIOD"])
        vol_ma = Indicators.sma(v, self.c["VOL_MA_PERIOD"])

        i = -1
        if np.isnan(ema_f[i]) or np.isnan(ema_s[i]) or np.isnan(rsi[i]):
            return None
        if np.isnan(atr[i]) or atr[i] <= 0:
            return None
        if np.isnan(vol_ma[i]) or vol_ma[i] <= 0:
            return None

        price = float(c[i])
        atr_v = float(atr[i])
        rsi_v = float(rsi[i])
        vol_v = float(v[i])
        vol_ma_v = float(vol_ma[i])

        # Фильтр волатильности: ATR должен быть > 0.15% цены (иначе нечего ловить)
        if atr_v < price * 0.0015:
            return None

        # Фильтр объёма
        if vol_v < vol_ma_v * self.c["VOL_MULT"]:
            return None

        # --- LONG ---
        if (ema_f[i] > ema_s[i]
                and self.c["RSI_LONG_ZONE"][0] <= rsi_v <= self.c["RSI_LONG_ZONE"][1]
                and price <= dn[i] * 1.001):
            sl = price - self.c["RISK_PER_TRADE_ATR"] * atr_v
            tp = price + self.c["REWARD_PER_TRADE_ATR"] * atr_v
            return {"signal": "LONG", "sl": sl, "tp": tp, "atr": atr_v,
                    "rsi": rsi_v, "price": price}

        # --- SHORT ---
        if (ema_f[i] < ema_s[i]
                and self.c["RSI_SHORT_ZONE"][0] <= rsi_v <= self.c["RSI_SHORT_ZONE"][1]
                and price >= up[i] * 0.999):
            sl = price + self.c["RISK_PER_TRADE_ATR"] * atr_v
            tp = price - self.c["REWARD_PER_TRADE_ATR"] * atr_v
            return {"signal": "SHORT", "sl": sl, "tp": tp, "atr": atr_v,
                    "rsi": rsi_v, "price": price}

        return None

# ============================================================================
# 8. УПРАВЛЕНИЕ ПОЗИЦИЯМИ И СЕССИЕЙ
# ============================================================================
class Session:
    def __init__(self, client: BinanceClient, mode: str):
        self.client = client
        self.mode = mode
        self.paper = PaperTrader(CONFIG["INITIAL_CAPITAL"])
        self.positions: Dict[str, dict] = {}   # symbol -> pos
        self.prices: Dict[str, float] = {}
        self.symbols: List[str] = []
        self.strategy = Strategy()
        self.candles: Dict[str, List[list]] = {}
        self.trades_log: List[dict] = []
        self.lock = threading.Lock()
        self.start_equity = CONFIG["INITIAL_CAPITAL"]
        self.peak_equity = CONFIG["INITIAL_CAPITAL"]
        self.start_time = time.time()
        self._init_symbols()
        self._write_trades_header()

    # ---------- инициализация списка символов ----------
    def _init_symbols(self):
        log.info("Отбор топ-пар по 24h объёму...")
        try:
            tickers = self.client.get_ticker_24h()
            usdt = [t for t in tickers
                    if t["symbol"].endswith("USDT")
                    and not t["symbol"].endswith("UPUSDT")
                    and not t["symbol"].endswith("DOWNUSDT")
                    and float(t.get("quoteVolume", 0)) > 0]
            usdt.sort(key=lambda t: float(t["quoteVolume"]), reverse=True)
            # берём самые волатильные среди топ-по-объёму
            top = usdt[: max(30, CONFIG["TOP_SYMBOLS_COUNT"] * 5)]
            for t in top:
                t["_volatility"] = abs(float(t["priceChangePercent"]))
            top.sort(key=lambda t: t["_volatility"], reverse=True)
            self.symbols = [t["symbol"] for t in top[:CONFIG["TOP_SYMBOLS_COUNT"]]]
            log.info(f"Рабочие пары: {self.symbols}")
        except Exception as e:
            log.error(f"Не удалось получить список пар: {e}")
            self.symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"]
            log.warning(f"Используем дефолт: {self.symbols}")

        # предзагрузка свечей
        for sym in self.symbols:
            try:
                kl = self.client.get_klines(sym, CONFIG["TIMEFRAME"], 100)
                self.candles[sym] = kl
                if kl:
                    self.prices[sym] = float(kl[-1][4])
            except Exception as e:
                log.warning(f"Не удалось загрузить свечи {sym}: {e}")

    # ---------- обновление свечи ----------
    def on_kline(self, symbol: str, kline: dict):
        """Вызывается из WebSocket при каждом обновлении 1m kline."""
        k = kline.get("k", {})
        if not k or k.get("s") != symbol:
            return
        row = [
            float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"]),
            float(k["v"]), int(k["T"]),
        ]
        with self.lock:
            self.prices[symbol] = row[3]
            buf = self.candles.get(symbol, [])
            if buf and buf[-1][5] == row[5]:
                buf[-1] = row
            else:
                buf.append(row)
                if len(buf) > 200:
                    buf = buf[-200:]
            self.candles[symbol] = buf

            # проверяем сигналы и стопы/тейки только на ЗАКРЫТОЙ свече
            if k.get("x", False):
                self._check_exits(symbol, row[3])
                self._check_entries(symbol)

    # ---------- проверка входов ----------
    def _check_entries(self, symbol: str):
        if symbol not in self.candles:
            return
        if len(self.positions) >= CONFIG["MAX_OPEN_POSITIONS"]:
            return
        if symbol in self.positions:
            return
        arr = np.array(self.candles[symbol], dtype=float)
        sig = self.strategy.compute(arr)
        if not sig:
            return

        side = "BUY" if sig["signal"] == "LONG" else "SELL"
        price = self.prices.get(symbol, sig["price"])
        equity = self._equity()
        risk_usd = equity * CONFIG["POSITION_SIZE_PCT"]
        # размер позиции в контрактах (USD-нотионал)
        qty_usd = risk_usd * CONFIG["MAX_LEVERAGE"]
        qty = qty_usd / price if price > 0 else 0
        if qty <= 0:
            return

        log.info(f"📥 СИГНАЛ {symbol} {sig['signal']} | цена={price:.5g} "
                 f"RSI={sig['rsi']:.1f} ATR={sig['atr']:.5g} "
                 f"SL={sig['sl']:.5g} TP={sig['tp']:.5g}")

        if self.mode == "live":
            try:
                self.client.set_leverage(symbol, CONFIG["MAX_LEVERAGE"])
                resp = self.client.place_order(
                    symbol=symbol, side=side, order_type="MARKET",
                    quantity=round(qty, 6))
                fill_price = float(resp.get("avgPrice", price))
            except Exception as e:
                log.error(f"Ошибка ордера {symbol}: {e}")
                return
        else:
            fill_price = price

        with self.lock:
            pos = self.paper.open_position(symbol, side, qty, fill_price)
            pos["sl"] = sig["sl"]
            pos["tp"] = sig["tp"]
            pos["atr"] = sig["atr"]
            pos["trail_active"] = False
            pos["trail_high"] = fill_price if side == "BUY" else fill_price
            pos["signal"] = sig["signal"]
            self.positions[symbol] = pos

        self._log_trade("OPEN", symbol, sig["signal"], fill_price, qty, 0.0, 0.0)

    # ---------- проверка выходов ----------
    def _check_exits(self, symbol: str, current_price: float):
        if symbol not in self.positions:
            return
        pos = self.positions[symbol]
        reason = None
        exit_price = current_price

        if pos["side"] == "BUY":
            # стоп
            if current_price <= pos["sl"]:
                reason = "STOP"
                exit_price = pos["sl"]
            # тейк
            elif current_price >= pos["tp"]:
                reason = "TP"
                exit_price = pos["tp"]
            # трейлинг-стоп
            else:
                pos["trail_high"] = max(pos["trail_high"], current_price)
                gain = current_price - pos["entry"]
                if gain >= CONFIG["TRAILING_ACTIVATE_ATR"] * pos["atr"]:
                    pos["trail_active"] = True
                if pos["trail_active"]:
                    trail_level = (pos["trail_high"]
                                   - CONFIG["TRAILING_STOP_ATR"] * pos["atr"])
                    if current_price <= trail_level:
                        reason = "TRAIL"
                        exit_price = trail_level
        else:  # SELL
            if current_price >= pos["sl"]:
                reason = "STOP"
                exit_price = pos["sl"]
            elif current_price <= pos["tp"]:
                reason = "TP"
                exit_price = pos["tp"]
            else:
                pos["trail_high"] = min(pos["trail_high"], current_price)
                gain = pos["entry"] - current_price
                if gain >= CONFIG["TRAILING_ACTIVATE_ATR"] * pos["atr"]:
                    pos["trail_active"] = True
                if pos["trail_active"]:
                    trail_level = (pos["trail_high"]
                                   + CONFIG["TRAILING_STOP_ATR"] * pos["atr"])
                    if current_price >= trail_level:
                        reason = "TRAIL"
                        exit_price = trail_level

        if reason:
            self._close_position(symbol, exit_price, reason)

    def _close_position(self, symbol: str, price: float, reason: str):
        with self.lock:
            pos = self.positions.pop(symbol, None)
        if not pos:
            return

        if self.mode == "live":
            try:
                close_side = "SELL" if pos["side"] == "BUY" else "BUY"
                self.client.place_order(
                    symbol=symbol, side=close_side, order_type="MARKET",
                    quantity=round(pos["qty"], 6),
                    close_position=True)
            except Exception as e:
                log.error(f"Ошибка закрытия {symbol}: {e}")

        net, fee = self.paper.close_position(pos, price)
        pnl_pct = net / (pos["entry"] * pos["qty"]) * 100
        emoji = "✅" if net >= 0 else "❌"
        log.info(f"{emoji} ЗАКРЫТА {symbol} {pos['side']} | причина={reason} "
                 f"вход={pos['entry']:.5g} выход={price:.5g} "
                 f"PnL=${net:+.2f} ({pnl_pct:+.2f}%) fee=${fee:.2f}")

        self._log_trade("CLOSE", symbol, pos["signal"], pos["entry"],
                        pos["qty"], net, fee,
                        extra={"reason": reason, "exit_price": price})

    # ---------- утилиты ----------
    def _equity(self) -> float:
        return self.paper.equity(self.positions, self.prices)

    def _write_trades_header(self):
        try:
            with open(CONFIG["TRADES_FILE"], "w", encoding="utf-8") as f:
                f.write("time,action,symbol,side,price,qty,pnl,fee,meta\n")
        except Exception:
            pass

    def _log_trade(self, action: str, symbol: str, side: str,
                   price: float, qty: float, pnl: float, fee: float,
                   extra: Optional[dict] = None):
        meta = json.dumps(extra or {}, ensure_ascii=False)
        row = (f"{datetime.now(timezone.utc).isoformat()},{action},{symbol},"
               f"{side},{price},{qty},{pnl},{fee},{meta}\n")
        try:
            with open(CONFIG["TRADES_FILE"], "a", encoding="utf-8") as f:
                f.write(row)
        except Exception:
            pass
        self.trades_log.append({
            "time": time.time(), "action": action, "symbol": symbol,
            "side": side, "price": price, "qty": qty, "pnl": pnl, "fee": fee,
        })

    def status(self) -> dict:
        eq = self._equity()
        self.peak_equity = max(self.peak_equity, eq)
        return {
            "equity": eq,
            "cash": self.paper.cash,
            "open": len(self.positions),
            "trades": len(self.trades_log),
            "pnl_abs": eq - self.start_equity,
            "pnl_pct": (eq / self.start_equity - 1) * 100,
            "drawdown_pct": (1 - eq / self.peak_equity) * 100
                            if self.peak_equity > 0 else 0,
            "elapsed_min": (time.time() - self.start_time) / 60,
        }

# ============================================================================
# 9. WEBSOCKET С RECONNECT
# ============================================================================
class StreamsManager:
    def __init__(self, session: Session):
        self.session = session
        self.ws: Optional[websocket.WebSocketApp] = None
        self.thread: Optional[threading.Thread] = None
        self.stop = False
        self.reconnect_delay = CONFIG["WS_RECONNECT_BASE"]

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _build_url(self) -> str:
        streams = "/".join(f"{s.lower()}@kline_{CONFIG['TIMEFRAME']}"
                           for s in self.session.symbols)
        return f"{CONFIG['WS_BASE']}/{streams}"

    def _run(self):
        while not self.stop:
            url = self._build_url()
            log.info(f"WS подключаюсь: {url}")
            self.ws = websocket.WebSocketApp(
                url,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=self._on_open,
            )
            self.ws.run_forever(
                ping_interval=CONFIG["WS_PING_INTERVAL"],
                ping_timeout=10,
            )
            if self.stop:
                break
            log.warning(f"WS отключён, reconnect через {self.reconnect_delay}с")
            time.sleep(self.reconnect_delay)
            self.reconnect_delay = min(self.reconnect_delay * 2,
                                       CONFIG["WS_RECONNECT_MAX"])

    def _on_open(self, ws):
        log.info("WS соединение установлено")
        self.reconnect_delay = CONFIG["WS_RECONNECT_BASE"]

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            sym = data.get("s") or (data.get("k", {}) or {}).get("s")
            if sym:
                self.session.on_kline(sym, data)
        except Exception as e:
            log.warning(f"WS parse error: {e}")

    def _on_error(self, ws, error):
        log.warning(f"WS error: {error}")

    def _on_close(self, ws, close_status, close_msg):
        log.info(f"WS closed: {close_status} {close_msg}")

    def shutdown(self):
        self.stop = True
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

# ============================================================================
# 10. ГЛАВНЫЙ ЦИКЛ
# ============================================================================
class Bot:
    def __init__(self):
        self.client = BinanceClient(CONFIG["API_KEY"], CONFIG["API_SECRET"])
        self.session = Session(self.client, CONFIG["MODE"])
        self.streams = StreamsManager(self.session)
        self.stop = False

    def run(self):
        log.info("=" * 70)
        log.info(f"SCALPER-60 стартует | режим={CONFIG['MODE']} "
                 f"| капитал=${CONFIG['INITIAL_CAPITAL']} "
                 f"| плечо={CONFIG['MAX_LEVERAGE']}x "
                 f"| сессия={CONFIG['SESSION_MINUTES']}мин")
        log.info("=" * 70)

        self.streams.start()
        deadline = time.time() + CONFIG["SESSION_MINUTES"] * 60
        status_interval = 30  # отчёт каждые 30 секунд

        try:
            last_status = 0
            while time.time() < deadline and not self.stop:
                now = time.time()
                if now - last_status >= status_interval:
                    s = self.session.status()
                    remaining = max(0, int(deadline - now))
                    log.info(
                        f"⏱  t+{s['elapsed_min']:.1f}мин | "
                        f"equity=${s['equity']:.2f} | "
                        f"PnL=${s['pnl_abs']:+.2f} ({s['pnl_pct']:+.2f}%) | "
                        f"DD={s['drawdown_pct']:.2f}% | "
                        f"открыто={s['open']} | сделок={s['trades']} | "
                        f"осталось={remaining}с"
                    )
                    last_status = now

                # жёсткий риск-стоп: если потеряли > 15% капитала — выходим
                s = self.session.status()
                if s["pnl_pct"] <= -15.0:
                    log.warning("🛑 Достигнут жёсткий стоп сессии (-15%), завершаем")
                    break

                time.sleep(2)
        except KeyboardInterrupt:
            log.info("Получен Ctrl+C, завершаем...")
        finally:
            self._shutdown()

    def _shutdown(self):
        log.info("Закрытие всех открытых позиций...")
        self.streams.shutdown()
        # закрываем позиции по текущим ценам
        for sym in list(self.session.positions.keys()):
            price = self.session.prices.get(sym)
            if price:
                self.session._close_position(sym, price, "SESSION_END")

        s = self.session.status()
        log.info("=" * 70)
        log.info("ИТОГ СЕССИИ")
        log.info(f"  Стартовый капитал : ${self.session.start_equity:.2f}")
        log.info(f"  Финальный equity  : ${s['equity']:.2f}")
        log.info(f"  Абсолютный PnL    : ${s['pnl_abs']:+.2f}")
        log.info(f"  Относительный PnL : {s['pnl_pct']:+.2f}%")
        log.info(f"  Макс. просадка    : {s['drawdown_pct']:.2f}%")
        log.info(f"  Всего сделок      : {len(self.session.trades_log)}")
        log.info(f"  Лог trades        : {CONFIG['TRADES_FILE']}")
        log.info(f"  Лог событий       : {CONFIG['LOG_FILE']}")
        log.info("=" * 70)

# ============================================================================
# 11. ENTRY POINT
# ============================================================================
def main():
    if CONFIG["MODE"] == "live":
        if not CONFIG["API_KEY"] or not CONFIG["API_SECRET"]:
            log.error("В live-режиме нужны API_KEY и API_SECRET. "
                      "Переключаю на paper.")
            CONFIG["MODE"] = "paper"
    bot = Bot()
    bot.run()

if __name__ == "__main__":
    main()