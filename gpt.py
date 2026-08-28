#!/usr/bin/env python3
"""
60-minute real-time crypto futures experiment.
Exchange: Binance USDⓈ-M Futures via CCXT REST + public WebSocket market data.

Install:
    pip install -U ccxt websocket-client

Then set BINANCE_API_KEY / BINANCE_API_SECRET below and run:
    python bot.py

IMPORTANT:
- Start with PAPER_TRADING=True.
- This is an experimental high-risk strategy; no profit is guaranteed.
- Market data uses public APIs. Live order placement necessarily uses
  authenticated exchange endpoints, because unauthenticated public APIs
  cannot place orders.
"""
import json, time, logging, threading
from collections import deque
from datetime import datetime, timezone

import ccxt
import websocket


# ========================= USER-EDITABLE RISK / EXPERIMENT PARAMETERS =========================
API_KEY = "PUT_YOUR_BINANCE_API_KEY_HERE"
API_SECRET = "PUT_YOUR_BINANCE_API_SECRET_HERE"

PAPER_TRADING = True
STARTING_CAPITAL_USDT = 1000.0

LEVERAGE = 5                         # hard maximum requested
MAX_MARGIN_PCT = 0.10                # <= 10% of equity as margin per position
MAX_OPEN_POSITIONS = 1
MAX_DAILY_LOSS_PCT = 0.08            # emergency stop
STOP_LOSS_PCT = 0.006                # 0.60% adverse move
TAKE_PROFIT_PCT = 0.012              # 1.20% favorable move
TRAIL_AFTER_PCT = 0.006              # activate trailing after +0.60%
TRAIL_DISTANCE_PCT = 0.0035          # 0.35% from best price
MAX_HOLD_SECONDS = 12 * 60
COOLDOWN_SECONDS = 45

SYMBOLS = ["BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT"]
TIMEFRAME = "1m"
WS_RECONNECT_SECONDS = 3
SIGNAL_INTERVAL_SECONDS = 2

# Signal parameters. No historical dataset/backtest is used.
EMA_FAST = 9
EMA_SLOW = 21
RSI_PERIOD = 14
ATR_PERIOD = 14
VOLUME_PERIOD = 20
MIN_VOLUME_RATIO = 1.15
MIN_ATR_PCT = 0.0015
MAX_ATR_PCT = 0.025
MIN_SIGNAL_SCORE = 4
# ===============================================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("60m-bot")


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ema(values, period):
    if len(values) < period:
        return None
    k = 2.0 / (period + 1)
    e = sum(values[:period]) / period
    for x in values[period:]:
        e = x * k + e * (1 - k)
    return e


def rsi(values, period=14):
    if len(values) < period + 1:
        return None
    gains, losses = [], []
    for a, b in zip(values[-period-1:-1], values[-period:]):
        d = b - a
        gains.append(max(d, 0))
        losses.append(max(-d, 0))
    ag = sum(gains) / period
    al = sum(losses) / period
    if al == 0:
        return 100.0
    return 100.0 - (100.0 / (1.0 + ag / al))


def atr(candles, period=14):
    if len(candles) < period + 1:
        return None
    trs = []
    for i in range(-period, 0):
        h, l, prev_close = candles[i][2], candles[i][3], candles[i-1][4]
        trs.append(max(h-l, abs(h-prev_close), abs(l-prev_close)))
    return sum(trs) / period


class MarketFeed:
    def __init__(self, symbols):
        self.symbols = symbols
        self.lock = threading.Lock()
        self.candles = {s: deque(maxlen=200) for s in symbols}
        self.prices = {}
        self.ws = None
        self.thread = None
        self.stop = False

    @staticmethod
    def stream_symbol(symbol):
        return symbol.split("/")[0].lower() + "usdt"

    def seed(self, exchange):
        for symbol in self.symbols:
            rows = exchange.fetch_ohlcv(symbol, TIMEFRAME, limit=120)
            with self.lock:
                self.candles[symbol].clear()
                self.candles[symbol].extend(rows)
                if rows:
                    self.prices[symbol] = rows[-1][4]
            log.info("seeded %s candles=%d", symbol, len(rows))

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        streams = "/".join(
            f"{self.stream_symbol(s)}@kline_1m" for s in self.symbols
        )
        url = "wss://fstream.binance.com/stream?streams=" + streams
        while not self.stop:
            try:
                log.info("WS connecting")
                self.ws = websocket.WebSocketApp(
                    url,
                    on_message=self._on_message,
                    on_error=lambda ws, e: log.warning("WS error: %s", e),
                    on_close=lambda ws, c, m: log.warning("WS closed %s %s", c, m),
                )
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as e:
                log.exception("WS exception: %s", e)
            if not self.stop:
                time.sleep(WS_RECONNECT_SECONDS)

    def _on_message(self, ws, raw):
        try:
            msg = json.loads(raw)
            k = msg.get("data", {}).get("k", {})
            if not k:
                return
            symbol = k["s"].replace("USDT", "/USDT:USDT")
            if symbol not in self.candles:
                return
            candle = [
                int(k["t"]), float(k["o"]), float(k["h"]),
                float(k["l"]), float(k["c"]), float(k["v"])
            ]
            with self.lock:
                self.prices[symbol] = candle[4]
                if self.candles[symbol] and self.candles[symbol][-1][0] == candle[0]:
                    self.candles[symbol][-1] = candle
                elif candle[0] > self.candles[symbol][-1][0]:
                    self.candles[symbol].append(candle)
        except Exception as e:
            log.warning("WS parse error: %s", e)

    def snapshot(self, symbol):
        with self.lock:
            return list(self.candles[symbol]), self.prices.get(symbol)

    def close(self):
        self.stop = True
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass


class PaperAccount:
    def __init__(self):
        self.equity = STARTING_CAPITAL_USDT
        self.position = None

    def balance(self):
        return self.equity


class Trader:
    def __init__(self):
        self.exchange = ccxt.binanceusdm({
            "apiKey": API_KEY,
            "secret": API_SECRET,
            "enableRateLimit": True,
            "options": {
                "defaultType": "future",
                "adjustForTimeDifference": True,
            },
        })
        self.paper = PaperAccount()
        self.start_equity = STARTING_CAPITAL_USDT
        self.last_trade_ts = 0
        self.live_position = None
        self.running = True
        self.feed = MarketFeed(SYMBOLS)

    def setup(self):
        self.exchange.load_markets()
        if not PAPER_TRADING:
            if "PUT_YOUR" in API_KEY or "PUT_YOUR" in API_SECRET:
                raise RuntimeError("Set BINANCE_API_KEY and BINANCE_API_SECRET first.")
            self.exchange.fetch_balance()
        self.feed.seed(self.exchange)
        self.feed.start()
        log.info(
            "START | paper=%s | capital=%.2f | leverage=%dx | max_margin=%.1f%%",
            PAPER_TRADING, STARTING_CAPITAL_USDT, LEVERAGE, MAX_MARGIN_PCT * 100
        )

    def equity(self):
        if PAPER_TRADING:
            return self.paper.balance()
        try:
            bal = self.exchange.fetch_balance({"type": "future"})
            total = bal.get("USDT", {}).get("total")
            if total is None:
                total = bal.get("total", {}).get("USDT")
            return float(total or self.start_equity)
        except Exception as e:
            log.warning("balance error: %s", e)
            return self.start_equity

    def current_position(self):
        if PAPER_TRADING:
            return self.paper.position
        try:
            positions = self.exchange.fetch_positions(SYMBOLS)
            live = []
            for p in positions:
                contracts = float(p.get("contracts") or 0)
                if abs(contracts) > 0:
                    live.append(p)
            if not live:
                self.live_position = None
                return None
            p = live[0]
            symbol = p["symbol"]
            side = p.get("side")
            amount = abs(float(p.get("contracts") or 0))
            entry = float(p.get("entryPrice") or 0)
            if (
                self.live_position is None
                or self.live_position["symbol"] != symbol
                or abs(self.live_position["amount"] - amount) > 1e-12
            ):
                self.live_position = {
                    "symbol": symbol, "side": side, "amount": amount,
                    "entry": entry, "opened": time.time(), "best": entry,
                }
            else:
                self.live_position["entry"] = entry or self.live_position["entry"]
            return self.live_position
        except Exception as e:
            log.warning("position check error: %s", e)
            return self.live_position

    def configure_symbol(self, symbol):
        try:
            self.exchange.set_margin_mode("cross", symbol)
        except Exception as e:
            log.info("margin mode %s: %s", symbol, e)
        self.exchange.set_leverage(LEVERAGE, symbol)

    def signal(self, symbol):
        candles, price = self.feed.snapshot(symbol)
        if len(candles) < max(EMA_SLOW + 2, ATR_PERIOD + 2, VOLUME_PERIOD + 2):
            return None

        c = candles[:-1]  # completed bars only
        closes = [x[4] for x in c]
        volumes = [x[5] for x in c]
        efast = ema(closes, EMA_FAST)
        eslow = ema(closes, EMA_SLOW)
        prev_fast = ema(closes[:-1], EMA_FAST)
        prev_slow = ema(closes[:-1], EMA_SLOW)
        r = rsi(closes, RSI_PERIOD)
        a = atr(c, ATR_PERIOD)
        if not all(x is not None for x in [efast, eslow, prev_fast, prev_slow, r, a]):
            return None

        last = c[-1]
        p = price or last[4]
        atr_pct = a / p
        vol_avg = sum(volumes[-VOLUME_PERIOD:]) / VOLUME_PERIOD
        vol_ratio = volumes[-1] / vol_avg if vol_avg else 0

        long_score = short_score = 0
        reasons = []

        if efast > eslow:
            long_score += 1
            reasons.append("EMA9>EMA21")
        if efast < eslow:
            short_score += 1
            reasons.append("EMA9<EMA21")
        if prev_fast <= prev_slow < efast:
            long_score += 2
            reasons.append("bull_cross")
        if prev_fast >= prev_slow > efast:
            short_score += 2
            reasons.append("bear_cross")
        if 52 < r < 72:
            long_score += 1
            reasons.append(f"RSI={r:.1f}")
        if 28 < r < 48:
            short_score += 1
            reasons.append(f"RSI={r:.1f}")
        if vol_ratio >= MIN_VOLUME_RATIO:
            if last[4] > last[1]:
                long_score += 1
                reasons.append(f"vol={vol_ratio:.2f}x")
            elif last[4] < last[1]:
                short_score += 1
                reasons.append(f"vol={vol_ratio:.2f}x")

        if not (MIN_ATR_PCT <= atr_pct <= MAX_ATR_PCT):
            return None

        if long_score >= MIN_SIGNAL_SCORE and long_score > short_score:
            return "long", long_score, p, ";".join(reasons)
        if short_score >= MIN_SIGNAL_SCORE and short_score > long_score:
            return "short", short_score, p, ";".join(reasons)
        return None

    def amount_for(self, symbol, price):
        equity = self.equity()
        margin = equity * MAX_MARGIN_PCT
        notional = margin * min(LEVERAGE, 5)
        market = self.exchange.market(symbol)
        raw = notional / price
        amount = float(self.exchange.amount_to_precision(symbol, raw))
        min_amt = float((market.get("limits", {}).get("amount", {}) or {}).get("min") or 0)
        return amount if amount >= min_amt else 0.0

    def open_trade(self, symbol, direction, price, score, reason):
        if time.time() - self.last_trade_ts < COOLDOWN_SECONDS:
            return
        if self.current_position():
            return

        log.info(
            "SIGNAL | %s | %s | score=%d | price=%.6f | %s",
            symbol, direction.upper(), score, price, reason
        )
        amount = self.amount_for(symbol, price)
        if amount <= 0:
            log.warning("SKIP | amount too small for %s", symbol)
            return

        side = "buy" if direction == "long" else "sell"
        if PAPER_TRADING:
            self.paper.position = {
                "symbol": symbol, "side": direction, "amount": amount,
                "entry": price, "opened": time.time(), "best": price,
            }
            self.last_trade_ts = time.time()
            log.info("ORDER | PAPER %s %s amount=%.8f price=%.6f", side, symbol, amount, price)
            return

        try:
            self.configure_symbol(symbol)
            order = self.exchange.create_order(
                symbol, "market", side, amount, None,
                {"marginMode": "cross"},
            )
            time.sleep(0.5)
            filled = self.exchange.fetch_order(order["id"], symbol)
            fill_price = float(filled.get("average") or price)
            self.live_position = {
                "symbol": symbol, "side": direction, "amount": amount,
                "entry": fill_price, "opened": time.time(), "best": fill_price,
            }
            log.info(
                "EXECUTION | LIVE OPEN | id=%s | %s %s amount=%.8f avg=%.6f status=%s",
                order.get("id"), side, symbol, amount, fill_price, filled.get("status")
            )
            self.last_trade_ts = time.time()
        except Exception:
            log.exception("ORDER FAILED | %s %s", symbol, direction)

    def close_trade(self, reason, market_price):
        pos = self.current_position()
        if not pos:
            return
        symbol = pos["symbol"]
        side = pos["side"]
        amount = abs(float(pos["amount"]))
        entry = float(pos["entry"])
        exit_side = "sell" if side == "long" else "buy"
        pnl = (market_price - entry) * amount if side == "long" else (entry - market_price) * amount

        if PAPER_TRADING:
            self.paper.equity += pnl
            self.paper.position = None
            log.info(
                "EXECUTION | PAPER CLOSE | %s | entry=%.6f exit=%.6f | PnL=%.4f USDT | equity=%.4f",
                reason, entry, market_price, pnl, self.paper.equity
            )
            return

        try:
            order = self.exchange.create_order(
                symbol, "market", exit_side, amount, None,
                {"reduceOnly": True, "marginMode": "cross"},
            )
            self.live_position = None
            log.info(
                "EXECUTION | LIVE CLOSE | id=%s | reason=%s | entry=%.6f market=%.6f | estPnL=%.4f",
                order.get("id"), reason, entry, market_price, pnl
            )
        except Exception:
            log.exception("CLOSE FAILED | %s", symbol)

    def manage_position(self):
        pos = self.current_position()
        if not pos:
            return
        symbol = pos["symbol"]
        price = self.feed.snapshot(symbol)[1]
        if not price:
            return
        side = pos["side"]
        entry = float(pos["entry"])
        age = time.time() - float(pos.get("opened", time.time()))

        if side == "long":
            pos["best"] = max(pos.get("best", price), price)
        else:
            pos["best"] = min(pos.get("best", price), price)
        best = pos["best"]

        move = (price / entry - 1) if side == "long" else (entry / price - 1)
        if move <= -STOP_LOSS_PCT:
            self.close_trade("STOP_LOSS", price)
            return
        if move >= TAKE_PROFIT_PCT:
            self.close_trade("TAKE_PROFIT", price)
            return
        if move >= TRAIL_AFTER_PCT:
            if side == "long" and price <= best * (1 - TRAIL_DISTANCE_PCT):
                self.close_trade("TRAIL", price)
                return
            if side == "short" and price >= best * (1 + TRAIL_DISTANCE_PCT):
                self.close_trade("TRAIL", price)
                return
        if age >= MAX_HOLD_SECONDS:
            self.close_trade("TIME_STOP", price)

    def emergency_check(self):
        eq = self.equity()
        floor = self.start_equity * (1 - MAX_DAILY_LOSS_PCT)
        if eq <= floor:
            pos = self.current_position()
            if pos:
                price = self.feed.snapshot(pos["symbol"])[1]
                if price:
                    self.close_trade("MAX_DAILY_LOSS", price)
            log.error("EMERGENCY STOP | equity=%.4f floor=%.4f", eq, floor)
            return False
        return True

    def run(self):
        self.setup()
        end = time.time() + 60 * 60
        last_log = 0
        while self.running and time.time() < end:
            try:
                if not self.emergency_check():
                    break
                self.manage_position()
                if not self.current_position():
                    candidates = []
                    for symbol in SYMBOLS:
                        s = self.signal(symbol)
                        if s:
                            candidates.append((s[1], symbol, s))
                    if candidates:
                        _, symbol, (direction, score, price, reason) = max(candidates)
                        self.open_trade(symbol, direction, price, score, reason)

                if time.time() - last_log >= 30:
                    log.info(
                        "STATUS | equity=%.4f | position=%s | remaining=%ds",
                        self.equity(),
                        self.current_position(),
                        max(0, int(end - time.time()))
                    )
                    last_log = time.time()
                time.sleep(SIGNAL_INTERVAL_SECONDS)
            except KeyboardInterrupt:
                break
            except Exception:
                log.exception("MAIN LOOP ERROR")
                time.sleep(3)

        pos = self.current_position()
        if pos:
            price = self.feed.snapshot(pos["symbol"])[1]
            if price:
                self.close_trade("60_MIN_END", price)
        log.info(
            "FINISHED | equity=%.4f | PnL=%.4f",
            self.equity(), self.equity() - self.start_equity
        )
        self.feed.close()
        try:
            self.exchange.close()
        except Exception:
            pass


if __name__ == "__main__":
    Trader().run()