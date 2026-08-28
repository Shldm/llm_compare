#!/usr/bin/env python3
"""
High-Frequency Momentum Trading Bot for Binance Futures
Optimized for maximum returns in 60-minute window
"""

import asyncio
import json
import logging
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
import aiohttp
import numpy as np
from collections import deque

# ==================== CONFIGURATION ====================
# Risk Management Parameters
INITIAL_CAPITAL = 1000  # USD
MAX_LEVERAGE = 5
MAX_POSITION_SIZE = 0.10  # 10% of capital per position
STOP_LOSS_PERCENT = 0.02  # 2% stop loss
TAKE_PROFIT_PERCENT = 0.04  # 4% take profit
TRAILING_STOP_ACTIVATION = 0.02  # Activate trailing stop at 2% profit
TRAILING_STOP_DISTANCE = 0.01  # 1% trailing distance

# Trading Parameters
SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]
TIMEFRAMES = ["1m", "5m", "15m"]  # Multiple timeframes for confirmation
RSI_PERIOD = 14
RSI_OVERSOLD = 30
RSI_OVERBOUGHT = 70
EMA_SHORT = 9
EMA_LONG = 21
MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9
VOLUME_SPIKE_THRESHOLD = 1.5  # 150% of average volume
MIN_VOLATILITY = 0.001  # Minimum price volatility
MAX_SPREAD_PERCENT = 0.1  # Maximum allowed spread

# Execution Parameters
ORDER_TIMEOUT = 10  # seconds
MAX_RETRIES = 3
RETRY_DELAY = 1  # seconds
CHECK_INTERVAL = 5  # seconds between strategy iterations

# API Configuration
PAPER_TRADING = True  # Set to False for real trading
USE_TESTNET = True  # Use Binance testnet for paper trading
API_KEY = "YOUR_API_KEY_HERE"
API_SECRET = "YOUR_API_SECRET_HERE"

# WebSocket Configuration
WS_RECONNECT_TIMEOUT = 30
WS_PING_INTERVAL = 20

# Logging
LOG_LEVEL = logging.INFO
LOG_FORMAT = '%(asctime)s - %(levelname)s - [%(strategy)s] %(message)s'

# ==================== DATA STRUCTURES ====================
@dataclass
class Candle:
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float

@dataclass
class Position:
    symbol: str
    side: str  # 'LONG' or 'SHORT'
    entry_price: float
    quantity: float
    entry_time: float
    stop_loss: float
    take_profit: float
    trailing_stop: float
    highest_price: float
    lowest_price: float
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0

@dataclass
class Signal:
    symbol: str
    side: str
    confidence: float
    reason: str
    timestamp: float

# ==================== TECHNICAL INDICATORS ====================
class TechnicalIndicators:
    @staticmethod
    def calculate_rsi(prices: List[float], period: int = RSI_PERIOD) -> float:
        if len(prices) < period + 1:
            return 50.0
        
        deltas = np.diff(prices[-period-1:])
        gains = np.where(deltas > 0, deltas, 0)
        losses = np.where(deltas < 0, -deltas, 0)
        
        avg_gain = np.mean(gains)
        avg_loss = np.mean(losses)
        
        if avg_loss == 0:
            return 100.0
        
        rs = avg_gain / avg_loss
        rsi = 100 - (100 / (1 + rs))
        return rsi
    
    @staticmethod
    def calculate_ema(prices: List[float], period: int) -> float:
        if len(prices) < period:
            return prices[-1] if prices else 0
        
        multiplier = 2 / (period + 1)
        ema = np.mean(prices[:period])
        
        for price in prices[period:]:
            ema = (price - ema) * multiplier + ema
        
        return ema
    
    @staticmethod
    def calculate_macd(prices: List[float]) -> Tuple[float, float, float]:
        if len(prices) < MACD_SLOW + MACD_SIGNAL:
            return 0, 0, 0
        
        ema_fast = TechnicalIndicators.calculate_ema_series(prices, MACD_FAST)
        ema_slow = TechnicalIndicators.calculate_ema_series(prices, MACD_SLOW)
        
        macd_line = [f - s for f, s in zip(ema_fast, ema_slow)]
        signal_line = TechnicalIndicators.calculate_ema_series(macd_line, MACD_SIGNAL)
        
        macd = macd_line[-1]
        signal = signal_line[-1]
        histogram = macd - signal
        
        return macd, signal, histogram
    
    @staticmethod
    def calculate_ema_series(prices: List[float], period: int) -> List[float]:
        if not prices:
            return []
        
        multiplier = 2 / (period + 1)
        ema_series = [prices[0]]
        
        for price in prices[1:]:
            ema = (price - ema_series[-1]) * multiplier + ema_series[-1]
            ema_series.append(ema)
        
        return ema_series
    
    @staticmethod
    def calculate_bollinger_bands(prices: List[float], period: int = 20, std_dev: float = 2) -> Tuple[float, float, float]:
        if len(prices) < period:
            return 0, 0, 0
        
        recent_prices = prices[-period:]
        sma = np.mean(recent_prices)
        std = np.std(recent_prices)
        
        upper_band = sma + (std_dev * std)
        lower_band = sma - (std_dev * std)
        
        return upper_band, sma, lower_band
    
    @staticmethod
    def calculate_atr(candles: List[Candle], period: int = 14) -> float:
        if len(candles) < period + 1:
            return 0
        
        true_ranges = []
        for i in range(1, len(candles)):
            high = candles[i].high
            low = candles[i].low
            prev_close = candles[i-1].close
            
            tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
            true_ranges.append(tr)
        
        return np.mean(true_ranges[-period:])

# ==================== STRATEGY ENGINE ====================
class MomentumStrategy:
    def __init__(self):
        self.candle_history: Dict[str, Dict[str, deque]] = {}
        self.last_signal_time: Dict[str, float] = {}
        self.min_signal_interval = 30  # Minimum seconds between signals for same symbol
        
        for symbol in SYMBOLS:
            self.candle_history[symbol] = {}
            for timeframe in TIMEFRAMES:
                self.candle_history[symbol][timeframe] = deque(maxlen=200)
    
    def add_candle(self, symbol: str, timeframe: str, candle: Candle):
        if symbol in self.candle_history and timeframe in self.candle_history[symbol]:
            history = self.candle_history[symbol][timeframe]
            if not history or history[-1].timestamp != candle.timestamp:
                history.append(candle)
    
    def generate_signal(self, symbol: str) -> Optional[Signal]:
        """Generate trading signal based on multiple timeframe analysis"""
        current_time = time.time()
        
        # Check minimum signal interval
        if symbol in self.last_signal_time:
            if current_time - self.last_signal_time[symbol] < self.min_signal_interval:
                return None
        
        # Collect prices from different timeframes
        prices_1m = [c.close for c in self.candle_history[symbol]["1m"]]
        prices_5m = [c.close for c in self.candle_history[symbol]["5m"]]
        prices_15m = [c.close for c in self.candle_history[symbol]["15m"]]
        
        if len(prices_1m) < 30 or len(prices_5m) < 20 or len(prices_15m) < 15:
            return None
        
        # Calculate indicators for 1m timeframe
        rsi_1m = TechnicalIndicators.calculate_rsi(prices_1m)
        ema_short_1m = TechnicalIndicators.calculate_ema(prices_1m, EMA_SHORT)
        ema_long_1m = TechnicalIndicators.calculate_ema(prices_1m, EMA_LONG)
        macd_1m, macd_signal_1m, macd_hist_1m = TechnicalIndicators.calculate_macd(prices_1m)
        upper_bb_1m, middle_bb_1m, lower_bb_1m = TechnicalIndicators.calculate_bollinger_bands(prices_1m)
        
        # Calculate indicators for 5m timeframe
        rsi_5m = TechnicalIndicators.calculate_rsi(prices_5m)
        ema_short_5m = TechnicalIndicators.calculate_ema(prices_5m, EMA_SHORT)
        ema_long_5m = TechnicalIndicators.calculate_ema(prices_5m, EMA_LONG)
        macd_5m, macd_signal_5m, macd_hist_5m = TechnicalIndicators.calculate_macd(prices_5m)
        
        # Calculate volume indicators
        volumes_1m = [c.volume for c in list(self.candle_history[symbol]["1m"])[-20:]]
        avg_volume = np.mean(volumes_1m) if volumes_1m else 0
        current_volume = volumes_1m[-1] if volumes_1m else 0
        volume_spike = current_volume / avg_volume if avg_volume > 0 else 1
        
        # Current price
        current_price = prices_1m[-1]
        price_change = (current_price - prices_1m[-10]) / prices_1m[-10] if len(prices_1m) >= 10 else 0
        
        # ATR for volatility check
        atr = TechnicalIndicators.calculate_atr(list(self.candle_history[symbol]["1m"]))
        volatility = atr / current_price if current_price > 0 else 0
        
        # Check volatility minimum
        if volatility < MIN_VOLATILITY:
            return None
        
        # LONG signal conditions
        long_conditions = [
            rsi_1m < 60 and rsi_1m > 35,  # RSI not overbought but not oversold
            ema_short_1m > ema_long_1m,  # Short EMA above long EMA
            macd_hist_1m > 0,  # MACD histogram positive
            current_price > middle_bb_1m,  # Price above middle Bollinger Band
            rsi_5m > 40 and rsi_5m < 70,  # 5m RSI in bullish zone
            ema_short_5m > ema_long_5m,  # 5m bullish EMA
            volume_spike > 1.2,  # Increased volume
            price_change > 0.001,  # Positive momentum
        ]
        
        # SHORT signal conditions
        short_conditions = [
            rsi_1m > 40 and rsi_1m < 65,  # RSI not oversold but not overbought
            ema_short_1m < ema_long_1m,  # Short EMA below long EMA
            macd_hist_1m < 0,  # MACD histogram negative
            current_price < middle_bb_1m,  # Price below middle Bollinger Band
            rsi_5m < 60 and rsi_5m > 30,  # 5m RSI in bearish zone
            ema_short_5m < ema_long_5m,  # 5m bearish EMA
            volume_spike > 1.2,  # Increased volume
            price_change < -0.001,  # Negative momentum
        ]
        
        # Calculate confidence scores
        long_confidence = sum(long_conditions) / len(long_conditions)
        short_confidence = sum(short_conditions) / len(short_conditions)
        
        # Generate signal
        if long_confidence >= 0.75:
            self.last_signal_time[symbol] = current_time
            return Signal(
                symbol=symbol,
                side="LONG",
                confidence=long_confidence,
                reason=f"RSI={rsi_1m:.1f}, MACD={macd_hist_1m:.4f}, Vol={volume_spike:.1f}x",
                timestamp=current_time
            )
        elif short_confidence >= 0.75:
            self.last_signal_time[symbol] = current_time
            return Signal(
                symbol=symbol,
                side="SHORT",
                confidence=short_confidence,
                reason=f"RSI={rsi_1m:.1f}, MACD={macd_hist_1m:.4f}, Vol={volume_spike:.1f}x",
                timestamp=current_time
            )
        
        return None

# ==================== BINANCE API CLIENT ====================
class BinanceClient:
    def __init__(self, api_key: str, api_secret: str, paper_trading: bool = True, use_testnet: bool = True):
        self.api_key = api_key
        self.api_secret = api_secret
        self.paper_trading = paper_trading
        self.use_testnet = use_testnet
        
        if use_testnet:
            self.base_url = "https://testnet.binancefuture.com"
            self.ws_url = "wss://stream.binancefuture.com"
        else:
            self.base_url = "https://fapi.binance.com"
            self.ws_url = "wss://fstream.binance.com"
        
        self.session: Optional[aiohttp.ClientSession] = None
        self.ws_session: Optional[aiohttp.ClientSession] = None
        self.ws_connections: Dict[str, aiohttp.ClientWebSocketResponse] = {}
        self.listeners: Dict[str, List[callable]] = {}
        
    async def connect(self):
        """Initialize HTTP session"""
        self.session = aiohttp.ClientSession()
        self.ws_session = aiohttp.ClientSession()
        logging.info("Binance client connected")
    
    async def close(self):
        """Close all connections"""
        for ws in self.ws_connections.values():
            await ws.close()
        
        if self.session:
            await self.session.close()
        if self.ws_session:
            await self.ws_session.close()
        
        logging.info("Binance client closed")
    
    async def get_klines(self, symbol: str, interval: str, limit: int = 100) -> List[Candle]:
        """Fetch historical klines/candles"""
        endpoint = f"{self.base_url}/fapi/v1/klines"
        params = {
            "symbol": symbol,
            "interval": interval,
            "limit": limit
        }
        
        try:
            async with self.session.get(endpoint, params=params) as response:
                if response.status == 200:
                    data = await response.json()
                    candles = []
                    for item in data:
                        candle = Candle(
                            timestamp=int(item[0]),
                            open=float(item[1]),
                            high=float(item[2]),
                            low=float(item[3]),
                            close=float(item[4]),
                            volume=float(item[5])
                        )
                        candles.append(candle)
                    return candles
                else:
                    logging.error(f"Failed to fetch klines: {response.status}")
                    return []
        except Exception as e:
            logging.error(f"Error fetching klines: {e}")
            return []
    
    async def get_ticker_price(self, symbol: str) -> Optional[float]:
        """Get current price for symbol"""
        endpoint = f"{self.base_url}/fapi/v1/ticker/price"
        params = {"symbol": symbol}
        
        try:
            async with self.session.get(endpoint, params=params) as response:
                if response.status == 200:
                    data = await response.json()
                    return float(data["price"])
        except Exception as e:
            logging.error(f"Error fetching ticker price: {e}")
        return None
    
    async def get_account_info(self) -> Dict:
        """Get account information"""
        if self.paper_trading:
            return {
                "totalWalletBalance": str(INITIAL_CAPITAL),
                "availableBalance": str(INITIAL_CAPITAL),
                "positions": []
            }
        
        endpoint = f"{self.base_url}/fapi/v2/account"
        headers = {"X-MBX-APIKEY": self.api_key}
        timestamp = int(time.time() * 1000)
        query = f"timestamp={timestamp}"
        
        try:
            async with self.session.get(f"{endpoint}?{query}", headers=headers) as response:
                if response.status == 200:
                    return await response.json()
                else:
                    logging.error(f"Failed to get account info: {response.status}")
                    return {}
        except Exception as e:
            logging.error(f"Error getting account info: {e}")
            return {}
    
    async def place_order(self, symbol: str, side: str, quantity: float, order_type: str = "MARKET") -> Optional[Dict]:
        """Place a futures order"""
        if self.paper_trading:
            # Simulate order execution
            current_price = await self.get_ticker_price(symbol)
            if current_price:
                order = {
                    "symbol": symbol,
                    "side": side,
                    "type": order_type,
                    "quantity": quantity,
                    "price": current_price,
                    "status": "FILLED",
                    "executedQty": quantity,
                    "avgPrice": current_price,
                    "orderId": int(time.time() * 1000)
                }
                logging.info(f"PAPER ORDER: {order}")
                return order
            return None
        
        endpoint = f"{self.base_url}/fapi/v1/order"
        headers = {"X-MBX-APIKEY": self.api_key}
        timestamp = int(time.time() * 1000)
        
        params = {
            "symbol": symbol,
            "side": side,
            "type": order_type,
            "quantity": quantity,
            "timestamp": timestamp
        }
        
        if order_type == "LIMIT":
            params["price"] = quantity
            params["timeInForce"] = "GTC"
        
        try:
            async with self.session.post(endpoint, params=params, headers=headers) as response:
                if response.status == 200:
                    return await response.json()
                else:
                    logging.error(f"Failed to place order: {response.status}")
                    return None
        except Exception as e:
            logging.error(f"Error placing order: {e}")
            return None
    
    async def start_kline_stream(self, symbol: str, interval: str):
        """Start WebSocket stream for kline data"""
        stream_name = f"{symbol.lower()}@kline_{interval}"
        ws_url = f"{self.ws_url}/ws/{stream_name}"
        
        async def listen_forever():
            while True:
                try:
                    async with self.ws_session.ws_connect(ws_url) as ws:
                        self.ws_connections[f"{symbol}_{interval}"] = ws
                        logging.info(f"WebSocket connected for {symbol} {interval}")
                        
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                data = json.loads(msg.data)
                                kline = data.get("k", {})
                                candle = Candle(
                                    timestamp=int(kline.get("t", 0)),
                                    open=float(kline.get("o", 0)),
                                    high=float(kline.get("h", 0)),
                                    low=float(kline.get("l", 0)),
                                    close=float(kline.get("c", 0)),
                                    volume=float(kline.get("v", 0))
                                )
                                
                                # Notify listeners
                                if symbol in self.listeners:
                                    for listener in self.listeners[symbol]:
                                        await listener(symbol, interval, candle)
                            elif msg.type == aiohttp.WSMsgType.ERROR:
                                logging.error(f"WebSocket error for {symbol} {interval}")
                                break
                except Exception as e:
                    logging.error(f"WebSocket connection lost for {symbol} {interval}: {e}")
                    await asyncio.sleep(WS_RECONNECT_TIMEOUT)
        
        asyncio.create_task(listen_forever())
    
    def add_listener(self, symbol: str, listener: callable):
        """Add a listener for symbol data updates"""
        if symbol not in self.listeners:
            self.listeners[symbol] = []
        self.listeners[symbol].append(listener)

# ==================== POSITION MANAGER ====================
class PositionManager:
    def __init__(self, client: BinanceClient):
        self.client = client
        self.positions: Dict[str, Position] = {}
        self.closed_positions: List[Position] = []
        self.total_realized_pnl = 0.0
        self.initial_capital = INITIAL_CAPITAL
        self.current_capital = INITIAL_CAPITAL
    
    def calculate_position_size(self, symbol: str, entry_price: float) -> float:
        """Calculate position size based on risk management rules"""
        available_capital = self.current_capital * MAX_POSITION_SIZE
        quantity = (available_capital * MAX_LEVERAGE) / entry_price
        return quantity
    
    def calculate_stop_loss_take_profit(self, side: str, entry_price: float) -> Tuple[float, float]:
        """Calculate stop loss and take profit levels"""
        if side == "LONG":
            stop_loss = entry_price * (1 - STOP_LOSS_PERCENT)
            take_profit = entry_price * (1 + TAKE_PROFIT_PERCENT)
        else:  # SHORT
            stop_loss = entry_price * (1 + STOP_LOSS_PERCENT)
            take_profit = entry_price * (1 - TAKE_PROFIT_PERCENT)
        
        return stop_loss, take_profit
    
    async def open_position(self, signal: Signal, current_price: float) -> Optional[Position]:
        """Open a new position based on signal"""
        if signal.symbol in self.positions:
            logging.warning(f"Position already exists for {signal.symbol}")
            return None
        
        quantity = self.calculate_position_size(signal.symbol, current_price)
        
        if quantity <= 0:
            logging.warning(f"Invalid position size for {signal.symbol}")
            return None
        
        stop_loss, take_profit = self.calculate_stop_loss_take_profit(signal.side, current_price)
        
        # Place order
        order = await self.client.place_order(
            symbol=signal.symbol,
            side="BUY" if signal.side == "LONG" else "SELL",
            quantity=quantity
        )
        
        if not order:
            logging.error(f"Failed to open position for {signal.symbol}")
            return None
        
        position = Position(
            symbol=signal.symbol,
            side=signal.side,
            entry_price=current_price,
            quantity=quantity,
            entry_time=time.time(),
            stop_loss=stop_loss,
            take_profit=take_profit,
            trailing_stop=current_price * (1 - TRAILING_STOP_DISTANCE if signal.side == "LONG" else 1 + TRAILING_STOP_DISTANCE),
            highest_price=current_price,
            lowest_price=current_price
        )
        
        self.positions[signal.symbol] = position
        logging.info(f"Opened {signal.side} position for {signal.symbol}: qty={quantity:.4f}, entry={current_price:.2f}")
        
        return position
    
    async def close_position(self, symbol: str, reason: str) -> Optional[Position]:
        """Close an existing position"""
        if symbol not in self.positions:
            return None
        
        position = self.positions[symbol]
        current_price = await self.client.get_ticker_price(symbol)
        
        if not current_price:
            logging.error(f"Failed to get current price for {symbol}")
            return None
        
        # Calculate PnL
        if position.side == "LONG":
            position.unrealized_pnl = (current_price - position.entry_price) * position.quantity
        else:  # SHORT
            position.unrealized_pnl = (position.entry_price - current_price) * position.quantity
        
        position.realized_pnl = position.unrealized_pnl
        self.total_realized_pnl += position.realized_pnl
        self.current_capital += position.realized_pnl
        
        # Place closing order
        order = await self.client.place_order(
            symbol=symbol,
            side="SELL" if position.side == "LONG" else "BUY",
            quantity=position.quantity
        )
        
        if not order:
            logging.error(f"Failed to close position for {symbol}")
            return None
        
        self.closed_positions.append(position)
        del self.positions[symbol]
        
        logging.info(f"Closed {position.side} position for {symbol}: PnL=${position.realized_pnl:.2f} ({reason})")
        
        return position
    
    async def update_positions(self):
        """Update position status and check stop loss/take profit"""
        for symbol, position in list(self.positions.items()):
            current_price = await self.client.get_ticker_price(symbol)
            
            if not current_price:
                continue
            
            # Update highest/lowest prices
            position.highest_price = max(position.highest_price, current_price)
            position.lowest_price = min(position.lowest_price, current_price)
            
            # Calculate unrealized PnL
            if position.side == "LONG":
                position.unrealized_pnl = (current_price - position.entry_price) * position.quantity
            else:
                position.unrealized_pnl = (position.entry_price - current_price) * position.quantity
            
            # Check stop loss
            if position.side == "LONG" and current_price <= position.stop_loss:
                await self.close_position(symbol, "STOP_LOSS")
            elif position.side == "SHORT" and current_price >= position.stop_loss:
                await self.close_position(symbol, "STOP_LOSS")
            
            # Check take profit
            elif position.side == "LONG" and current_price >= position.take_profit:
                await self.close_position(symbol, "TAKE_PROFIT")
            elif position.side == "SHORT" and current_price <= position.take_profit:
                await self.close_position(symbol, "TAKE_PROFIT")
            
            # Update trailing stop
            elif position.side == "LONG" and current_price >= position.entry_price * (1 + TRAILING_STOP_ACTIVATION):
                new_trailing_stop = current_price * (1 - TRAILING_STOP_DISTANCE)
                position.trailing_stop = max(position.trailing_stop, new_trailing_stop)
                
                if current_price <= position.trailing_stop:
                    await self.close_position(symbol, "TRAILING_STOP")
            
            elif position.side == "SHORT" and current_price <= position.entry_price * (1 - TRAILING_STOP_ACTIVATION):
                new_trailing_stop = current_price * (1 + TRAILING_STOP_DISTANCE)
                position.trailing_stop = min(position.trailing_stop, new_trailing_stop)
                
                if current_price >= position.trailing_stop:
                    await self.close_position(symbol, "TRAILING_STOP")
    
    def get_portfolio_summary(self) -> Dict:
        """Get portfolio summary"""
        total_unrealized_pnl = sum(p.unrealized_pnl for p in self.positions.values())
        
        return {
            "initial_capital": self.initial_capital,
            "current_capital": self.current_capital,
            "total_realized_pnl": self.total_realized_pnl,
            "total_unrealized_pnl": total_unrealized_pnl,
            "open_positions": len(self.positions),
            "closed_positions": len(self.closed_positions),
            "total_return_percent": ((self.current_capital - self.initial_capital) / self.initial_capital) * 100
        }

# ==================== MAIN TRADING BOT ====================
class TradingBot:
    def __init__(self):
        self.client = BinanceClient(
            api_key=API_KEY,
            api_secret=API_SECRET,
            paper_trading=PAPER_TRADING,
            use_testnet=USE_TESTNET
        )
        self.strategy = MomentumStrategy()
        self.position_manager = PositionManager(self.client)
        self.running = False
        self.start_time = None
        self.max_runtime = 3600  # 60 minutes in seconds
        
        # Setup logging
        logging.basicConfig(
            level=LOG_LEVEL,
            format=LOG_FORMAT,
            handlers=[
                logging.StreamHandler(),
                logging.FileHandler('trading_bot.log')
            ]
        )
    
    async def initialize(self):
        """Initialize the bot with historical data"""
        logging.info("Initializing trading bot...")
        await self.client.connect()
        
        # Fetch historical data for all symbols
        for symbol in SYMBOLS:
            for timeframe in TIMEFRAMES:
                candles = await self.client.get_klines(symbol, timeframe, limit=100)
                for candle in candles:
                    self.strategy.add_candle(symbol, timeframe, candle)
                
                logging.info(f"Loaded {len(candles)} candles for {symbol} {timeframe}")
        
        # Start WebSocket streams
        for symbol in SYMBOLS:
            for timeframe in TIMEFRAMES:
                await self.client.start_kline_stream(symbol, timeframe)
        
        # Add WebSocket listeners
        for symbol in SYMBOLS:
            self.client.add_listener(symbol, self.on_candle_update)
        
        self.start_time = time.time()
        logging.info("Trading bot initialized successfully")
    
    async def on_candle_update(self, symbol: str, timeframe: str, candle: Candle):
        """Handle real-time candle updates"""
        self.strategy.add_candle(symbol, timeframe, candle)
        
        # Only generate signals on 1m timeframe updates
        if timeframe == "1m":
            await self.process_signals(symbol)
    
    async def process_signals(self, symbol: str):
        """Process trading signals for a symbol"""
        signal = self.strategy.generate_signal(symbol)
        
        if signal:
            current_price = await self.client.get_ticker_price(symbol)
            
            if current_price:
                logging.info(f"Signal generated: {signal.side} {symbol} (confidence: {signal.confidence:.2f}) - {signal.reason}")
                await self.position_manager.open_position(signal, current_price)
    
    async def run_strategy_loop(self):
        """Main strategy loop"""
        logging.info("Starting strategy loop...")
        
        while self.running:
            try:
                # Check runtime limit
                if time.time() - self.start_time > self.max_runtime:
                    logging.info("Maximum runtime reached, closing all positions...")
                    await self.close_all_positions()
                    self.running = False
                    break
                
                # Update positions
                await self.position_manager.update_positions()
                
                # Check for new signals on all symbols
                for symbol in SYMBOLS:
                    if symbol not in self.position_manager.positions:
                        await self.process_signals(symbol)
                
                # Log portfolio status every 5 minutes
                if int(time.time()) % 300 == 0:
                    summary = self.position_manager.get_portfolio_summary()
                    logging.info(f"Portfolio: Capital=${summary['current_capital']:.2f}, "
                               f"PnL=${summary['total_realized_pnl']:.2f}, "
                               f"Return={summary['total_return_percent']:.2f}%")
                
                await asyncio.sleep(CHECK_INTERVAL)
                
            except Exception as e:
                logging.error(f"Error in strategy loop: {e}")
                await asyncio.sleep(CHECK_INTERVAL)
    
    async def close_all_positions(self):
        """Close all open positions"""
        for symbol in list(self.position_manager.positions.keys()):
            await self.position_manager.close_position(symbol, "BOT_SHUTDOWN")
    
    async def run(self):
        """Run the trading bot"""
        await self.initialize()
        self.running = True
        
        try:
            await self.run_strategy_loop()
        except KeyboardInterrupt:
            logging.info("Bot interrupted by user")
            await self.close_all_positions()
        except Exception as e:
            logging.error(f"Fatal error: {e}")
            await self.close_all_positions()
        finally:
            await self.client.close()
            
            # Final summary
            summary = self.position_manager.get_portfolio_summary()
            logging.info("=== FINAL PORTFOLIO SUMMARY ===")
            logging.info(f"Initial Capital: ${summary['initial_capital']:.2f}")
            logging.info(f"Final Capital: ${summary['current_capital']:.2f}")
            logging.info(f"Total PnL: ${summary['total_realized_pnl']:.2f}")
            logging.info(f"Return: {summary['total_return_percent']:.2f}%")
            logging.info(f"Closed Positions: {summary['closed_positions']}")
            logging.info(f"Open Positions: {summary['open_positions']}")
            logging.info("==============================")

# ==================== ENTRY POINT ====================
if __name__ == "__main__":
    # Validate API keys
    if not PAPER_TRADING and (API_KEY == "YOUR_API_KEY_HERE" or API_SECRET == "YOUR_API_SECRET_HERE"):
        print("ERROR: Please set your API_KEY and API_SECRET in the configuration section.")
        exit(1)
    
    # Run the bot
    bot = TradingBot()
    asyncio.run(bot.run())