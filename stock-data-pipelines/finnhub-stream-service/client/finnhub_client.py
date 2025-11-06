import json
import logging
from datetime import datetime
from typing import Set, Dict, Any
import websockets
from dotenv import load_dotenv
import os

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

load_dotenv()
FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY", "NONE")
FINNHUB_WS_URL = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"

# For deduplicating trades
class DictObject:
    def __init__(self, d):
        for key, value in d.items():
            setattr(self, key, value)

    def __eq__(self, other):
        if not isinstance(other, DictObject):
            return NotImplemented
        return self.__dict__ == other.__dict__

    def __hash__(self):
        # Hash based on sorted tuple of attribute items for consistency
        return hash(tuple(sorted(self.__dict__.items())))


class FinnhubRealtimeClient:
    def __init__(self, producer, config):
        self.websocket = None
        self.subscribed_symbols: Set[str] = set()
        self.running = False
        self.producer = producer
        self.config = config

        # For deduplication
        self.prev_unique_trades = set()

    async def connect(self) -> None:
        try:
            logger.info(f"Connecting to Finnhub WebSocket: {FINNHUB_WS_URL.split('?')[0]}")
            self.websocket = await websockets.connect(FINNHUB_WS_URL)
            logger.info("WebSocket connection established")
            self.running = True
        except Exception as e:
            logger.error(f"Connection failed: {e}")
            raise

    async def disconnect(self) -> None:
        self.running = False
        if self.websocket:
            await self.websocket.close()
            logger.info("WebSocket connection closed")

    async def subscribe(self, symbol: str) -> None:
        if not self.websocket or not self.running:
            logger.error("WebSocket not connected. Call connect() first.")
            return

        if symbol in self.subscribed_symbols:
            logger.warning(f"Already subscribed to {symbol}")
            return

        try:
            subscription_msg = json.dumps({"type": "subscribe", "symbol": symbol})
            await self.websocket.send(subscription_msg)
            self.subscribed_symbols.add(symbol)
            logger.info(f"Subscribed to {symbol}")
        except Exception as e:
            logger.error(f"Failed to subscribe to {symbol}: {e}")

    async def unsubscribe(self, symbol: str) -> None:
        if not self.websocket or not self.running:
            logger.error("WebSocket not connected")
            return

        if symbol not in self.subscribed_symbols:
            logger.warning(f"Not subscribed to {symbol}")
            return

        try:
            unsubscription_msg = json.dumps({"type": "unsubscribe", "symbol": symbol})
            await self.websocket.send(unsubscription_msg)
            self.subscribed_symbols.discard(symbol)
            logger.info(f"✓ Unsubscribed from {symbol}")
        except Exception as e:
            logger.error(f"✗ Failed to unsubscribe from {symbol}: {e}")

    async def listen(self) -> None:
        try:
            async for message in self.websocket:
                try:
                    data = json.loads(message)
                    self._process_message(data)
                except json.JSONDecodeError:
                    logger.warning(f"Failed to decode message: {message}")
        except websockets.exceptions.ConnectionClosed:
            logger.info("WebSocket connection closed by server")
            self.running = False
        except Exception as e:
            logger.error(f"Error in listen loop: {e}")
            self.running = False

    def _process_message(self, data: Dict[str, Any]) -> None:
        msg_type = data.get("type")

        if msg_type == "trade":
            trades = data.get("data", [])

            deduped_trades = set([DictObject(trade) for trade in trades]) - self.prev_unique_trades
            self.prev_unique_trades = deduped_trades

            logger.info(f'len_deduped_trades: {len(deduped_trades)}')
            for trade in deduped_trades:
                trade = trade.__dict__
                self.producer.send(self.config['kafka']['stocks_topic'], value=trade)

                logger.info(
                    f"[{trade['s']}] Price: ${trade['p']:>8} | Volume: {trade['v']} | Time: {trade['t']}"
                )    

        elif msg_type == "ping":
            logger.debug("Ping received from server")

        else:
            logger.debug(f"Received message type '{msg_type}': {data}")
