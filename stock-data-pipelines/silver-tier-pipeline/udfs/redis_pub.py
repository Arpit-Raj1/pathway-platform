import pathway as pw
import redis
import logging
import json
import os

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

r = redis.Redis(host=os.environ.get('REDIS_HOST','redis'), port=os.environ.get('REDIS_HOST_PORT',6379), db=0)

@pw.udf
def publish(symbol, open_price, high_price, low_price, close_price, volume, timestamp):
    r.publish(f'stock_ticker:{symbol}', json.dumps({
        "symbol": symbol,
        "open": open_price,
        "high": high_price,
        "low": low_price,
        "close": close_price,
        "volume": volume,
        "timestamp": timestamp
    }))
    logger.info(f"Publishing to stock_ticker:{symbol}, {open_price}, {high_price}, {low_price}, {close_price}, {volume}, {timestamp}")
