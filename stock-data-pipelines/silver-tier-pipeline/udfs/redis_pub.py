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
def publish(symbol, price, volume, timestamp):
    r.publish(f'stock_ticker:{symbol}', json.dumps({
        "symbol": symbol,
        "price": price,
        "volume": volume,
        "timestamp": timestamp
    }))
    logger.info(f"Publishing to stock_ticker:{symbol}, {price}, {volume}, {timestamp}")
