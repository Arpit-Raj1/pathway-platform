import asyncio
import logging
import json
import yaml
import os
import time
from kafka import KafkaProducer
from kiteconnect import KiteTicker

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

producer = KafkaProducer(bootstrap_servers=os.environ.get('KAFKA_BROKER'),value_serializer=lambda v: json.dumps(v).encode('utf-8'))

logger.info(f"Kafka broker: {os.environ.get('KAFKA_BROKER')}")

stock_list = config["stocks"]
stock_tokens = []
stock_map = {}
for stock in stock_list:
    stock_tokens.append(stock["token"])
    stock_map[stock["token"]] = stock["symbol"]

logger.info(stock_tokens)

kws = KiteTicker(os.environ.get("KITE_API_KEY"), os.environ.get("KITE_ACCESS_TOKEN"))

def on_ticks(ws, ticks):
    # logging.debug("Ticks: {}".format(ticks))
    for tick in ticks:
        logger.info(f"Symbol: {stock_map[tick['instrument_token']]} {tick['ohlc']}")
        trade = {
            "ticker": stock_map[tick['instrument_token']],
            "open": tick['ohlc']['open'],
            "high": tick['ohlc']['high'],
            "low": tick['ohlc']['low'],
            "close": tick['ohlc']['close'],
            "volume": tick['volume_traded'] if stock_map[tick['instrument_token']] != "NIFTY50" else 0, # Stock indices like NIFTY50 do not have volume traded (GENIUS FIX!!)
            "timestamp_ms": round(time.time()*1000)
        }
        producer.send(config['kafka']['stocks_topic'], value=trade)
        # producer.send("kite-ticks",value=trade)

def on_connect(ws, response):
    ws.subscribe(stock_tokens)

def on_close(ws, code, reason):
    ws.stop()

kws.on_ticks = on_ticks
kws.on_connect = on_connect
kws.on_close = on_close

kws.connect()
