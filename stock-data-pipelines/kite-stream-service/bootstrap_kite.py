import logging
import json
import yaml
import os
import time
from kafka import KafkaProducer
from kiteconnect import KiteConnect, KiteTicker
from datetime import datetime, timedelta

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

producer = KafkaProducer(bootstrap_servers=os.environ.get('KAFKA_BROKER'), value_serializer=lambda v: json.dumps(v).encode('utf-8'))

logger.info(f"Kafka broker: {os.environ.get('KAFKA_BROKER')}")

stock_list = config["stocks"]
stock_tokens = []
stock_map = {}
for stock in stock_list:
    stock_tokens.append(stock["token"])
    stock_map[stock["token"]] = stock["symbol"]

logger.info(stock_tokens)

API_KEY = os.environ.get("KITE_API_KEY")
ACCESS_TOKEN = os.environ.get("KITE_ACCESS_TOKEN")



# Bootstrap historical data

kite = KiteConnect(api_key=API_KEY)
kite.set_access_token(ACCESS_TOKEN)

names_and_horizons_and_intervals = [
    ("5hr", timedelta(hours=5), "minute"),
]

market_uptime_frac = (5 / 7) * (6 / 24)

for name, horizon, interval in names_and_horizons_and_intervals:
    for token, symbol in stock_map.items():
        from_date = datetime.now() - horizon / market_uptime_frac
        to_date = datetime.now()
        data = kite.historical_data(token, from_date, to_date, interval)

        if not data:
            logger.info(f"Bootstrap: No data fetched for {symbol} for horizon {horizon}")
            exit(1)

        logger.info(f"Bootstrap: Fetched {len(data)} data points for {symbol} for horizon {horizon}")
        
        for entry in data:
            olhcv = {
                "ticker": symbol,
                "timestamp_ms": int(entry['date'].timestamp() * 1000),
                "open": entry['open'],
                "high": entry['high'],
                "low": entry['low'],
                "close": entry['close'],
                "volume": entry['volume'], 
            }
            producer.send(f"bootstrapped_{name}_data", value=olhcv)

        producer.flush()
        logger.info(f"Bootstrap: Sent {len(data)} data points for {symbol} for horizon {horizon}")
    
    logger.info(f"Bootstrap: Sent historical data for horizon {horizon} to Kafka")

logger.info(f"Bootstrap: Completed sending historical data to Kafka")



# Start Kite Ticker for live data

kws = KiteTicker(API_KEY, ACCESS_TOKEN)

def on_ticks(ws, ticks):
    for tick in ticks:
        #logger.info(f"Symbol: {stock_map[tick['instrument_token']]} {tick['ohlc']}")
        trade = {
            "ticker": stock_map[tick['instrument_token']],
            "open": tick['ohlc']['open'],
            "high": tick['ohlc']['high'],
            "low": tick['ohlc']['low'],
            "close": tick['ohlc']['close'],
            "volume": tick['volume_traded'] if stock_map[tick['instrument_token']] != "NIFTY50" else 0,
            "timestamp_ms": round(time.time() * 1000)
        }
        for name, _, _ in names_and_horizons_and_intervals:
            producer.send(f"bootstrapped_{name}_data", value=trade)

def on_connect(ws, response):
    ws.subscribe(stock_tokens)

def on_close(ws, code, reason):
    ws.stop()

kws.on_ticks = on_ticks
kws.on_connect = on_connect
kws.on_close = on_close

kws.connect()