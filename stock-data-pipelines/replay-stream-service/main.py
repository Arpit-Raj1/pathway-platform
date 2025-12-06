import pandas as pd
import pathway as pw
import time
import yaml
import os
import logging
from dateutil import parser

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

class StockSchema(pw.Schema):
    ticker: str
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: int

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER'),
    "security.protocol": "plaintext",  
}

logger.info(f"Kafka broker: {os.environ.get('KAFKA_BROKER')}")

csv_path = "data.csv"

df = pd.read_csv(csv_path, header=[0, 1])
datetime_values = df.iloc[:, 0]

records = []
for idx, row in df.iterrows():
    datetime_str = datetime_values[idx]
    dt_obj = parser.parse(datetime_str)
    timestamp_ms = int(dt_obj.timestamp() * 1000)
    
    for ticker in config['stocks_to_monitor']:
        open = row[('Open', ticker)]
        high = row[('High', ticker)]
        low = row[('Low', ticker)]
        close = row[('Close', ticker)]
        volume = row[('Volume', ticker)]
        records.append({
            'ticker': ticker,
            # 'timestamp_ms': timestamp_ms,
            'timestamp_ms': int(time.time()*1000),
            'open': open,
            'high': high,
            'low': low,
            'close': close,
            'volume': volume
        })

transformed_csv = "data_transformed.csv"
transformed_df = pd.DataFrame(records)
transformed_df.to_csv(transformed_csv, index=False)

logger.info(f"Transformed CSV saved to {transformed_csv}")

stock_stream = pw.demo.replay_csv_with_time(
    path=transformed_csv,
    schema=StockSchema,
    time_column='timestamp_ms',
    unit='ms',
    autocommit_ms=100,
    speedup=180
)

pw.io.kafka.write(
    stock_stream,
    rdkafka_settings,
    topic_name=config['kafka']['stocks_topic'],
    format="json"
)

logger.info("Starting Pathway streaming pipeline...")

pw.run()
