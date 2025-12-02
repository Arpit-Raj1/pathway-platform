import pandas as pd
import pathway as pw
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

# csv_folder = config["csv_folder"]
#
# csv_files = [
#     f for f in os.listdir(csv_folder)
#     if f.endswith("_micro.csv")
# ]
#
# if not csv_files:
#     raise RuntimeError("No *_micro.csv files found in data folder")
#
# records = []
#
# for file in csv_files:
#     ticker = file.replace("_micro.csv", "").strip()
#
#     csv_path = os.path.join(csv_folder, file)
#     df = pd.read_csv(csv_path)
#
#     for _, row in df.iterrows():
#         dt = parser.parse(row["date"])
#         timestamp_ms = int(dt.timestamp() * 1000)
#
#         records.append({
#             "ticker": ticker,
#             "timestamp_ms": timestamp_ms,
#             "open": float(row["open"]),
#             "high": float(row["high"]),
#             "low": float(row["low"]),
#             "close": float(row["close"]),
#             "volume": int(row["volume"]),
#         })
#
# records.sort(key=lambda r: r["timestamp_ms"])

transformed_csv = "data_interleaved.csv"
# pd.DataFrame(records).to_csv(transformed_csv, index=False)
# logger.info(f"Merged CSV saved to {transformed_csv}")

stock_stream = pw.demo.replay_csv_with_time(
    path=transformed_csv,
    schema=StockSchema,
    time_column="timestamp_ms",
    unit="ms",
    autocommit_ms=100,
    speedup=60
)

pw.io.kafka.write(
    stock_stream,
    rdkafka_settings,
    topic_name=config['kafka']['stocks_topic'],
    format="json"
)

logger.info("Starting Pathway streaming pipeline...")
pw.run()

