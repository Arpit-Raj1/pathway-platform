import pandas as pd
import pathway as pw
import yaml
import os
import logging

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

class StockSchema(pw.Schema):
    datetime: int  
    ticker: str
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
    from dateutil import parser
    dt_obj = parser.parse(datetime_str)
    unix_epoch = int(dt_obj.timestamp())
    
    for ticker in config['stocks_to_monitor']:
        close = row[('Close', ticker)]
        volume = row[('Volume', ticker)]
        records.append({
            'datetime': unix_epoch,
            'ticker': ticker,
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
    time_column='datetime',
    unit='s',  
    autocommit_ms=100,
    speedup=2  
)

output_stream = stock_stream.select(
    s=pw.this.ticker,
    p=pw.this.close,
    v=pw.this.volume,
    t=pw.this.datetime
)

pw.io.kafka.write(
    output_stream,
    rdkafka_settings,
    topic_name=config['kafka']['stocks_topic'],
    format="json"
)

logger.info("Starting Pathway streaming pipeline...")

pw.run()
