import asyncio
import logging
import json
import yaml
import os
import pandas as pd
from utils.parse_datetime import parse_datetime
from kafka import KafkaProducer

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

producer = KafkaProducer(bootstrap_servers=os.environ.get('KAFKA_BROKER'),value_serializer=lambda v: json.dumps(v).encode('utf-8'))

logger.info(f"Kafka broker: {os.environ.get('KAFKA_BROKER')}")

csv_path = "data.csv"
df = pd.read_csv(csv_path, header=[0, 1])
datetime_values = df.iloc[:, 0]

async def stream_updates():

    for idx, row in df.iterrows():
        
        datetime = int(parse_datetime(datetime_values[idx]))
        for ticker in config['stocks_to_monitor']:
            close = row[('Close', ticker)]
            volume = row[('Volume', ticker)]
            msg = f"[{datetime}: {ticker}, {close}, {volume}]"
            key = ticker
            logger.info(f"Produced: {msg}")
            producer.send(config['kafka']['stocks_topic'], value={"s":ticker,"p":close,"v":volume, "t":datetime})
        await asyncio.sleep(0.5)  



if __name__ == "__main__":
    asyncio.run(stream_updates())

