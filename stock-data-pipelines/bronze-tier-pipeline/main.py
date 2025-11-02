import os
import pathway as pw
import logging
import yaml
from schemas.stock_schema import StockSchema

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER','http://localhost:9092'),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
}

raw_stocks = pw.io.kafka.read(
    rdkafka_settings,
    topic=config['kafka']['raw_stock_topic'],
    format="json",
    schema=StockSchema,
    autocommit_duration_ms=1000
)

# TODO: write raw stocks to bucket

# stocks = raw_stocks.groupby(raw_stocks.s).reduce(
#     symbol=raw_stocks.s,
#     volume=raw_stocks.v,
#     price=raw_stocks.p,
# )

pw.io.kafka.write(
    raw_stocks,
    rdkafka_settings,
    topic_name=config['kafka']['processed_stock_topic'],
    format="json"
)

pw.run()
