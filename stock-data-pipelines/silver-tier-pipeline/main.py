import os
import yaml
import pathway as pw
import logging
from schemas.stock_schema import StockSchema
from udfs.ml_inference import append_indicators, run_ml_inference
# from udfs.new_ml_inference import append_indicators 
from udfs.redis_pub import publish
from udfs.db_pub import write_tick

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

stock_stream = pw.io.kafka.read(
    rdkafka_settings,
    topic=config['kafka']['processed_stock_topic'],
    format="json",
    schema=StockSchema,
    autocommit_duration_ms=100
)

with_indicators = append_indicators(stock_stream)
_, _, *with_signals_cols = with_indicators

# with_signal = with_indicators.with_columns(
#     ml_prediction=(*with_signals_cols)
# )

pw.io.kafka.write(
    with_indicators,
    rdkafka_settings,
    topic_name=config["kafka"]["signals_stock_topic"],
    format="json"
)

pw.run()
