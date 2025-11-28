import os
import yaml
import pathway as pw
import logging
from schemas.stock_schema import StockSchema
from udfs.ml_inference import append_indicators, run_ml_inference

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
    autocommit_duration_ms=1000
)

with_indicators = append_indicators(stock_stream)

with_signal = with_indicators.with_columns(
    ml_prediction=run_ml_inference(
        pw.this.open,
        pw.this.high,
        pw.this.low,
        pw.this.close,
        pw.this.volume,

        pw.this.sma,
        pw.this.vwap,
        pw.this.rsi,
        pw.this.atr,
    )
)

pw.debug.compute_and_print_update_stream(
    with_signal,
    include_id=False
)

#pw.io.kafka.write(
#    enriched,
#    rdkafka_settings,
#    topic_name=config['kafka']['enriched_stock_topic'],
#    format="json"
#)

pw.run()
