import os
import pathway as pw
import logging
from schemas.stock_schema import StockSchema
from udfs.new_ml_inference import append_indicators 
from datetime import timedelta

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER'),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
    "auto.offset.reset": "earliest", # Make sure to read from the beginning, or we might miss bootstrap data!
}

names_and_durations_and_hops = [
    ("5hr", timedelta(minutes=5), timedelta(minutes=1)),
]

for name, window, hop in names_and_durations_and_hops:
    stock_stream = pw.io.kafka.read(
        rdkafka_settings,
        topic=f"reduced_{name}_data",
        format="json",
        schema=StockSchema,
        autocommit_duration_ms=100
    )

    with_indicators = append_indicators(
        stock_stream,
        hop_ms=int(hop.total_seconds() * 1000),
        duration_ms=int(window.total_seconds() * 1000),
    )

    pw.io.kafka.write(
        with_indicators,
        rdkafka_settings,
        topic_name="indicators_stock_data",
        format="json"
    )

pw.run()