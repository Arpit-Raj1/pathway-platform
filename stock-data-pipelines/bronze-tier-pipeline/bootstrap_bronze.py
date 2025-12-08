import os
import pathway as pw
import logging
from schemas.stock_schema import StockSchema
from datetime import timedelta
import time

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER"),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
    "auto.offset.reset": "earliest", # Make sure to read from the beginning, or we might miss bootstrap data!
}

names_and_durations_and_hops = [
    ("5hr", timedelta(minutes=5), timedelta(minutes=1)),
]

for name, window, hop in names_and_durations_and_hops:
    bootstrapped_data = pw.io.kafka.read(
        rdkafka_settings,
        topic=f"bootstrapped_{name}_data",
        format="json",
        schema=StockSchema,
        autocommit_duration_ms=100,
    )

    reduced_data = bootstrapped_data.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=int(hop.total_seconds() * 1000),
            duration=int(window.total_seconds() * 1000),
        ),
        instance=pw.this.ticker,
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        open=pw.reducers.argmin(pw.this.timestamp_ms, pw.this.open),
        high=pw.reducers.max(pw.this.high),
        low=pw.reducers.min(pw.this.low),
        close=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.close),
        volume=pw.reducers.sum(pw.this.volume),
    )

    pw.io.kafka.write(
        reduced_data,
        rdkafka_settings,
        topic_name=f"reduced_{name}_data",
        format="json",
    )

pw.run()