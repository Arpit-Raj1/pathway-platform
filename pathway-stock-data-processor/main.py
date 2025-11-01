from typing import Optional
import os
import pathway as pw
import logging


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

class StockSchema(pw.Schema):
    s: str
    p: float
    v: float
    t: int
    c: Optional[str]

raw_stocks = pw.io.kafka.read(
    rdkafka_settings,
    topic="stock_data",
    format="json",
    schema=StockSchema,
    autocommit_duration_ms=1000
)

@pw.udf
def run_ml_inference(symbol: str, avg_price: float,  count: int) -> int:
    """Run ML model inference on grouped stock data for each symbol"""
    logger.info("Running Model")
    return 0

grouped_stocks = raw_stocks.groupby(raw_stocks.s).reduce(
    symbol=raw_stocks.s,
    total_volume=pw.reducers.sum(raw_stocks.v),
    avg_price=pw.reducers.avg(raw_stocks.p),
    count=pw.reducers.count()
)

enriched_grouped = grouped_stocks.with_columns(
    ml_prediction=run_ml_inference(
        pw.this.symbol,
        pw.this.avg_price,
        pw.this.count
                           ) 
)

pw.debug.compute_and_print_update_stream(
    enriched_grouped,
    include_id=False
)
# processed_stocks = raw_stocks.with_columns(
#     notional_value=pw.apply(calculate_notional_value, pw.this.p, pw.this.v),
#     volume_class=pw.apply(classify_volume, pw.this.v)
# ).select(
#     pw.this.s,
#     pw.this.p,
#     pw.this.v,
#     pw.this.notional_value,
#     pw.this.volume_class,
#     pw.this.t
# )

pw.io.kafka.write(
    grouped_stocks,
    rdkafka_settings,
    topic_name="grouped_stocks",
    format="json"
)

pw.run()
