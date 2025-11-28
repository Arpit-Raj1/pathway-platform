import os
import sys
import yaml
import pathway as pw
import logging
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp
from schemas.stock_schema import StockSchema
from udfs.ml_inference import append_indicators, run_ml_inference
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

grouped_stocks = stock_stream.groupby(stock_stream.ticker)
enriched_grouped = grouped_stocks.with_columns(
    published_msg=publish(
        pw.this.ticker,
        pw.this.open,
        pw.this.high,
        pw.this.low,
        pw.this.close,
        pw.this.volume,
        pw.this.datetime,
    )
    # live_tick=write_tick(
    #     pw.this.s,
    #     pw.this.p,
    #     pw.this.v,
    #     pw.this.t,
    # )

)

# pw.debug.compute_and_print_update_stream(
#     with_signal,
#     enriched_grouped,
#     include_id=False
# )

# pw.io.kafka.write(
#    grouped_stocks,
#    rdkafka_settings,
#    topic_name=config['kafka']['enriched_stock_topic'],
#    format="json"
# )
try: 
    pw.io.kafka.write(
    with_signal,
    rdkafka_settings,
    topic_name=config["kafka"]["signals_stock_topic"],
    format="json"
    )
except e:
    print(e)
    sys.exit(1)

# class SignalsRequestSchema(pw.Schema):
#     ticker: str
#
# class SignalsTool(McpServable):
#     def get_signals(self, input_from_client: pw.Table) -> pw.Table:
#         """
#         Returns BUY, SELD, HOLD signals along with additional indicators for a stock
#         """
#         ticker = input_from_client.select(result=pw.this.ticker)
#         results = with_signal.filter(with_signal.ticker == ticker)
#         return results
#
#     def register_mcp(self, server: McpServer):
#         server.tool(
#             "get_signals",
#             request_handler=self.get_signals,
#             schema=SignalsRequestSchema,
#         )
#
# signals_tool = SignalsTool()
# pathway_mcp_server = PathwayMcp(
#     name="Signals MCP",
#     transport="streamable-http",
#     host="localhost",
#     port=8123,
#     serve=[signals_tool],
# )

pw.run()
