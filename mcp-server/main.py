import datetime
import logging
import os
import pathway as pw
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp
from schemas.enriched_schema import EnrichedSchema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

pw.set_license_key("53D6D3-E64618-EE9F61-E2599C-DA31DB-V3")

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER','http://localhost:9092'),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
}

enriched_olhc = pw.io.kafka.read(
    rdkafka_settings,
    topic="signals_stock_data",
    format="json",
    schema=EnrichedSchema,
    autocommit_duration_ms=100
)

logger.info("HI FROM MCP SERVER!")

class RequestSchema(pw.Schema):
    ticker: str
    # TODO make this include stock prediction window size (aka "granularity")

class StockDataTool(McpServable):
    def get_olhc_and_prediction(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return the stock OLHC data along with prediction
        """

        @pw.udf
        def stringify(tup):
            ret = ''
            for k, v in zip(enriched_olhc.column_names(), tup):
                ret += f"{k}: {v}, "
            return ret

        filered = enriched_olhc.join(input_from_client,
            pw.left.ticker == pw.right.ticker
        ).select(result=stringify(pw.make_tuple(*enriched_olhc)))

        single_row = filered.reduce(
            result=pw.reducers.latest(pw.this.result)
        )

        return input_from_client.join_left(single_row, id=pw.left.id).select(
            result=pw.right.result
        )

    def register_mcp(self, server: McpServer):
        server.tool(
            "get_olhc_and_prediction",
            request_handler=self.get_olhc_and_prediction,
            schema=RequestSchema,
        )
        #server.tool(
        #    "get_news",
        #    request_handler=self.get_news,
        #    schema=RequestSchema,
        #)
        #server.tool(
        #    "get_social",
        #    request_handler=self.get_social,
        #    schema=RequestSchema,
        #)
    
pathway_mcp_server = PathwayMcp(
    name="Pathway MCP Server",
    transport="streamable-http",
    host="0.0.0.0",
    port=8123,
    serve=[StockDataTool()],
)

pw.run()