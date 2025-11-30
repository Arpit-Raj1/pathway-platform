import os
import pathway as pw
from schemas.stock_schema import StockSchema
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp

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
    schema=StockSchema,
    autocommit_duration_ms=1000
)

def get_olhc_and_prediction(query: str):
    return "STOCKS"

def get_social_data(query:str):
    return "SOCIAL"

def get_news_data(query:str):
    return "NEWS"
