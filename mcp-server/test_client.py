import logging
from datetime import datetime
import asyncio
from fastmcp import Client

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

logger.info("HI FROM MCP CLIENT!")

PATHWAY_MCP_URL = "http://localhost:8123/mcp"
client = Client(PATHWAY_MCP_URL)

async def main():
    logger.info(f"HELLO FROM CLIENT MAIN!")

    async with client:
        tools = await client.list_tools()
        logger.info(F"TEST CLIENT: TOOLS: {tools}")

    async with client:
        result = await client.call_tool(name="get_olhc_and_prediction", arguments={'ticker': 'AAPL',})
        logger.info(f"TEST CLIENT: RESULT: {result}")

asyncio.run(main())