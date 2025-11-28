import asyncio
from fastmcp import Client

PATHWAY_MCP_URL = "http://localhost:8123/mcp"
client = Client(PATHWAY_MCP_URL)

async def main():
    async with client:
        tools = await client.list_tools()
        print(tools)

    async with client:
        result = await client.call_tool(name="get_news", arguments={'query':'hello'})
        print(result)

    if(result.content):
        print(result.content)
asyncio.run(main())