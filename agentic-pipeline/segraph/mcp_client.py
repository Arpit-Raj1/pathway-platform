import asyncio
from fastmcp import Client
from langchain_mcp_adapters.client import MultiServerMCPClient

PATHWAY_MCP_URL = "http://localhost:8123/mcp"
client = Client(PATHWAY_MCP_URL)


async def get_tools():
    async with client:
        tools = await client.list_tools()
        return(tools)

async def call_tool(name,query):
    async with client:
        result = await client.call_tool(name=name,arguments={'query':'hello'})
        return result
    
#Get langchain tools
async def get_langchain_tools():
    mcp_client = MultiServerMCPClient({
            "pathway": {
                "url": "http://localhost:8123/mcp",
                "transport": "streamable_http"
            }
        })

    langchain_tools = await mcp_client.get_tools()
    return langchain_tools