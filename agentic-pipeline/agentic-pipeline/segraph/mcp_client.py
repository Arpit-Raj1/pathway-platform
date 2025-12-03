import asyncio
from fastmcp import Client
from langchain_mcp_adapters.client import MultiServerMCPClient
import traceback

PATHWAY_MCP_URL = "http://localhost:8123/mcp"
client = Client(PATHWAY_MCP_URL)


async def get_tools():
    try:
        async with client:
            return await client.list_tools()
    except Exception as e:
        print("Error getting tools:", e)
        traceback.print_exc()
        return []

async def call_tool(name,query):
    try:
        async with client:
            print(f"Calling {name} with {query}")
            result = await client.call_tool(name=name, arguments=query)
            print(f"WE GOT BACK {result}")
            return result
    except Exception as e:
        print("Error calling tool:", e)
        traceback.print_exc()
        return None    
#Get langchain tools
async def get_langchain_tools():
    try:
        # Connect to your FastMCP server as an MCP server
        mcp_client = MultiServerMCPClient({
        "pathway": {
            "url": "http://localhost:8123/mcp",
            "transport": "streamable_http"
            }
            })
        tools = await mcp_client.get_tools()
        return tools

    except Exception as e:
        print("Error loading tools:", e)
        traceback.print_exc()        
        return []