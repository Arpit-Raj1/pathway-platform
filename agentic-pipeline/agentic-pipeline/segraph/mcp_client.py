import os
import asyncio
from fastmcp import Client
from langchain_mcp_adapters.client import MultiServerMCPClient
import traceback
from prometheus_client import start_http_server, Counter

PATHWAY_MCP_URL = os.getenv("PATHWAY_MCP_URL","http://localhost:8123/mcp")
client = Client(PATHWAY_MCP_URL)
# start_http_server(8000)

#Create a map of metrics which we will be tracking
metrics = {}

async def get_tools():
    try:
        async with client:
            return await client.list_tools()
    except Exception as e:
        print("[MCP_CLIENT]Error getting tools:", e)
        traceback.print_exc()
        return []

async def call_tool(name,query):
    try:
        async with client:
            print(f"[MCP_CLIENT]Calling {name} with {query}")
            result = await client.call_tool(name=name, arguments=query)
            metrics[name].inc()
            print(f"WE GOT BACK {result}")
            return result
    except Exception as e:
        print("[MCP_CLIENT]Error calling tool:", e)
        traceback.print_exc()
        return None    
#Get langchain tools
async def get_langchain_tools():
    try:
        # Connect to your FastMCP server as an MCP server
        mcp_client = MultiServerMCPClient({
            "pathway": {
                "url": PATHWAY_MCP_URL,
                "transport": "streamable_http"
            }
        })
        tools = await mcp_client.get_tools()
        for t in tools:
            # metrics[t.name] = Counter(f"tool_{t.name}_calls", f"Number of calls to tool {t.name}")
            pass
        return tools

    except Exception as e:
        print("[MCP_CLIENT]Error loading tools:", e)
        traceback.print_exc()        
        return []
