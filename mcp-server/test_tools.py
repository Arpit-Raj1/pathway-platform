import asyncio
from fastmcp import Client

PATHWAY_MCP_URL = "http://localhost:8123/mcp/"

async def main():
    client = Client(PATHWAY_MCP_URL)

    async with client:
        tools = await client.list_tools()
        print("TOOLS:", tools)

        # 1) Test get_news
        res_news = await client.call_tool(
            name="get_news",
            arguments={"ticker": "Reliance", "k": 3},
        )
        print("\n=== get_news ===")
        print(res_news)

        # 2) Test get_social
        res_social = await client.call_tool(
            name="get_social",
            arguments={"ticker": "Reliance", "k": 2},
        )
        print("\n=== get_social ===")
        print(res_social)

        # 3) Test web_search
        res_web = await client.call_tool(
            name="web_search",
            arguments={"query": "Reliance stock news", "k": 3},
        )
        print("\n=== web_search ===")
        print(res_web)

        # 4) (Optional) test get_olhc_and_prediction
        res_olhc = await client.call_tool(
            name="get_olhc_and_prediction",
            arguments={"ticker": "Reliance"},
        )
        print("\n=== get_olhc_and_prediction ===")
        print(res_olhc)

asyncio.run(main())
