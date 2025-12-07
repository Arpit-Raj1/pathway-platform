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
            arguments={"ticker": "META", "k": 3},
        )
        print("\n=== get_news ===")
        print(res_news)

        # 2) Test get_social
        res_social = await client.call_tool(
            name="get_social",
            arguments={"ticker": "META", "k": 3},
        )
        print("\n=== get_social ===")
        print(res_social)

        # 3) Test web_search
        res_web = await client.call_tool(
            name="web_search",
            arguments={"query": "META stock news", "k": 3},
        )
        print("\n=== web_search ===")
        print(res_web)

        # 4) (Optional) test get_olhc_and_prediction
        res_olhc = await client.call_tool(
            name="get_olhc_and_prediction",
            arguments={"ticker": "META"},
        )
        print("\n=== get_olhc_and_prediction ===")
        print(res_olhc)

        #5) Test search_filings
        res_filings = await client.call_tool(
            name="search_filings",
            arguments={
                "query": "revenue growth",
                "k": 5,
                "metadata_filter": "stock == 'META'"
            },
        )
        print("\n=== search_filings ===")
        print(res_filings)

asyncio.run(main())
