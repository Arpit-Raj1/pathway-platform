import MCP_helper as mpch
import pathway as pw
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp

pw.set_license_key("53D6D3-E64618-EE9F61-E2599C-DA31DB-V3")

#Pathway schema
class RequestSchema(pw.Schema):
    query: str

#The tools
#Stock market data
class GetStockData(McpServable):
    def get_stock(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return the stock value 
        """
        t = input_from_client.select(result = mpch.get_stock_data(input_from_client.query))
        return t

    def register_mcp(self, server: McpServer):
        server.tool(
            "get_stock",
            request_handler=self.get_stock,
            schema=RequestSchema,
        )
    
#Social Media data
class GetSocialData(McpServable):
    def get_social(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return social media data
        """
        t = input_from_client.select(result = mpch.get_social_data(input_from_client.query))
        return t
         
    def register_mcp(self, server: McpServer):
        server.tool(
            "get_social",
            request_handler=self.get_social,
            schema=RequestSchema,
        )

#Get News
class GetNewsData(McpServable):
    def get_news(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return news data
        """
        t = input_from_client.select(result = mpch.get_news_data(input_from_client.query))
        return t
                       
    def register_mcp(self, server: McpServer):
        server.tool(
            "get_news",
            request_handler=self.get_news,
            schema=RequestSchema,
        )

#Get Prediction
class GetPredictionData(McpServable):
    def get_prediction(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return stock prediction 
        """
        t = input_from_client.select(result = mpch.get_prediciton_data(input_from_client.query))
        return t

    def register_mcp(self, server: McpServer):
        server.tool(
            "get_news",
            request_handler=self.get_prediction,
            schema=RequestSchema,
        )
         
pathway_mcp_server = PathwayMcp(
    name="Pathway MCP Server",
    transport="streamable-http",
    host="0.0.0.0",
    port=8123,
    serve=[GetStockData(),GetSocialData(),GetNewsData(),GetPredictionData()],
)

pw.run()