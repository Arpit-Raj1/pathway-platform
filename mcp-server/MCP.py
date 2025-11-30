import pathway as pw
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp

pw.set_license_key("53D6D3-E64618-EE9F61-E2599C-DA31DB-V3")

#Pathway schema
class RequestSchema(pw.Schema):
    company: str

purchase_data = pw.debug.table_from_markdown(
    """
    | purchase_id | user_id | datetime              | product_url
 1  | 0x0a1b2c    | 0x1f8b4c| 2023-06-06T14:02:15   | /products/0x11b87b
 2  | 0x0b1a2d    | 0x32ad44| 2023-06-06T14:03:25   | /products/0x04g7d5
 3  | 0x0c1b3d    | 0x11da93| 2023-06-06T14:23:11   | /products/0x11b87b
 4  | 0x0d1e3f    | 0x2eaf7f| 2023-06-06T14:27:32   | /products/0x04g7d5
 5  | 0x023cc3    | 0x5c2d6e| 2023-06-06T14:45:56   | /products/0x04g7d5
 6  | 0x0e1f4g    | 0x442d6e| 2023-06-06T14:55:22   | /products/0x11b87b
"""
)

my_glob = "ypu have failed"

@pw.udf
def set_glob(input):
    global my_glob
    my_glob = input
    return 69420

dummy = purchase_data.with_columns(nig=set_glob(pw.this.purchase_id))

pw.debug.compute_and_print_update_stream(dummy, include_id=False)

class ConstantValueTool(McpServable):
    def get_constant_value(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return a constant value.
        """
        t = input_from_client.select(result = my_glob)
        return t

    def register_mcp(self, server: McpServer):
        server.tool(
            "get_constant_value",
            request_handler=self.get_constant_value,
            schema=RequestSchema,
        )

function_to_serve = ConstantValueTool()

pathway_mcp_server = PathwayMcp(
    name="Streamable MCP Server",
    transport="streamable-http",
    host="0.0.0.0",
    port=8123,
    serve=[function_to_serve],
)

pw.run()
