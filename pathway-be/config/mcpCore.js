// Shared State: Tracks active clients and session mappings
const mcpClients = new Map();
const mcpSessions = new Map();

// Lazy import holders
// We use let because these are assigned dynamically during runtime
let Client = null;
let StdioClientTransport = null;

/**
 * Dynamically loads MCP SDK dependencies.
 * This pattern prevents loading heavy SDKs until they are actually needed.
 */
const ensureMCPLoaded = async () => {
    // If already loaded, skip dynamic import
    if (Client && StdioClientTransport) {
        return;
    }

    console.log("Loading MCP SDK...");

    try {
        const clientModule = await import('@modelcontextprotocol/sdk/client/index.js');
        const stdioModule = await import('@modelcontextprotocol/sdk/client/stdio.js');

        Client = clientModule.Client;
        StdioClientTransport = stdioModule.StdioClientTransport;

        console.log("MCP SDK loaded successfully");
    } catch (error) {
        console.error("Failed to load MCP SDK:", error);
        throw error;
    }
};

/**
 * Initializes (or retrieves) an MCP Client for a specific session.
 * @param {string} sessionId - The unique identifier for the user session
 * @returns {Promise<object>} The connected MCP Client
 */
const initMCPClient = async (sessionId) => {
    await ensureMCPLoaded(); // Load dependencies on first use

    // Singleton check per session: Return existing client if connected
    if (mcpClients.has(sessionId)) {
        return mcpClients.get(sessionId);
    }

    console.log("Initializing MCP Client...");

    // Configure the transport layer (executing the remote proxy via npx)
    const transport = new StdioClientTransport({
        command: 'npx',
        args: ['mcp-remote', 'https://mcp.kite.trade/mcp']
    });

    // Configure the Client capabilities
    const client = new Client({
        name: 'kite-portfolio-client',
        version: '1.0.0'
    }, {
        capabilities: {
            sampling: {},
            roots: {
                listChanged: true
            }
        }
    });

    // Connect and store in memory
    await client.connect(transport);
    mcpClients.set(sessionId, client);
    
    console.log(`MCP Connected: ${sessionId}`);
    return client;
};

/**
 * Helper to execute a tool on the remote MCP server.
 * @param {object} client - The connected MCP Client instance
 * @param {string} toolName - The name of the tool to invoke
 * @param {object} [args={}] - Arguments to pass to the tool
 */
const callMCPTool = async (client, toolName, args = {}) => {
    const safeArgs = args || {};
    
    return await client.callTool({
        name: toolName,
        arguments: safeArgs
    });
};

export {
    mcpClients,
    mcpSessions,
    initMCPClient,
    callMCPTool
};