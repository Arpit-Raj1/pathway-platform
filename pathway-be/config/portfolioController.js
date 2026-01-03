// Import from core (No dependency on authController now)
import { mcpClients, callMCPTool } from "./mcpCore.js";

/**
 * Higher-order helper function to handle MCP tool execution.
 * It retrieves the client by session ID, calls the specific tool, 
 * and parses the response.
 * * @param {object} req - Express request object
 * @param {object} res - Express response object
 * @param {string} toolName - The name of the MCP tool to execute
 */
const handleRequest = async (req, res, toolName) => {
    const { sessionId } = req.params;
    const client = mcpClients.get(sessionId);

    // Guard clause: Ensure session exists before proceeding
    if (!client) {
        return res.status(404).json({
            error: 'Session not found. Please login first.'
        });
    }

    try {
        const result = await callMCPTool(client, toolName);
        
        // The MCP tool returns a text string containing JSON; parse it before sending.
        // Note: This assumes content[0] always exists and is valid JSON.
        res.json(JSON.parse(result.content[0].text));
    } catch (error) {
        // Catches both MCP tool errors and JSON parsing errors
        res.status(500).json({ error: error.message });
    }
};

// ------------------------------------------------------
// Specific Route Handlers
// ------------------------------------------------------

const getProfile = (req, res) => handleRequest(req, res, 'get_profile');
const getHoldings = (req, res) => handleRequest(req, res, 'get_holdings');
const getPositions = (req, res) => handleRequest(req, res, 'get_positions');
const getMargins = (req, res) => handleRequest(req, res, 'get_margins');
const getMFHoldings = (req, res) => handleRequest(req, res, 'get_mf_holdings');
const getOrders = (req, res) => handleRequest(req, res, 'get_orders');

export {
    getProfile,
    getHoldings,
    getPositions,
    getMargins,
    getMFHoldings,
    getOrders
};