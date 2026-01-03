import {
    mcpClients,
    mcpSessions,
    initMCPClient,
    callMCPTool
} from './mcpCore.js';

/**
 * Initializes a new MCP session and retrieves the login URL.
 * * @param {object} req - Express request object
 * @param {object} res - Express response object
 */
const initSession = async (req, res) => {
    try {
        // Generate a random session ID
        const sessionId = Math.random().toString(36).substring(7);
        const client = await initMCPClient(sessionId);

        // Attempt to call the 'login' tool on the MCP server
        const loginResult = await callMCPTool(client, 'login');

        // Validate the response structure before accessing
        if (!loginResult?.content?.[0]) {
            throw new Error("Invalid response from MCP login tool");
        }

        const loginText = loginResult.content[0].text;

        // Extract the URL using Regex
        const urlMatch = loginText.match(/https?:\/\/[^\s"']+/);
        if (!urlMatch) {
            throw new Error("Could not parse login URL from MCP server.");
        }

        let loginUrl = urlMatch[0];
        // Clean trailing punctuation (e.g., closing parenthesis or dots)
        loginUrl = loginUrl.replace(/[).]+$/, '');

        // Extract the upstream session_id from the URL query params
        const sessionIdMatch = loginUrl.match(/session_id=([^&\s]+)/);
        if (sessionIdMatch) {
            const mcpSessionId = decodeURIComponent(sessionIdMatch[1]);
            
            // Map our local session ID to the MCP session ID
            mcpSessions.set(sessionId, mcpSessionId);
            console.log(`Session ${sessionId} mapped to MCP session: ${mcpSessionId}`);
        }

        res.json({
            sessionId,
            loginUrl,
            message: "Session initialized. Redirecting to login..."
        });

    } catch (error) {
        console.error("Init session error:", error);
        res.status(500).json({ error: error.message });
    }
};

/**
 * Checks if the user is authenticated by fetching their profile.
 * * @param {object} req - Express request object
 * @param {object} res - Express response object
 */
const checkAuth = async (req, res) => {
    const { sessionId } = req.params;
    const client = mcpClients.get(sessionId);

    // Return early if no client exists for this session
    if (!client) {
        return res.json({ authenticated: false });
    }

    try {
        // Call the 'get_profile' tool to verify the session
        const profileTest = await callMCPTool(client, 'get_profile');

        // The tool returns a JSON string inside the text content; parse it.
        const profileData = JSON.parse(profileTest.content[0].text);

        if (profileData && profileData.user_id) {
            console.log(`Auth check success for session: ${sessionId}`);
            res.json({ authenticated: true });
        } else {
            res.json({ authenticated: false });
        }
    } catch (error) {
        // If parsing fails or the tool errors, assume not authenticated
        console.log(`Auth check pending/failed for session: ${sessionId}`);
        res.json({ authenticated: false });
    }
};

/**
 * Logs out the user and cleans up resources.
 * * @param {object} req - Express request object
 * @param {object} res - Express response object
 */
const logout = async (req, res) => {
    const { sessionId } = req.params;
    const client = mcpClients.get(sessionId);

    if (client) {
        try {
            // Attempt to close the transport connection gracefully
            if (client.transport && typeof client.transport.close === 'function') {
                await client.transport.close();
            }
        } catch (err) {
            console.error('Error during client disconnect:', err);
        }

        // Remove session references from memory
        mcpClients.delete(sessionId);
        mcpSessions.delete(sessionId);
        console.log(`Cleaned up session: ${sessionId}`);
    }

    res.json({ message: 'Logout successful' });
};

export {
    initSession,
    checkAuth,
    logout
};