import { requireLogin } from "../../middleware/auth.js";

// Handle Fetch API availability for Node environments older than v18
let fetchFn = global.fetch;
if (!fetchFn) {
    // Fallback if global fetch is not available
    fetchFn = require("node-fetch");
}

/**
 * Registers the Backtest Proxy route.
 * Forwards requests from the frontend to the Python/Flask calculation engine.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused in this specific route)
 * @param {object} db - Database connection (unused in this specific route)
 */
export default (app, logger, authClient, db) => {
    // Retrieve the upstream URL from environment variables
    const REMOTE = process.env.BACKTEST_REMOTE;

    // Startup Warning: Log if the remote URL is not configured
    if (!REMOTE) {
        logger.warn("⚠️ BACKTEST_REMOTE is not set in environment variables. Backtest route will fail.");
    }

    app.post("/backtest/:strategy", requireLogin, async (req, res) => {
        try {
            // 0. Configuration Guard
            if (!REMOTE) {
                logger.error("Attempted to access Backtest Proxy, but BACKTEST_REMOTE is missing.");
                return res.status(503).json({
                    error: "Backtest service not configured."
                });
            }

            // Destructure parameters for cleaner access
            const { strategy } = req.params;
            const { ticker } = req.body || {};

            // 1. Input Validation
            if (!ticker) {
                return res.status(400).json({
                    error: "Missing ticker"
                });
            }

            // 2. Logging
            logger.info(`[BACKTEST] -> Proxying to ${REMOTE} for ${ticker} (Strategy: ${strategy})`);

            // 3. Upstream Request to Calculation Engine
            const upstream = await fetchFn(REMOTE, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json"
                },
                body: JSON.stringify({
                    ticker,
                    strategy: strategy
                }),
            });

            // 4. Response Handling
            // We read as text first to handle both JSON success and HTML/Text errors
            const text = await upstream.text();

            try {
                // Attempt to parse and return JSON
                const json = JSON.parse(text);
                return res.status(upstream.status).json(json);
            } catch (parseError) {
                // Fallback: If parsing fails (e.g. upstream crashed/returned 502 HTML), return raw text
                logger.warn(`[BACKTEST] Non-JSON response received from upstream: ${text.substring(0, 100)}...`);
                return res.status(upstream.status).type("text").send(text);
            }

        } catch (err) {
            logger.error("[BACKTEST ERROR]", err);

            // Return a generic error to the client, but log the specific error above
            return res.status(500).json({
                error: "Internal server error"
            });
        }
    });
};
