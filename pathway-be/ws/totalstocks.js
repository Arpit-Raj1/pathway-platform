import { WebSocketServer } from "ws";
import { stocks } from "../config/stocks.js";
import { addCount, removeCount } from "./wsCounter.js";
import { stockQueue } from "./livestocks.js";

// Singleton reference to the WebSocket Server instance
let totalStocks_wss = null;

/**
 * Initializes the WebSocket server for the "Total Stocks" feed.
 * This feed broadcasts a snapshot of the latest price for *every* stock in the system.
 * * @param {object} server - The main HTTP server instance (to attach upgrade listeners)
 * @param {object} authClient - Authentication client (available for future handshake verification)
 * @param {object} logger - Logger instance
 * @returns {WebSocketServer}
 */
const initTotalStockDataWS = async (server, authClient, logger) => {
    // Singleton Pattern: Prevent multiple instances if called twice
    if (totalStocks_wss) {
        return totalStocks_wss;
    }

    // Initialize WS Server in "noServer" mode so we can handle the upgrade manually
    // This allows us to route different WS paths (e.g., /ws/feed vs /ws/chat) on the same port.
    totalStocks_wss = new WebSocketServer({ noServer: true });
    logger.info("[WS /totalStocks_feed] Initialised");

    // ------------------------------------------------
    // BROADCAST LOOP
    // ------------------------------------------------
    // Periodic broadcast of the latest snapshot of all stocks.
    // We run this every 1000ms (1 second).
    const interval = setInterval(() => {
        const message = {};

        stocks.forEach((stk) => {
            // Read the head of the queue (index 0) from the shared state.
            // Safety Check: Ensure the queue exists before accessing index 0.
            message[stk] = stockQueue[stk] && stockQueue[stk][0] ? stockQueue[stk][0] : null;
        });

        broadcastTotalStocks(message);
    }, 1000);

    // ------------------------------------------------
    // EVENT HANDLERS
    // ------------------------------------------------
    totalStocks_wss.on("connection", (ws, req, user) => {
        // Track metrics
        addCount("totalStocks_feed");
        logger.info(`[WS /totalStocks_feed] Connected: [authless ws]`);

        // Handle incoming messages (currently no-op for this read-only feed)
        ws.on("message", () => {});

        // Cleanup on disconnect
        ws.on("close", () => {
            removeCount("totalStocks_feed");
        });
    });

    // ------------------------------------------------
    // UPGRADE HANDLER
    // ------------------------------------------------
    const upgradeHandler = async (req, socket, head) => {
        // Parse the URL path safely
        const pathname = req.url.split("?")[0].replace(/\/$/, "");

        // Only handle upgrades for this specific endpoint
        if (pathname !== "/ws/totalStocks_feed") return;

        try {
            // Note: If authentication is required in the future, 
            // perform the auth check using 'authClient' here before calling handleUpgrade.

            totalStocks_wss.handleUpgrade(req, socket, head, (ws) => {
                totalStocks_wss.emit("connection", ws, req);
            });
        } catch (err) {
            logger.error(`[WS Upgrade Error] ${err.message}`);
            socket.destroy();
        }
    };

    // Attach the upgrade listener to the Node.js HTTP server
    server.on("upgrade", upgradeHandler);

    // Expose a custom cleanup method to stop the interval when shutting down
    totalStocks_wss._cleanup = () => {
        clearInterval(interval);
    };

    return totalStocks_wss;
};

/**
 * Broadcasts data to all connected clients on this specific feed.
 * @param {object} data - The JSON object to send
 */
const broadcastTotalStocks = (data) => {
    if (!totalStocks_wss) return;

    const payload = JSON.stringify(data);

    totalStocks_wss.clients.forEach((client) => {
        // valid states: OPEN (1)
        if (client.readyState === 1) {
            client.send(payload);
        }
    });
};

export { initTotalStockDataWS };