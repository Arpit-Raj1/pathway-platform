import { WebSocketServer } from "ws";
import { stocks } from "../config/stocks.js";
import { addCount, removeCount } from "./wsCounter.js";

// ----------------------------------------------------
// Constants & Configuration
// ----------------------------------------------------

const HISTORY_LIMIT = 20;
const BROADCAST_INTERVAL_MS = 10000; // 10 seconds

const MESSAGES = [
    "High volume detected",
    "crossed above 50-day moving average",
    "RSI indicates oversold conditions",
    "Price breakout detected",
    "Unusual trading activity observed",
    "Support level tested",
    "MACD Bullish Crossover",
    "Bollinger Band Squeeze",
];

// ----------------------------------------------------
// Module State
// ----------------------------------------------------

let alerts_wss = null;
const alertQueue = [];
let broadcastInterval = null;

// ----------------------------------------------------
// Helper Functions (Data Generation)
// ----------------------------------------------------

/**
 * Generates a random alert object based on available stocks.
 * @returns {object|null} The alert object or null if no stocks exist.
 */
const generateSimpleAlert = () => {
    if (!stocks || stocks.length === 0) return null;

    // Handle both string arrays and object arrays for stocks config
    const randomStockEntry = stocks[Math.floor(Math.random() * stocks.length)];
    const stockSymbol = typeof randomStockEntry === "object"
        ? randomStockEntry.symbol
        : randomStockEntry;

    const msgTemplate = MESSAGES[Math.floor(Math.random() * MESSAGES.length)];

    return {
        id: Date.now().toString() + Math.floor(Math.random() * 10000),
        message: `${stockSymbol}: ${msgTemplate}`,
        timestamp: new Date().toISOString(),
    };
};

/**
 * Creates a new alert, adds it to the in-memory history queue, 
 * and enforces the history size limit.
 */
const processNewAlert = () => {
    const alert = generateSimpleAlert();
    if (!alert) return null;

    // Add to history (Newest first)
    alertQueue.unshift(alert);
    
    // Enforce size limit
    if (alertQueue.length > HISTORY_LIMIT) {
        alertQueue.pop();
    }

    return alert;
};

/**
 * Populates the queue with initial data so new users see something immediately.
 */
const prefillQueue = () => {
    if (alertQueue.length > 0) return;
    
    for (let i = 0; i < 5; i++) {
        processNewAlert();
    }
};

// ----------------------------------------------------
// Main Initialization
// ----------------------------------------------------

/**
 * Initializes the Alerts WebSocket Server.
 * Broadcasts synthetic alerts periodically to connected clients.
 * * @param {object} server - HTTP Server instance
 * @param {object} authClient - Auth Client (optional)
 * @param {object} logger - Logger instance
 */
const initalertsWS = (server, authClient, logger) => {
    if (alerts_wss) return alerts_wss;

    alerts_wss = new WebSocketServer({ noServer: true });
    
    // Initialize data
    prefillQueue();

    // Start the periodic generation loop
    // Note: In a real app, this might be triggered by an external event emitter 
    // rather than a `setInterval` loop.
    if (!broadcastInterval) {
        broadcastInterval = setInterval(() => {
            const newAlert = processNewAlert();
            if (newAlert) {
                broadcastalerts({ 
                    type: "ALERT", 
                    payload: newAlert 
                });
            }
        }, BROADCAST_INTERVAL_MS);
    }

    // ----------------------
    // Connection Handler
    // ----------------------
    alerts_wss.on("connection", (ws, req, user) => {
        addCount("alerts_feed");
        logger.info(`[WS /alerts_feed] Connected: ${user?.id || "anon"}`);

        // Send History immediately on connect
        if (ws.readyState === ws.OPEN) {
            ws.send(JSON.stringify({
                type: "HISTORY",
                payload: alertQueue,
            }));
        }

        ws.on("message", () => { /* Read-only feed, ignore messages */ });

        ws.on("close", () => {
            removeCount("alerts_feed");
            logger.info(`[WS /alerts_feed] Disconnected: ${user?.id || "anon"}`);
        });
    });

    // ----------------------
    // Upgrade Handler
    // ----------------------
    server.on("upgrade", async (req, socket, head) => {
        // Clean URL parsing
        const pathname = req.url.split("?")[0].replace(/\/$/, "");
        
        if (pathname !== "/ws/alerts_feed") return;

        try {
            // TODO: Uncomment lines below to enable authentication
            // const session = await authClient.api.getSession(req);
            // if (!session || !session.user) {
            //     throw new Error("Unauthorized WS connection");
            // }

            alerts_wss.handleUpgrade(req, socket, head, (ws) => {
                // Pass user session if auth is enabled
                alerts_wss.emit("connection", ws, req, { id: "anon" }); 
            });
        } catch (err) {
            logger.warn(`[WS /alerts_feed] Upgrade failed: ${err.message}`);
            socket.destroy();
        }
    });

    return alerts_wss;
};

// ----------------------------------------------------
// Broadcast Logic
// ----------------------------------------------------

/**
 * Broadcasts data to all connected clients on the alerts feed.
 * @param {object} data - The payload to send
 */
const broadcastalerts = (data) => {
    if (!alerts_wss) return;
    
    const payload = JSON.stringify(data);

    alerts_wss.clients.forEach((client) => {
        // ws.OPEN is numerically 1
        if (client.readyState === 1) {
            client.send(payload);
        }
    });
};

export { initalertsWS, broadcastalerts };