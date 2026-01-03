import { WebSocketServer } from "ws";
import SubscriptionManager from "./managers/subscriptionmanager.js";
import { stocks } from "../config/stocks.js";
import { addCount, removeCount } from "./wsCounter.js";

// ----------------------------------------------------
// Constants & Configuration
// ----------------------------------------------------

const CANDLE_INTERVAL_MS = 900000;          // 15 Minutes
const RETENTION_PERIOD_MS = 24 * 60 * 60 * 1000; // 24 Hours

// ----------------------------------------------------
// Module State
// ----------------------------------------------------

let liveStocks_wss = null;
let liveStocksSubscriptionManager = null;
let moduleLogger = null;

// Shared state: Exported so totalstocks.js can read it
export const stockQueue = {};

// Initialize queue immediately based on config to prevent undefined errors
stocks.forEach((stock) => {
    stockQueue[stock] = [];
});

/**
 * Initializes the Live Stocks WebSocket Server.
 * Handles real-time candle aggregation and broadcasting.
 * * @param {object} server - HTTP Server instance
 * @param {object} authClient - Auth Client
 * @param {object} logger - Logger instance
 */
const initLiveStocksWS = async (server, authClient, logger) => {
    if (liveStocks_wss) return liveStocks_wss;

    moduleLogger = logger;

    liveStocksSubscriptionManager = new SubscriptionManager(
        logger,
        "[WS /live_stocks]"
    );
    liveStocks_wss = new WebSocketServer({ noServer: true });

    // ------------------------------------------------
    // Connection Handler
    // ------------------------------------------------
    liveStocks_wss.on("connection", (ws, req, user) => {
        logger.info(`[WS /live_stocks] Connected: ${user?.id || "anon"}`);
        addCount("liveStocks_feed");

        ws.on("message", (msg) => {
            let data;
            try {
                data = JSON.parse(msg.toString());
            } catch {
                return;
            }

            // Handle Subscription
            if (data.action === "subscribe" && data.stock) {
                liveStocksSubscriptionManager.subscribe(ws, data.stock);
                
                // Send existing candle history immediately
                ws.send(
                    JSON.stringify({
                        type: "HISTORY",
                        payload: stockQueue[data.stock] || [],
                    })
                );
            } 
            // Handle Unsubscription
            else if (data.action === "unsubscribe" && data.stock) {
                liveStocksSubscriptionManager.unsubscribe(ws, data.stock);
            }
        });

        ws.on("close", () => {
            removeCount("liveStocks_feed");
            liveStocksSubscriptionManager.cleanup(ws);
        });
    });

    // ------------------------------------------------
    // Upgrade Handler
    // ------------------------------------------------
    const upgradeHandler = async (req, socket, head) => {
        // Parse URL to handle potential query parameters safely
        const pathname = req.url.split('?')[0];
        
        if (pathname !== "/ws/livestocks_feed/") return;

        try {
            const session = await authClient.api.getSession(req);
            
            if (!session || !session.user) {
                throw new Error("Unauthorized");
            }

            liveStocks_wss.handleUpgrade(req, socket, head, (ws) => {
                liveStocks_wss.emit("connection", ws, req, session.user);
            });
        } catch (err) {
            // logger.warn(`Upgrade failed: ${err.message}`);
            socket.destroy();
        }
    };

    server.on("upgrade", upgradeHandler);

    return liveStocks_wss;
};

// ----------------------------------------------------
// Internal Helpers
// ----------------------------------------------------

/**
 * Broadcasts data to all subscribers of a specific stock.
 */
const broadcastLiveStocks = (stock, data) => {
    if (!liveStocksSubscriptionManager) return;

    const payload = JSON.stringify(data);
    const clients = liveStocksSubscriptionManager.getClients(stock);
    
    if (!clients) return;

    for (const ws of clients) {
        if (ws.readyState === ws.OPEN) {
            ws.send(payload);
        }
    }
};

/**
 * Validates incoming data, performs OHLC Aggregation, and updates the queue.
 * * Logic:
 * 1. Prune data older than 24 hours.
 * 2. If the new data is within the current 15-minute window, update the current candle (High/Low/Volume).
 * 3. If the new data is outside the window, push a new candle to the front of the queue.
 * * @param {object} data - The incoming stock tick/candle
 * @param {object} logger - Logger instance passed from the caller (usually Kafka consumer)
 */
const processStockData = (data, logger) => {
    const stock = data.ticker;
    const currentTimestamp = data.timestamp_ms;

    // Validate that we track this stock
    if (!stocks.includes(stock)) return;
    
    // Ensure queue exists (redundant check for safety)
    if (!stockQueue[stock]) stockQueue[stock] = [];

    // ------------------------------------------------
    // 1. Retention Policy (24h Window)
    // ------------------------------------------------
    if (stockQueue[stock].length > 0) {
        // Check the oldest item (last in array)
        const oldestStockData = stockQueue[stock][stockQueue[stock].length - 1];
        
        if (oldestStockData && (currentTimestamp - oldestStockData.timestamp_ms > RETENTION_PERIOD_MS)) {
            stockQueue[stock].pop();
        }
    }

    // ------------------------------------------------
    // 2. OHLC Aggregation Logic
    // ------------------------------------------------
    if (stockQueue[stock].length === 0) {
        // Queue empty, start first candle
        stockQueue[stock] = [data];
    } else {
        const newestStockData = stockQueue[stock][0]; // Head of queue
        
        if (currentTimestamp - newestStockData.timestamp_ms >= CANDLE_INTERVAL_MS) {
            // Case A: New Candle (Time gap exceeded 15 mins)
            stockQueue[stock].unshift(data);
        } else {
            // Case B: Update Existing Candle
            // Standard OHLC (Open, High, Low, Close) logic
            newestStockData.low = Math.min(newestStockData.low, data.low);
            newestStockData.high = Math.max(newestStockData.high, data.high);
            newestStockData.close = data.close;     // Close is always the latest price
            newestStockData.volume += data.volume;  // Accumulate volume
        }
    }

    // ------------------------------------------------
    // 3. Broadcast Update
    // ------------------------------------------------
    broadcastLiveStocks(stock, {
        type: "UPDATE",
        payload: data,
    });
};

export { initLiveStocksWS, processStockData };