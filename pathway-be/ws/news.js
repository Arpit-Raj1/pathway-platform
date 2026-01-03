import { WebSocketServer } from "ws";
import SubscriptionManager from "./managers/subscriptionmanager.js";
import HistoryManager from "./managers/historymanager.js";
import { addCount, removeCount } from "./wsCounter.js";

// ----------------------------------------------------
// Module State
// ----------------------------------------------------

let news_wss = null;
let newsSubscriptionManager = null;
let newsHistoryManager = null;
let moduleLogger = null; // Reference to logger for use in broadcastNews

const HISTORY_LIMIT = 20;

/**
 * Initializes the News Feed WebSocket Server.
 * Handles authentication, subscription management, and history replay.
 * * @param {object} server - HTTP Server instance
 * @param {object} authClient - Auth Client for verification
 * @param {object} logger - Logger instance
 */
const initNewsWS = (server, authClient, logger) => {
    // Singleton check
    if (news_wss) return news_wss;

    // Capture logger for module-level use
    moduleLogger = logger;

    // Initialize Managers
    newsSubscriptionManager = new SubscriptionManager(logger, "[WS /news_feed]");
    newsHistoryManager = new HistoryManager(HISTORY_LIMIT);

    // Initialize Server (noServer mode for manual upgrade handling)
    news_wss = new WebSocketServer({ noServer: true });

    // ------------------------------------------------
    // Connection Event Handler
    // ------------------------------------------------
    news_wss.on("connection", (ws, req, user) => {
        addCount("news_feed");
        logger.info(`[WS /news_feed] Connected: ${user.id}`);

        ws.on("message", (rawMessage) => {
            let data;
            try {
                data = JSON.parse(rawMessage.toString());
            } catch {
                return; // Ignore malformed JSON
            }

            // Handle Subscription
            if (data.action === "subscribe" && data.stock) {
                newsSubscriptionManager.subscribe(ws, data.stock);
                logger.info(`[WS /news_feed] Subscribed: ${user.id} to ${data.stock}`);

                // Replay History immediately upon subscription
                const history = newsHistoryManager.get(data.stock);
                
                if (history && history.length > 0) {
                    history.forEach((msg) => {
                        if (ws.readyState === ws.OPEN) {
                            ws.send(JSON.stringify(msg));
                        }
                    });
                    
                    logger.info(
                        `[WS /news_feed] Sent ${history.length} history items to ${user.id} for ${data.stock}`
                    );
                }
            } 
            // Handle Unsubscription
            else if (data.action === "unsubscribe" && data.stock) {
                newsSubscriptionManager.unsubscribe(ws, data.stock);
                logger.info(
                    `[WS /news_feed] Unsubscribed: ${user.id} from ${data.stock}`
                );
            }
        });

        ws.on("close", () => {
            removeCount("news_feed");
            newsSubscriptionManager.cleanup(ws);
            logger.info(`[WS /news_feed] Disconnected: ${user.id}`);
        });
    });

    // ------------------------------------------------
    // Upgrade Event Handler
    // ------------------------------------------------
    server.on("upgrade", async (req, socket, head) => {
        // Strict path check
        if (req.url !== "/ws/news_feed/") return;

        try {
            // Authenticate the session before upgrading
            const session = await authClient.api.getSession(req);

            if (!session || !session.user) {
                throw new Error("Unauthorized WS connection");
            }

            // Complete the upgrade
            news_wss.handleUpgrade(req, socket, head, (ws) => {
                news_wss.emit("connection", ws, req, session.user);
            });
        } catch (err) {
            logger.warn(`[WS /news_feed] Auth failed: ${err.message}`);
            socket.destroy();
        }
    });

    return news_wss;
};

/**
 * Broadcasts a news item to subscribers of a specific stock.
 * Also stores the item in history for future subscribers.
 * * @param {string} stock - Stock symbol (e.g., 'AAPL')
 * @param {object} data - The news data object
 */
const broadcastNews = (stock, data) => {
    // Safety check: Ensure WS is initialized
    if (!newsSubscriptionManager || !newsHistoryManager) {
        if (moduleLogger) {
            moduleLogger.warn("broadcastNews called before news WS was initialized.");
        } else {
            console.warn("broadcastNews called before news WS was initialized.");
        }
        return;
    }

    // 1. Add to History
    newsHistoryManager.add(stock, data);

    // 2. Broadcast to active subscribers
    const payload = JSON.stringify(data);
    const clients = newsSubscriptionManager.getClients(stock);

    if (!clients) return;

    for (const ws of clients) {
        if (ws.readyState === ws.OPEN) {
            ws.send(payload);
        }
    }
};

export { initNewsWS, broadcastNews };