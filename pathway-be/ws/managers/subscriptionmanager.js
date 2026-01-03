/**
 * Manages WebSocket subscriptions for specific topics (e.g., stock symbols).
 * Maps a topic string to a Set of WebSocket clients.
 */
class SubscriptionManager {
    /**
     * @param {object} logger - The logger instance.
     * @param {string} name - The context name for logs (e.g., "[WS /live_stocks]").
     */
    constructor(logger, name) {
        // Map<TopicString, Set<WebSocket>>
        this.subscriptions = new Map();
        this.logger = logger;
        this.name = name;
    }

    /**
     * Subscribes a client to a specific stock/topic.
     * @param {object} ws - The WebSocket client instance.
     * @param {string} stock - The stock symbol or topic identifier.
     */
    subscribe(ws, stock) {
        if (!stock) return;
        
        if (!this.subscriptions.has(stock)) {
            this.subscriptions.set(stock, new Set());
            // Optional: Log when a new topic is created (first subscriber)
            // this.logger.info(`${this.name} New topic created: ${stock}`);
        }
        
        this.subscriptions.get(stock).add(ws);
    }

    /**
     * Unsubscribes a client from a specific stock/topic.
     * Removes the topic entry if no subscribers remain to save memory.
     * @param {object} ws - The WebSocket client instance.
     * @param {string} stock - The stock symbol or topic identifier.
     */
    unsubscribe(ws, stock) {
        if (!stock) return;

        const clients = this.subscriptions.get(stock);
        if (clients) {
            clients.delete(ws);

            // Clean up empty sets to prevent memory leaks
            if (clients.size === 0) {
                this.subscriptions.delete(stock);
            }
        }
    }

    /**
     * Removes a client from ALL subscriptions.
     * Typically called when the WebSocket connection closes.
     * @param {object} ws - The WebSocket client instance.
     */
    cleanup(ws) {
        // Iterate over all topics to remove the disconnected client
        for (const [stock, clients] of this.subscriptions.entries()) {
            if (clients.has(ws)) {
                clients.delete(ws);

                // Clean up empty sets
                if (clients.size === 0) {
                    this.subscriptions.delete(stock);
                }
            }
        }
    }

    /**
     * Retrieves all clients subscribed to a specific stock.
     * @param {string} stock - The stock symbol.
     * @returns {Set<object>|undefined} A Set of WebSocket clients or undefined.
     */
    getClients(stock) {
        return this.subscriptions.get(stock);
    }
}

export default SubscriptionManager;