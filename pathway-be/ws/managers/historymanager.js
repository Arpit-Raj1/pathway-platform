/**
 * Manages in-memory history for stock data feeds.
 * Maintains a fixed-size "Sliding Window" of the most recent N messages for each stock.
 * * Data Structure:
 * Map<StockSymbol, Array<Message>>
 */
class HistoryManager {
    /**
     * @param {number} limit - The maximum number of messages to keep per stock.
     */
    constructor(limit = 50) {
        this.limit = limit;
        this.history = new Map();
    }

    /**
     * Adds a message to the history for a specific stock.
     * Removes the oldest message if the limit is exceeded (FIFO).
     * * @param {string} stock - The stock symbol (key).
     * @param {any} message - The data payload to store.
     */
    add(stock, message) {
        if (!stock) return;

        // Initialize queue if it doesn't exist
        if (!this.history.has(stock)) {
            this.history.set(stock, []);
        }

        const queue = this.history.get(stock);
        
        // Add new message to the end
        queue.push(message);

        // Enforce the size limit by removing the oldest item (from the front)
        if (queue.length > this.limit) {
            queue.shift();
        }
    }

    /**
     * Retrieves the history for a specific stock.
     * @param {string} stock - The stock symbol.
     * @returns {Array} An array of messages (or empty array if none exist).
     */
    get(stock) {
        return this.history.get(stock) || [];
    }
}

export default HistoryManager;