import { MongoClient } from "mongodb";

/**
 * Establishes a MongoDB connection with robust auto-reconnection logic.
 *
 * @param {string} DB_URL - The MongoDB connection string.
 * @param {string} nickname - A label for this connection (used in logs).
 * @param {object} logger - A logger instance (e.g., Winston/Pino).
 * @returns {Promise<{db: object, client: object}|undefined>}
 */
const connectMongo = async (DB_URL, nickname, logger) => {
    // Fail fast if no URL is provided
    if (!DB_URL) {
        logger.error(`MDB ${nickname} | DB URL not provided.`);
        return;
    }

    let client;
    let db;

    // State for exponential backoff
    let reconnecting = false;
    let backoff = 1000;         // Start at 1 second
    const maxBackoff = 30000;   // Cap at 30 seconds

    // --------------------------
    // MAIN CONNECT FUNCTION
    // --------------------------
    const connect = async () => {
        try {
            // Best Practice: Ensure any previous client instance is closed
            // before creating a new one to prevent connection leaks.
            if (client) {
                try {
                    await client.close();
                } catch (e) {
                    // Ignore errors during cleanup of a failed client
                }
            }

            client = new MongoClient(DB_URL);

            // Attach monitoring listeners before initiating connection
            attachEventListeners();

            await client.connect();
            db = client.db();

            logger.info(`MDB ${nickname} | Connected.`);

            // Reset retry flags on success
            reconnecting = false;
            backoff = 1000;

            return { db, client };

        } catch (err) {
            logger.error(`MDB ${nickname} | Initial connect failed: ${err.message}`);
            scheduleReconnect();
            return undefined;
        }
    };

    // --------------------------
    // ATTACH EVENTS
    // --------------------------
    const attachEventListeners = () => {
        // Monitor standard MongoDB driver events
        client.on("error", (err) => {
            logger.error(`MDB ${nickname} | Connection error: ${err.message}`);
        });

        client.on("timeout", () => {
            logger.error(`MDB ${nickname} | Connection timeout.`);
        });

        // 'close' usually triggers on network interruptions or server shutdown
        client.on("close", () => {
            logger.error(`MDB ${nickname} | Connection closed.`);
            scheduleReconnect();
        });
    };

    // --------------------------
    // BACKOFF + RECONNECT LOGIC
    // --------------------------
    const scheduleReconnect = () => {
        if (reconnecting) return;
        reconnecting = true;

        logger.warn(`MDB ${nickname} | Reconnecting in ${backoff / 1000}s...`);

        setTimeout(async () => {
            logger.info(`MDB ${nickname} | Attempting reconnect...`);
            
            // Note: We don't await this recursively to avoid stack overflow;
            // 'connect' handles its own errors and re-schedules if needed.
            await connect();

            // Exponential backoff: Double the time, up to maxBackoff
            backoff = Math.min(backoff * 2, maxBackoff);
        }, backoff);
    };

    return connect();
};

export default connectMongo;