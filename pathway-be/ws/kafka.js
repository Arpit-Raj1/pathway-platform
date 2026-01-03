import { processStockData } from "./livestocks.js";

// ----------------------------------------------------
// Configuration & State
// ----------------------------------------------------

const KAFKA_CONFIG = {
    TOPIC: "processed_stock_data",
    PARTITION: 0,
    RECONNECT_BASE_MS: 10000,
    RECONNECT_MAX_MS: 30000,
    CONNECT_TIMEOUT_MS: 15000
};

// Module-level state handles
let kafkaClient = null;
let kafkaConsumer = null;
let kafkaStopped = false;

// Retry logic state
let attemptCount = 0;
let reconnectTimer = null;

/**
 * Initializes the Kafka Consumer with auto-reconnect and error handling.
 * Consumes processed stock data and passes it to the WebSocket processor.
 * * @param {object} logger - Logger instance
 * @param {object} kafkaLib - The 'kafka-node' library instance
 * @returns {object} Control object with a .stop() method
 */
const initKafkaConsumer = (logger, kafkaLib) => {

    /**
     * Cleanly closes existing client/consumer instances to prevent memory leaks
     * or "zombie" connections before attempting a reconnect.
     */
    const cleanupKafkaHandles = () => {
        try {
            if (kafkaConsumer) {
                kafkaConsumer.removeAllListeners();
                try {
                    kafkaConsumer.close(true, () => {});
                } catch (_) { /* ignore close errors */ }
                kafkaConsumer = null;
            }
        } catch (err) {
            // Ignore errors during cleanup
        }

        try {
            if (kafkaClient) {
                kafkaClient.removeAllListeners();
                try {
                    kafkaClient.close(() => {});
                } catch (_) { /* ignore close errors */ }
                kafkaClient = null;
            }
        } catch (err) {
            // Ignore errors during cleanup
        }
    };

    /**
     * Creates and configures the Kafka Consumer.
     * @param {object} client - The active Kafka Client
     */
    const createConsumer = (client) => {
        const consumer = new kafkaLib.Consumer(
            client,
            [{ topic: KAFKA_CONFIG.TOPIC, partition: KAFKA_CONFIG.PARTITION }],
            {
                autoCommit: true,
                fromOffset: "latest",
                outOfRangeOffset: "latest",
                // Unique Group ID per instance allows every server replica 
                // to receive the full stream (Broadcast Mode).
                groupId: String(Date.now()), 
                fetchMaxWaitMs: 1000,
                fetchMaxBytes: 1024 * 1024,
            }
        );

        consumer.on("message", (message) => {
            try {
                const data = JSON.parse(message.value);
                
                // Hand off data to the live stock processor (OHLC aggregation)
                processStockData(data, logger);
            } catch (err) {
                logger.error(`[Kafka Stocks Processing] Error: ${err.message}`);
            }
        });

        consumer.on("error", (err) => {
            logger.error(`[Kafka Stocks Consumer] Error: ${err.message}`);
            cleanupKafkaHandles();
            scheduleReconnect();
        });

        return consumer;
    };

    /**
     * Creates and configures the Kafka Client.
     * @param {string} kafkaHost - The connection string
     */
    const createClient = (kafkaHost) => {
        const client = new kafkaLib.KafkaClient({
            kafkaHost: kafkaHost,
            connectTimeout: 10000,
            requestTimeout: 10000,
            autoConnect: true,
        });

        client.on("ready", () => {
            logger.info(`[Kafka Stocks] Client ready`);
            // Reset backoff counter on successful connection
            attemptCount = 0;
        });

        client.on("error", (err) => {
            logger.error(`[Kafka Stocks Client] Error: ${err.message}`);
            cleanupKafkaHandles();
            scheduleReconnect();
        });

        client.on("close", () => {
            logger.warn("[Kafka Stocks Client] Connection closed");
            cleanupKafkaHandles();
            scheduleReconnect();
        });

        return client;
    };

    /**
     * Schedules a reconnection attempt using Exponential Backoff.
     * Delay = min(Base * 2^(attempt-1), Max)
     */
    const scheduleReconnect = () => {
        if (kafkaStopped) return;

        attemptCount += 1;
        
        const delay = Math.min(
            KAFKA_CONFIG.RECONNECT_BASE_MS * Math.pow(2, attemptCount - 1), 
            KAFKA_CONFIG.RECONNECT_MAX_MS
        );

        logger.info(
            `[Kafka Stocks] Scheduling reconnect attempt #${attemptCount} in ${delay}ms`
        );

        if (reconnectTimer) clearTimeout(reconnectTimer);
        
        reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            attemptKafkaSetup();
        }, delay);
    };

    /**
     * Main connection entry point.
     * Orchestrates client creation and readiness checks.
     */
    const attemptKafkaSetup = () => {
        if (kafkaStopped) return;

        const kafkaHost = process.env.KAFKA_URL;
        if (!kafkaHost) {
            logger.error("[Kafka Stocks] KAFKA_URL not set in environment");
            scheduleReconnect();
            return;
        }

        try {
            logger.info(`[Kafka Stocks] Attempting to connect to: ${kafkaHost}`);

            kafkaClient = createClient(kafkaHost);

            // Safety mechanism: If client isn't ready within timeout, kill it.
            // This prevents the app from hanging on "Connecting..." indefinitely.
            const readyTimeout = setTimeout(() => {
                logger.warn("[Kafka Stocks] Client ready timeout exceeded, cleaning up and retrying");
                cleanupKafkaHandles();
                scheduleReconnect();
            }, KAFKA_CONFIG.CONNECT_TIMEOUT_MS);

            kafkaClient.once("ready", () => {
                clearTimeout(readyTimeout);
                try {
                    kafkaConsumer = createConsumer(kafkaClient);
                    logger.info("[Kafka Stocks] Consumer created and listening");
                } catch (err) {
                    logger.error(`[Kafka Stocks] Consumer creation failed: ${err.message}`);
                    cleanupKafkaHandles();
                    scheduleReconnect();
                }
            });

        } catch (err) {
            logger.error(`[Kafka Stocks] Initialization crashed: ${err.message}`);
            cleanupKafkaHandles();
            scheduleReconnect();
        }
    };

    // Begin the connection process
    attemptKafkaSetup();

    // Return control object
    return {
        stop: () => {
            kafkaStopped = true;
            if (reconnectTimer) clearTimeout(reconnectTimer);
            cleanupKafkaHandles();
            logger.info("[Kafka Stocks] Service stopped manually.");
        },
    };
};

export default initKafkaConsumer;