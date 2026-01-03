import { WebSocketServer } from "ws";
import SubscriptionManager from "./managers/subscriptionmanager.js";
import { stocks } from "../config/stocks.js";
import { addCount, removeCount } from "./wsCounter.js";

// ----------------------------------------------------
// Configuration & State
// ----------------------------------------------------

const KAFKA_TOPIC = "gold_stock_data";
const RECONNECT = {
    BASE_DELAY: 10000,
    MAX_DELAY: 30000,
    TIMEOUT: 15000 // 15 seconds for connection timeout
};

// Module-level state
let predictions_wss = null;
let subscriptionManager = null;
let moduleLogger = null; // Captured during init for use in broadcast

// Data Cache
const lastData = {};

// Kafka State
let kafkaClient = null;
let kafkaConsumer = null;
let kafkaStopped = false;
let reconnectTimer = null;
let attemptCount = 0;

// Initialize data cache structure
stocks.forEach((stock) => {
    lastData[stock] = {};
});

// ----------------------------------------------------
// Kafka Connection Logic
// ----------------------------------------------------

/**
 * Gracefully closes and removes Kafka client and consumer listeners.
 */
const cleanupKafkaHandles = () => {
    try {
        if (kafkaConsumer) {
            kafkaConsumer.removeAllListeners();
            // Use a try-catch for close, as it might throw if not connected
            try { kafkaConsumer.close(true, () => {}); } catch (_) {}
            kafkaConsumer = null;
        }
    } catch (err) { /* ignore cleanup errors */ }

    try {
        if (kafkaClient) {
            kafkaClient.removeAllListeners();
            try { kafkaClient.close(() => {}); } catch (_) {}
            kafkaClient = null;
        }
    } catch (err) { /* ignore cleanup errors */ }
};

/**
 * Schedules a reconnection attempt with exponential backoff.
 * @param {object} logger - Logger instance
 * @param {object} kafkaLib - The Kafka library dependency
 */
const scheduleReconnect = (logger, kafkaLib) => {
    if (kafkaStopped) return;

    attemptCount += 1;
    
    // Calculate exponential backoff
    const delay = Math.min(
        RECONNECT.BASE_DELAY * Math.pow(2, attemptCount - 1), 
        RECONNECT.MAX_DELAY
    );

    logger.info(`[Kafka Predictions] Scheduling reconnect attempt #${attemptCount} in ${delay}ms`);

    if (reconnectTimer) clearTimeout(reconnectTimer);
    
    reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        attemptKafkaSetup(logger, kafkaLib);
    }, delay);
};

/**
 * Creates the Kafka Client instance.
 * @param {string} host - Kafka Host URL
 * @param {object} logger - Logger instance
 * @param {object} kafkaLib - Kafka library
 */
const createClient = (host, logger, kafkaLib) => {
    const client = new kafkaLib.KafkaClient({
        kafkaHost: host,
        connectTimeout: 10000,
        requestTimeout: 10000,
        autoConnect: true,
    });

    client.on("ready", () => {
        logger.info(`[Kafka Predictions] Client ready`);
        attemptCount = 0; // Reset backoff on success
    });

    client.on("error", (err) => {
        logger.error(`[Kafka Predictions Client] error: ${err.message}`);
        // Client error requires full stack restart
        cleanupKafkaHandles();
        scheduleReconnect(logger, kafkaLib);
    });

    client.on("close", () => {
        logger.warn("[Kafka Predictions Client] closed");
        cleanupKafkaHandles();
        scheduleReconnect(logger, kafkaLib);
    });

    return client;
};

/**
 * Creates the Kafka Consumer instance.
 * @param {object} client - Active Kafka Client
 * @param {object} logger - Logger instance
 * @param {object} kafkaLib - Kafka library
 */
const createConsumer = (client, logger, kafkaLib) => {
    const consumer = new kafkaLib.Consumer(
        client,
        [{ topic: KAFKA_TOPIC, partition: 0 }],
        {
            autoCommit: true,
            fromOffset: "latest",
            outOfRangeOffset: "latest",
            groupId: `prediction-group-${Date.now()}`, // Unique group to avoid lag
            fetchMaxWaitMs: 1000,
            fetchMaxBytes: 1024 * 1024,
        }
    );

    consumer.on("message", (message) => {
        try {
            const data = JSON.parse(message.value);
            const stock = data.ticker;
            
            // Cache the latest data
            lastData[data.ticker] = data;

            // Broadcast to WebSocket subscribers
            broadcastpredictions(stock, {
                type: "UPDATE",
                payload: data,
            });
        } catch (err) {
            logger.error(`[Kafka Predictions Processing] Error: ${err.message}`);
        }
    });

    consumer.on("error", (err) => {
        logger.error(`[Kafka Predictions Consumer] error: ${err.message}`);
        cleanupKafkaHandles();
        scheduleReconnect(logger, kafkaLib);
    });

    return consumer;
};

/**
 * Main function to attempt Kafka connection.
 */
const attemptKafkaSetup = (logger, kafkaLib) => {
    if (kafkaStopped) return;

    const kafkaHost = process.env.KAFKA_URL;
    if (!kafkaHost) {
        logger.error("[Kafka Predictions] KAFKA_URL not set in environment");
        scheduleReconnect(logger, kafkaLib);
        return;
    }

    try {
        logger.info(`[Kafka Predictions] Attempting to connect to: ${kafkaHost}`);

        kafkaClient = createClient(kafkaHost, logger, kafkaLib);

        // Safety timeout: If client isn't ready in X seconds, kill it and retry
        const readyTimeout = setTimeout(() => {
            logger.warn("[Kafka Predictions] Client ready timeout exceeded. Retrying...");
            cleanupKafkaHandles();
            scheduleReconnect(logger, kafkaLib);
        }, RECONNECT.TIMEOUT);

        kafkaClient.once("ready", () => {
            clearTimeout(readyTimeout);
            try {
                kafkaConsumer = createConsumer(kafkaClient, logger, kafkaLib);
                logger.info("[Kafka Predictions] Consumer created and listening");
            } catch (err) {
                logger.error(`[Kafka Predictions] Consumer creation failed: ${err.message}`);
                cleanupKafkaHandles();
                scheduleReconnect(logger, kafkaLib);
            }
        });

    } catch (err) {
        logger.error(`[Kafka Predictions] Initialization crashed: ${err.message}`);
        cleanupKafkaHandles();
        scheduleReconnect(logger, kafkaLib);
    }
};

// ----------------------------------------------------
// Main Initialization Function
// ----------------------------------------------------

/**
 * Initializes the Predictions WebSocket Server and Kafka Consumer.
 * * @param {object} server - HTTP Server instance
 * @param {object} authClient - Auth Client for verification
 * @param {object} logger - Logger instance
 * @param {object} kafka - Kafka library dependency (kafka-node)
 */
const initpredictionsWS = async (server, authClient, logger, kafka) => {
    if (predictions_wss) {
        return predictions_wss;
    }

    // Capture logger for module-level use
    moduleLogger = logger;

    // Initialize Managers
    subscriptionManager = new SubscriptionManager(logger, "[WS /predictions]");
    predictions_wss = new WebSocketServer({ noServer: true });

    // Start Kafka Connection
    attemptKafkaSetup(logger, kafka);

    // ----------------------
    // WS Event Listeners
    // ----------------------
    predictions_wss.on("connection", (ws, req, user) => {
        logger.info(`[WS /predictions] Connected: ${user?.id || "anon"}`);
        addCount("predictions_feed");

        ws.on("message", (msg) => {
            let data;
            try {
                data = JSON.parse(msg.toString());
            } catch {
                return; // Ignore malformed JSON
            }

            if (!data || !data.stock) return;

            // Handle Subscriptions
            if (data.action === "subscribe") {
                logger.info(`[WS /predictions] Subscribe: ${data.stock} (${user?.id || 'anon'})`);
                subscriptionManager.subscribe(ws, data.stock);

                // Send immediate history/snapshot upon subscription
                ws.send(JSON.stringify({
                    type: "HISTORY",
                    payload: lastData[data.stock] ?? {}
                }));
            } 
            // Handle Unsubscriptions
            else if (data.action === "unsubscribe") {
                logger.info(`[WS /predictions] Unsubscribe: ${data.stock} (${user?.id || 'anon'})`);
                subscriptionManager.unsubscribe(ws, data.stock);
            }
        });

        ws.on("close", () => {
            removeCount("predictions_feed");
            subscriptionManager.cleanup(ws);
        });
    });

    // ----------------------
    // Upgrade Handling
    // ----------------------
    const upgradeHandler = async (req, socket, head) => {
        // Strict path checking
        if (req.url !== "/ws/predictions/") return;

        try {
            const session = await authClient.api.getSession(req);

            if (!session || !session.user) {
                throw new Error("Unauthorized");
            }

            predictions_wss.handleUpgrade(req, socket, head, (ws) => {
                predictions_wss.emit("connection", ws, req, session.user);
            });
        } catch (err) {
            // logger.warn(`Upgrade failed: ${err.message}`);
            socket.destroy();
        }
    };

    server.on("upgrade", upgradeHandler);

    // Attach control method for clean shutdowns
    predictions_wss._stopKafka = () => {
        kafkaStopped = true;
        if (reconnectTimer) clearTimeout(reconnectTimer);
        cleanupKafkaHandles();
    };

    return predictions_wss;
};

// ----------------------------------------------------
// Broadcast Logic
// ----------------------------------------------------

/**
 * Broadcasts data to all clients subscribed to a specific stock.
 * @param {string} stock - The stock ticker
 * @param {object} data - The data payload
 */
const broadcastpredictions = (stock, data) => {
    // Safety check: Ensure initialization happened
    if (!subscriptionManager) {
        if (moduleLogger) {
            moduleLogger.error("broadcastpredictions called before WS Initialization.");
        } else {
            console.error("broadcastpredictions called before WS Initialization.");
        }
        return;
    }

    const payload = JSON.stringify(data);
    const clients = subscriptionManager.getClients(stock);

    if (!clients) return;

    for (const ws of clients) {
        if (ws.readyState === ws.OPEN) {
            ws.send(payload);
        }
    }
};

export {
    initpredictionsWS,
    broadcastpredictions,
};