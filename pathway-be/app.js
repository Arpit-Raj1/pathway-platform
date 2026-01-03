import dotenv from "dotenv";
// 1. Initialize env vars before any other imports
dotenv.config({ path: ".env.local" }); 

import { createServer } from "http";
import express, { json } from "express";
import { collectDefaultMetrics, Registry } from "prom-client";
import kafkaNode from "kafka-node";
import { toNodeHandler } from "better-auth/node";

// ------------------------------------------------------------------
// Configuration Imports
// ------------------------------------------------------------------
import logger from "./config/winston.js";
import configureExpress from "./config/express.js";
import connectMongo from "./config/mongo.js";
import createAuthClient from "./config/auth.js";
import initEmail from "./config/email.js";
import loadRoutes from "./routes/index.js";

// ------------------------------------------------------------------
// Real-time Service Imports
// ------------------------------------------------------------------
import { initNewsWS } from "./ws/news.js";
import { initalertsWS } from "./ws/alerts.js";
import { initpredictionsWS } from "./ws/predictions.js";
import { initLiveStocksWS } from "./ws/livestocks.js";
import { initTotalStockDataWS } from "./ws/totalstocks.js";
import initKafkaConsumer from "./ws/kafka.js"; // Renamed for clarity

// ------------------------------------------------------------------
// Global Setup
// ------------------------------------------------------------------

// Setup Prometheus Metrics Registry
const register = new Registry();
collectDefaultMetrics({ register });

// Initialize Express and HTTP Server
const app = express();
const server = createServer(app);

// Configure Logging, CORS, and standard Express middleware
configureExpress(app, logger);

/**
 * Main Application Entry Point.
 * Handles Database connections, Service initialization, and Server startup.
 */
const startServer = async () => {
    try {
        logger.info("SERVER | Starting up...");

        // 1. Connect to Database
        const mongoConnection = await connectMongo(process.env.MONGO_BACKEND_URL, "Backend", logger);
        
        // Fail fast if DB connection fails
        if (!mongoConnection) {
            throw new Error("Database connection failed");
        }
        const { db, client } = mongoConnection;

        // 2. Initialize Core Services
        const sendEmail = await initEmail(logger);
        
        // Initialize Better Auth
        const authClient = createAuthClient(db, client, sendEmail);
        
        // Attach auth client to app.locals for Dependency Injection in middleware/routes
        app.locals.authClient = authClient;

        // 3. Middlewares
        // Parse JSON bodies (Best practice: Place before routes)
        app.use(json());
        
        // Mount Better Auth handler
        app.all("/api/auth/*splat", toNodeHandler(authClient));

        // 4. Load API Routes
        await loadRoutes(app, logger, authClient, db);

        // 5. Initialize WebSockets & Real-time Services
        // We pass 'server' to allow them to handle the 'upgrade' event
        initNewsWS(server, authClient, logger);
        initalertsWS(server, authClient, logger);
        initLiveStocksWS(server, authClient, logger); // Removed kafkaNode arg (unused in WS logic)
        initpredictionsWS(server, authClient, logger, kafkaNode); // Uses kafkaNode for consumer creation
        initTotalStockDataWS(server, authClient, logger);
        
        // 6. Initialize Kafka Consumer
        // We capture the control object to stop it during shutdown
        const kafkaControl = initKafkaConsumer(logger, kafkaNode);

        // 7. Start HTTP Listener
        const port = process.env.BACKEND_PORT || 4000;
        server.listen(port, () => {
            logger.info(`SERVER | Ready on port ${port}`);
        });

        // ------------------------------------------------------------------
        // Graceful Shutdown Logic
        // ------------------------------------------------------------------
        const shutdown = async (signal) => {
            logger.info(`SERVER | ${signal} received. Shutting down gracefully...`);
            
            // 1. Stop accepting new HTTP connections
            server.close(() => {
                logger.info("SERVER | HTTP server closed.");
            });

            // 2. Stop Kafka Consumer
            if (kafkaControl && typeof kafkaControl.stop === 'function') {
                kafkaControl.stop();
            }

            // 3. Close Database Connection
            if (client) {
                await client.close();
                logger.info("SERVER | MongoDB connection closed.");
            }

            process.exit(0);
        };

        process.on("SIGTERM", () => shutdown("SIGTERM"));
        process.on("SIGINT", () => shutdown("SIGINT"));

    } catch (err) {
        logger.error("FATAL | Failed to start server.", err);
        process.exit(1); // Exit with error code so process managers (PM2/Docker) know it failed
    }
};

// Execute Startup
startServer();

export default { register };