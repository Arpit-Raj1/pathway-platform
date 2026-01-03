import connectMongo from "../../config/mongo.js";
import { requireLogin } from "../../middleware/auth.js";

// State variables for the specific Market Analyst database connection
let marketAnalystDB = null;
let marketAnalystClient = null;
let marketAnalystCollection = null;

/**
 * Registers routes for Market Analyst Data.
 * Handles lazy connection to the dedicated 'marketAnalyst' database.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused)
 * @param {object} db - Default database connection (unused)
 */
export default (app, logger, authClient, db) => {

    // ----------------------------------------------------
    // Database Initialization (Lazy Load)
    // ----------------------------------------------------
    if (!marketAnalystDB) {
        // Robustly construct the connection string (handle missing/duplicate slashes)
        // Note: We keep the env var name 'MONGO_HISTORIAL_DATA_URL' as provided.
        const baseUrl = process.env.MONGO_HISTORIAL_DATA_URL || "";
        const dbUrl = baseUrl.endsWith("/") 
            ? `${baseUrl}marketAnalyst` 
            : `${baseUrl}/marketAnalyst`;

        connectMongo(dbUrl, 'Market Analyst', logger)
            .then(async ({ db, client }) => {
                marketAnalystDB = db;
                marketAnalystClient = client;

                try {
                    marketAnalystCollection = marketAnalystDB.collection("topics");
                } catch (e) {
                    logger.error("Failed to set collection for Research Analyst:", e);
                }
            })
            .catch((err) => {
                logger.error("MDB Market Analyst Data | Failed to connect.", err);
            });
    }

    // ----------------------------------------------------
    // Route: Get Analyst Data by Symbol
    // ----------------------------------------------------
    app.get("/marketAnalystData/:symbol", requireLogin, async (req, res) => {
        try {
            // Safety Check: Ensure DB is ready before processing
            if (!marketAnalystCollection) {
                logger.warn("Market Analyst DB collection not ready yet.");
                return res.status(503).json({
                    error: "Service unavailable, initializing database."
                });
            }

            const symbol = req.params.symbol;

            // Fetch existing records
            let docs = await marketAnalystCollection
                .find({ title: symbol })
                .project({ _id: 0 }) // Exclude MongoDB internal ID
                .toArray();

            logger.info(`Fetched ${docs ? docs.length : 0} records for symbol="${symbol}"`);

            // Handle missing data: Auto-create a fallback entry
            if (!docs || docs.length === 0) {
                const fallback = {
                    title: symbol,
                    last_update: new Date("2000-01-01T00:00:00.000Z"),
                };

                // Note: In extremely high-traffic apps, 'insertOne' after 'find' 
                // can cause a race condition. 'findOneAndUpdate' with upsert is safer,
                // but for this use case, insertOne is acceptable.
                await marketAnalystCollection.insertOne(fallback);

                // Update the local variable to return the new data immediately
                docs = [fallback];

                logger.info(`Inserted fallback analyst doc for symbol="${symbol}"`);
            }

            return res.status(200).json(docs);

        } catch (err) {
            // Log the error but return an empty array to prevent frontend crashes
            logger.error("Error fetching marketAnalyst data - returning []", err);
            return res.status(200).json([]);
        }
    });
};