import connectMongo from "../../config/mongo.js";
import { requireLogin } from "../../middleware/auth.js";

// State variables for the Historical Data connection
let historicalDB = null;
let historicalClient = null;
let historicalCollection = null;

/**
 * Registers routes for fetching Historical Stock Data.
 * Includes connection management for the specific 'Historical Data' database.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused here)
 * @param {object} db - Database connection (unused here)
 */
export default (app, logger, authClient, db) => {

    // ----------------------------------------------------
    // Database Initialization (Singleton Pattern)
    // ----------------------------------------------------
    if (!historicalDB) {
        // Construct the full connection string
        const dbUrl = process.env.MONGO_HISTORIAL_DATA_URL + 'stock_database';

        connectMongo(dbUrl, 'Historical Data', logger)
            .then(async ({ db, client }) => {
                historicalDB = db;
                historicalClient = client;

                try {
                    historicalCollection = historicalDB.collection("stock_data");
                } catch (e) {
                    logger.error("Failed to set collection from provided db:", e);
                }
            })
            .catch((err) => {
                logger.error("MDB Historical Data | Failed to connect.", err);
            });
    }

    // ----------------------------------------------------
    // Route: Get History for Specific Symbol
    // ----------------------------------------------------
    app.get("/historicalData/:symbol", requireLogin, async (req, res) => {
        try {
            // Guard clause: Ensure DB is connected
            if (!historicalCollection) {
                logger.warn("Historical collection not ready.");
                return res.status(503).json([]);
            }

            const symbol = req.params.symbol;

            const docs = await historicalCollection
                .find({ stock_symbol: symbol })
                .project({ _id: 0 }) // Exclude internal MongoDB ID
                .sort({ date: 1 })   // Sort Chronologically (Oldest to Newest)
                .toArray();

            logger.info(`Fetched ${docs ? docs.length : 0} records for symbol="${symbol}"`);

            return res.status(200).json(docs);
        } catch (err) {
            logger.error("Error fetching historical data - returning []", err);
            return res.status(200).json([]);
        }
    });

    // ----------------------------------------------------
    // Route: Get Latest Closing Price for All Stocks
    // ----------------------------------------------------
    app.get("/lastDayData", requireLogin, async (req, res) => {
        try {
            if (!historicalCollection) {
                return res.status(503).json([]);
            }

            // Aggregation Pipeline: Retrieve the most recent record for every stock
            const docs = await historicalCollection.aggregate([
                // 1. Sort by Symbol (ASC) and Date (Newest first) to prepare for grouping
                {
                    $sort: {
                        stock_symbol: 1,
                        date: -1
                    }
                },

                // 2. Group by Symbol and pick the first document (the latest date)
                {
                    $group: {
                        _id: "$stock_symbol",
                        stock_symbol: { $first: "$stock_symbol" },
                        close: { $first: "$close" }
                    }
                },

                // 3. Remove the grouping _id and clean up output
                {
                    $project: {
                        _id: 0
                    }
                },

                // 4. Final alphabetical sort for the UI display
                {
                    $sort: {
                        stock_symbol: 1
                    }
                }
            ]).toArray();

            return res.status(200).json(docs);
        } catch (err) {
            logger.error("Error fetching last day data:", err);
            return res.status(200).json([]);
        }
    });
};