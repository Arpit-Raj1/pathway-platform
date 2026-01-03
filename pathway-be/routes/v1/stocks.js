import prisma from "../../config/prisma/prismaClient.js";
import { requireLogin } from "../../middleware/auth.js";

/**
 * Registers routes for managing Starred/Watchlisted stocks.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused here)
 * @param {object} db - Database connection (unused here, using Prisma instead)
 */
export default (app, logger, authClient, db) => {

    // ------------------------------
    // GET STARRED STOCKS
    // ------------------------------
    app.get("/list", requireLogin, async (req, res) => {
        try {
            // 'req.session.user' is populated by the requireLogin middleware
            const email = req.session.user.email;

            const record = await prisma.starredStock.findUnique({
                where: { email }
            });

            return res.json({
                stocks: record?.starredStocks ?? []
            });

        } catch (error) {
            logger.error("LIST ERROR:", error);
            res.status(500).json({
                error: "Internal server error"
            });
        }
    });

    // ------------------------------
    // TOGGLE STARRED STOCK
    // ------------------------------
    app.post("/toggle", requireLogin, async (req, res) => {
        try {
            const { symbol } = req.body;
            
            // 1. Validation
            if (!symbol) {
                logger.warn("Toggle attempted without symbol");
                return res.status(400).json({
                    error: "Missing symbol"
                });
            }

            const email = req.session.user.email;

            // 2. Fetch current state
            const record = await prisma.starredStock.findUnique({
                where: { email }
            });

            // 3. Calculate new state (Add or Remove)
            const current = record?.starredStocks ?? [];
            const exists = current.includes(symbol);
            
            const updated = exists
                ? current.filter((s) => s !== symbol) // Remove if exists
                : [...current, symbol];               // Add if not exists

            logger.info(`Updating watchlist for ${email}: ${exists ? 'Removing' : 'Adding'} ${symbol}`);

            // 4. Persist to DB
            // We use upsert to handle both first-time creation and updates
            const result = await prisma.starredStock.upsert({
                where: { email },
                update: { starredStocks: updated },
                create: {
                    email,
                    starredStocks: updated
                }
            });

            logger.info("✅ Update successful");

            res.json({
                success: true,
                starredStocks: updated
            });

        } catch (error) {
            logger.error("TOGGLE ERROR:", error);
            res.status(500).json({
                error: error.message || "Internal server error"
            });
        }
    });
}