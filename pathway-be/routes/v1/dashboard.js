import { requireLogin } from "../../middleware/auth.js";
import prisma from "../../config/prisma/prismaClient.js";

/**
 * Registers routes for User Dashboard persistence.
 * Allows users to save and load their custom dashboard layouts.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused here)
 * @param {object} db - Database connection (unused here)
 */
export default (app, logger, authClient, db) => {

    // ----------------------------------------------------
    // LOAD DASHBOARD LAYOUT
    // ----------------------------------------------------
    app.get("/v1/dashboard/load", requireLogin, async (req, res) => {
        try {
            // Retrieve email from the authenticated session
            const email = req.session.user.email;

            const userDashboard = await prisma.dashboardTab.findUnique({
                where: { email }
            });

            // Log status (avoid logging the entire JSON blob if it's large)
            logger.info("Loaded dashboard configuration", { 
                user: email, 
                found: !!userDashboard 
            });

            res.json({
                dashboard: userDashboard?.dashboard ?? null
            });

        } catch (err) {
            logger.error("DASHBOARD LOAD ERROR:", err);
            res.status(500).json({
                error: "Internal Server Error"
            });
        }
    });

    // ----------------------------------------------------
    // SAVE DASHBOARD LAYOUT
    // ----------------------------------------------------
    app.post("/v1/dashboard/save", requireLogin, async (req, res) => {
        try {
            const email = req.session.user.email;
            const dashboardJson = req.body;

            // Basic validation
            if (!dashboardJson) {
                return res.status(400).json({ error: "Missing dashboard data" });
            }

            // Upsert: Create entry if it doesn't exist, otherwise update it
            const saved = await prisma.dashboardTab.upsert({
                where: { email },
                update: {
                    dashboard: dashboardJson,
                    updatedAt: new Date(),
                },
                create: {
                    email,
                    dashboard: dashboardJson,
                },
            });

            logger.info(`Dashboard saved successfully for ${email}`);

            res.json({
                success: true,
                dashboard: saved.dashboard
            });

        } catch (err) {
            // Best Practice: Use the injected logger for consistency
            logger.error("DASHBOARD SAVE ERROR:", err);
            res.status(500).json({
                error: "Server error"
            });
        }
    });
};