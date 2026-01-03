/**
 * Registers the root API route.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused)
 * @param {object} db - Database connection (unused)
 */
export default (app, logger, authClient, db) => {
    
    app.get("/", async (req, res) => {
        // Return a simple 200 OK status to indicate uptime
        res.status(200).send("Hello, Pathway.");
    });
    
};