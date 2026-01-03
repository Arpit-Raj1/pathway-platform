import client from "prom-client";

// Access the global Prometheus registry
const register = client.register;

/**
 * Registers the /metrics endpoint.
 * This endpoint is scraped by Prometheus to gather application performance data.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused here)
 * @param {object} db - Database connection (unused here)
 */
export default (app, logger, authClient, db) => {
    
    app.get("/metrics", async (req, res) => {
        try {
            // Set the correct Content-Type header (usually text/plain)
            // so Prometheus can parse the format correctly.
            res.setHeader("Content-Type", register.contentType);
            
            // Generate and return the metrics string
            res.send(await register.metrics());
        } catch (err) {
            res.status(500).send(err);
        }
    });

};