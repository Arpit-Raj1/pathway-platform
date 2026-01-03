import cors from "cors";
import { Counter } from "prom-client";

// Define the Prometheus metric
const httpRequestsTotal = new Counter({
    name: "http_requests_total",
    help: "Total number of HTTP requests",
    labelNames: ["method", "route", "status"],
});

/**
 * Configures global middleware for CORS, Metrics, and Request Logging.
 * @param {object} app - The Express app instance
 * @param {object} logger - The logger instance (e.g., Winston/Pino)
 */
export default function (app, logger) {
    // 1. Configure CORS
    app.use(
        cors({
            origin: process.env.FRONTEND_URL,
            methods: ["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
            allowedHeaders: ["Content-Type", "Authorization", "X-Requested-With"],
            credentials: true,
        })
    );

    // 2. Global Middleware for Logging and Metrics
    app.use((req, res, next) => {
        // We listen for the 'finish' event to ensure we capture the final status code
        // and only log after the request has been processed.
        res.on("finish", () => {
            const route = req.route?.path || req.path;
            const status = res.statusCode;

            httpRequestsTotal.inc({
                method: req.method,
                route,
                status: String(status),
            });

            const logMessage = [
                `${req.method} ${req.path} ${status}`,
                `Request Body: ${JSON.stringify(req.body)}`,
                `Request QueryParams: ${JSON.stringify(req.query)}`
            ].join("\n\t");

            logger.debug(logMessage);
        });

        next();
    });
};