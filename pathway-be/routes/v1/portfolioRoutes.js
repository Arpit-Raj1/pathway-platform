import {
    getProfile,
    getHoldings,
    getPositions,
    getMargins,
    getMFHoldings,
    getOrders
} from '../../config/portfolioController.js';
import { requireLogin } from "../../middleware/auth.js";

/**
 * Registers Zerodha Portfolio Data Routes.
 * These endpoints retrieve real-time financial data via the MCP bridge.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance (unused here, kept for standard signature)
 * @param {object} authClient - Auth client (unused here, kept for standard signature)
 * @param {object} db - Database connection (unused here, kept for standard signature)
 */
export default (app, logger, authClient, db) => {
    // ----------------------------------------------------
    // Portfolio Data Endpoints
    // All routes require an active 'sessionId' and valid login
    // ----------------------------------------------------

    app.get('/zerodha/profile/:sessionId',     requireLogin, getProfile);
    app.get('/zerodha/holdings/:sessionId',    requireLogin, getHoldings);
    app.get('/zerodha/positions/:sessionId',   requireLogin, getPositions);
    app.get('/zerodha/margins/:sessionId',     requireLogin, getMargins);
    app.get('/zerodha/mf-holdings/:sessionId', requireLogin, getMFHoldings);
    app.get('/zerodha/orders/:sessionId',      requireLogin, getOrders);
};