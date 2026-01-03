import { requireLogin } from "../../middleware/auth.js";
import {
    initSession,
    checkAuth,
    logout
} from '../../config/authController.js';

/**
 * Registers Zerodha-related authentication routes.
 * * @param {object} app - The Express application instance
 * @param {object} logger - Logger instance (available for future route expansion)
 * @param {object} authClient - Auth client (available for future route expansion)
 * @param {object} db - Database connection (available for future route expansion)
 */
export default (app, logger, authClient, db) => {
    // ----------------------------------------------------
    // Zerodha Session Management Routes
    // Note: All endpoints are protected by 'requireLogin'
    // ----------------------------------------------------

    // Initialize a new MCP session for Zerodha
    app.post('/zerodha/init-session', requireLogin, initSession);

    // Check the authentication status of an existing session
    app.get('/zerodha/check-auth/:sessionId', requireLogin, checkAuth);

    // Logout and terminate the specific MCP session
    app.post('/zerodha/logout/:sessionId', requireLogin, logout);
};