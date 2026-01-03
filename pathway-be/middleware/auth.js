/**
 * Middleware to protect routes by verifying the user's session.
 * Expects 'authClient' to be available in 'req.app.locals'.
 * * @param {object} req - Express request object
 * @param {object} res - Express response object
 * @param {function} next - Express next middleware function
 */
export const requireLogin = async (req, res, next) => {
    try {
        // Access the globally stored authClient (Dependency Injection)
        const authClient = req.app.locals.authClient;

        // Validate the session using the headers (cookies/tokens) from the request
        const session = await authClient.api.getSession({
            headers: req.headers
        });

        // If no session exists or user is missing, deny access
        if (!session || !session.user) {
            return res.status(401).json({
                error: "Unauthorized"
            });
        }

        // Attach session and user data to the request object
        // This makes 'req.user' available to all downstream controllers
        req.session = session;
        req.user = session.user;

        next();
    } catch (error) {
        console.error("Auth Middleware Error:", error);
        return res.status(500).json({
            error: "Internal server error"
        });
    }
};