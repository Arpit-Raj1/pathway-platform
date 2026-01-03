/*
Example Usage:
curl -v -X POST "http://localhost:4000/verify" \
  -H "Content-Type: application/json" \
  -H "x-chatbot-secret: [secret]" \
  -d '{
    "sessionToken": "[sessionToken]",
    "userId": "[userId]"
  }'
*/

/**
 * Registers the Session Verification Endpoint.
 * Used by external services (like a Chatbot) to validate a user's web session.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused in this specific route)
 * @param {object} db - MongoDB database instance
 */
export default (app, logger, authClient, db) => {
    app.post("/verify", async (req, res) => {
        try {
            // 1. Validate API Security (Shared Secret)
            const providedSecret = req.header("x-chatbot-secret");
            const expectedSecret = process.env.CHATBOT_SECRET_KEY;

            if (!expectedSecret) {
                logger?.error?.("CHATBOT_SECRET_KEY not set in environment variables");
                return res.status(500).json({
                    valid: false,
                    reason: "server-misconfigured"
                });
            }

            if (!providedSecret || providedSecret !== expectedSecret) {
                logger?.warn?.("verify: invalid chatbot secret provided");
                return res.status(401).json({
                    valid: false,
                    reason: "invalid-chatbot-secret"
                });
            }

            // 2. Validate Request Body
            const { sessionToken, userId } = req.body || {};
            
            if (!sessionToken || !userId) {
                return res.status(400).json({
                    valid: false,
                    reason: "missing-fields"
                });
            }

            // 3. Lookup Session in Database
            const session = await db
                .collection("session")
                .findOne({ token: sessionToken });

            if (!session) {
                logger?.warn?.("verify: session not found");
                return res.status(401).json({
                    valid: false,
                    reason: "invalid-session"
                });
            }

            // 4. Verify User Ownership
            // specific String() conversion ensures ObjectId and Strings compare correctly
            if (String(session.userId) !== String(userId)) {
                logger?.warn?.("verify: userId mismatch");
                return res.status(401).json({
                    valid: false,
                    reason: "user-mismatch"
                });
            }

            // 5. Verify Session Expiration
            if (session.expiresAt) {
                const expiresMs = new Date(session.expiresAt).getTime();
                if (Date.now() >= expiresMs) {
                    logger?.info?.("verify: session expired");
                    return res.status(401).json({
                        valid: false,
                        reason: "session-expired"
                    });
                }
            }

            // 6. Success
            return res.json({
                valid: true,
                reason: "ok"
            });

        } catch (err) {
            logger?.error?.("verify: unexpected error", { err });
            return res.status(500).json({
                valid: false,
                reason: "server-error"
            });
        }
    });
};