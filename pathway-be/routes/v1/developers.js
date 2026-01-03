import multer from "multer";
import { requireLogin } from "../../middleware/auth.js";

// ----------------------------------------------------
// File Upload Configuration
// ----------------------------------------------------

// Use memory storage to hold files in RAM temporarily before forwarding
// to the Python backend.
const storage = multer.memoryStorage();

const upload = multer({
    storage,
    limits: {
        fileSize: 5 * 1024 * 1024 // Limit: 5MB
    }
});

// Define the expected fields from the frontend upload form
const uploadMiddleware = upload.fields([
    { name: 'app.py', maxCount: 1 },           // Main strategy code
    { name: 'requirements.txt', maxCount: 1 }, // Dependencies list
    { name: 'config.json', maxCount: 1 }       // Configuration parameters
]);

/**
 * Registers routes for Developer Strategy Uploads.
 * Forwards uploaded files to the Python Backtest Engine.
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client (unused here)
 * @param {object} db - Database connection (unused here)
 */
export default (app, logger, authClient, db) => {

    app.post("/developers/upload", requireLogin, uploadMiddleware, async (req, res) => {
        try {
            // ------------------------------------------------
            // 1. Validation
            // ------------------------------------------------
            // Ensure the main strategy file exists before proceeding
            if (!req.files || !req.files['app.py']) {
                return res.status(400).json({
                    error: "Missing required file: app.py"
                });
            }

            // ------------------------------------------------
            // 2. Prepare Payload for Python Backend
            // ------------------------------------------------
            // We must map the incoming Node.js field names to the 
            // specific keys expected by the Python FastAPI endpoint.
            const form = new FormData();

            // Mapping: 'app.py' -> 'file'
            if (req.files['app.py']) {
                const f = req.files['app.py'][0];
                const blob = new Blob([f.buffer], { type: f.mimetype });
                form.append('file', blob, f.originalname);
            }

            // Mapping: 'requirements.txt' -> 'requirement' (Singular expected by Python)
            if (req.files['requirements.txt']) {
                const f = req.files['requirements.txt'][0];
                const blob = new Blob([f.buffer], { type: f.mimetype });
                form.append('requirement', blob, f.originalname);
            }

            // Mapping: 'config.json' -> 'config_json'
            if (req.files['config.json']) {
                const f = req.files['config.json'][0];
                const blob = new Blob([f.buffer], { type: f.mimetype });
                form.append('config_json', blob, f.originalname);
            }

            // ------------------------------------------------
            // 3. Upstream Request
            // ------------------------------------------------
            // Normalize URL by removing trailing slashes
            const baseUrl = process.env.DEVELOPER_BACKTEST_URL.replace(/\/+$/, "");
            const targetUrl = `${baseUrl}/run`;

            logger.info(`Forwarding developer upload to Python: ${targetUrl}`);

            const response = await fetch(targetUrl, {
                method: "POST",
                body: form,
            });

            // ------------------------------------------------
            // 4. Response Handling
            // ------------------------------------------------
            if (!response.ok) {
                // Parse text error from Python for debugging
                const errorText = await response.text();
                logger.error("Python Backend Error:", errorText);
                return res.status(response.status).send(errorText);
            }

            const data = await response.json();
            
            // Append the WebSocket URL so the frontend knows where to listen
            data.wsurl = process.env.DEVELOPER_BACKTEST_URL;
            
            return res.status(200).json(data);

        } catch (error) {
            logger.error("Backtest forwarding failed", error);
            return res.status(500).json({
                error: "Internal server error."
            });
        }
    });
};