import { readdirSync, statSync } from "fs";
import { join, dirname } from "path";
import { fileURLToPath, pathToFileURL } from "url";

// 1. Recreate __dirname for ESM (since it's not available by default in .mjs/type:module)
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

/**
 * Dynamic Route Loader.
 * Scans subdirectories in the current folder, imports route files, 
 * and injects dependencies (app, logger, auth, db).
 * * @param {object} app - Express application instance
 * @param {object} logger - Logger instance
 * @param {object} authClient - Auth client
 * @param {object} db - Database connection
 */
export default async (app, logger, authClient, db) => {
    let total = 0;
    let loaded = 0;

    // 2. Read the directory to find route groups (folders)
    const items = readdirSync(__dirname);

    for (const folder of items) {
        // Skip the index file itself and non-directory items (safety check)
        if (folder === "index.js") continue;

        const folderPath = join(__dirname, folder);

        // specific check to ensure we are looking at a directory before reading it
        if (statSync(folderPath).isDirectory()) {
            
            // Get all files in the subfolder, filtering out disabled files
            const files = readdirSync(folderPath)
                .filter(file => !file.endsWith(".js.disabled") && file.endsWith(".js"));

            for (const file of files) {
                total++;
                try {
                    // Construct the absolute path
                    const filePath = join(folderPath, file);

                    // 3. Convert path to URL (Critical for Windows compatibility in ESM)
                    // Node's dynamic import() requires a file:// URL on Windows
                    const importUrl = pathToFileURL(filePath).href;

                    // 4. Dynamic Import (replaces require)
                    const routeModule = await import(importUrl);

                    // Execute the default export of the route file
                    if (routeModule.default && typeof routeModule.default === 'function') {
                        // Dependency Injection
                        await routeModule.default(app, logger, authClient, db);
                        loaded++;
                    } else {
                        logger.warn(`ROUTER | Skipped ${folder}/${file}: No default export function found.`);
                    }

                } catch (e) {
                    // Catch individual file errors so one bad route doesn't crash the server
                    logger.error(`ROUTER | Load failed: ${folder}/${file} - ${e.message}`);
                }
            }
        }
    }

    // 5. 404 Handler
    app.use((req, res) => {
        res.status(404).json({
            error: "Not Found"
        });
    });

    logger.info(`ROUTER | ${loaded}/${total} routes loaded successfully.`);
};