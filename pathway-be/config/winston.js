import { transports, format, createLogger } from "winston";

// Initialize the list of transports (outputs)
// We always want to log to the Console, regardless of environment.
const logTransports = [
    new transports.Console(),
];

// Configure file logging specifically for Production
if (process.env.NODE_ENV && process.env.NODE_ENV === "PRODUCTION") {
    // 1. Error logs: Capture only critical errors in a separate file
    logTransports.push(
        new transports.File({
            filename: "error.log",
            level: "error",
            // Best Practice: Uncolorize file logs to avoid ANSI codes (e.g., [31m) in text files
            format: format.uncolorize()
        })
    );

    // 2. Combined logs: Capture all logs (info, warn, error) in one file
    logTransports.push(
        new transports.File({
            filename: "combined.log",
            format: format.uncolorize()
        })
    );
}

// Create and export the logger instance
export default createLogger({
    // Define the custom log format
    format: format.combine(
        format.colorize(), // Colorize the output (mostly for console)
        format.timestamp({
            format: "YYYY-MM-DD hh:mm:ss"
        }),
        format.align(),
        format.printf(info => `[${info.timestamp}] [${info.level}] ${info.message}`)
    ),
    
    // Default to 'info' unless overridden by environment variable
    level: process.env.LOG_LEVEL || "info",
    
    // Attach the configured transports
    transports: logTransports
});