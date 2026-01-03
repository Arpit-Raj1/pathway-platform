import client from "prom-client";

const register = client.register;

// ----------------------------------------------------
// Internal State
// ----------------------------------------------------
let globalCounter = 0;
const counters = {};

// ----------------------------------------------------
// Prometheus Metrics Definitions
// ----------------------------------------------------

// Gauge to track the total number of connections across the entire server
const wsGlobalCounter = new client.Gauge({
    name: "ws_global_connections",
    help: "Total active WebSocket connections",
    registers: [register],
});

// Gauge to track connections segmented by specific feeds (labels)
const wsNamedCounters = new client.Gauge({
    name: "ws_named_connections",
    help: "Active WebSocket connections by feed",
    labelNames: ["feed"],
    registers: [register],
});

// ----------------------------------------------------
// Helper Functions
// ----------------------------------------------------

/**
 * Syncs the internal state variables with the Prometheus metrics.
 * Should be called whenever the state changes.
 */
function updateMetrics() {
    wsGlobalCounter.set(globalCounter);
    Object.keys(counters).forEach((feed) => {
        wsNamedCounters.set({ feed }, counters[feed]);
    });
}

/**
 * Increments the connection count for a specific feed name.
 * @param {string} name - The identifier for the feed/room
 */
function addCount(name) {
    if (!counters[name]) {
        counters[name] = 0;
    }
    counters[name] += 1;
    globalCounter += 1;
    
    updateMetrics();
}

/**
 * Decrements the connection count for a specific feed name.
 * Contains safety checks to prevent negative counts.
 * @param {string} name - The identifier for the feed/room
 */
function removeCount(name) {
    if (counters[name] && counters[name] > 0) {
        counters[name] -= 1;
    }
    if (globalCounter > 0) {
        globalCounter -= 1;
    }
    
    updateMetrics();
}

/**
 * returns the full snapshot of current connection counts.
 */
function getAllCount() {
    return {
        globalCount: globalCounter,
        counters,
    };
}

/**
 * Returns the connection count for a specific feed.
 * @param {string} name - The identifier for the feed/room
 */
function getCountByName(name) {
    return {
        nameCount: counters[name] || 0,
    };
}

export {
    addCount,
    removeCount,
    getAllCount,
    getCountByName,
    wsGlobalCounter,
    wsNamedCounters,
    updateMetrics,
};