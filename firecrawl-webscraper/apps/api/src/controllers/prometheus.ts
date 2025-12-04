/**
 * Prometheus Metrics Endpoint for Firecrawl
 * 
 * Exposes consolidated metrics in Prometheus format at /metrics
 * for external scraping by Prometheus server.
 */

import type { Request, Response } from "express";
import { nuqGetLocalMetrics, scrapeQueue } from "../services/worker/nuq";
import { redisEvictConnection } from "../services/redis";
import {
  getIndexInsertQueueLength,
  getIndexRFInsertQueueLength,
  getOMCEQueueLength,
} from "../services";
import { getWebhookInsertQueueLength } from "../services/webhook";
import { logger } from "../lib/logger";
import os from "os";

// Track request counts and durations
let totalRequests = 0;
let successfulRequests = 0;
let failedRequests = 0;
let totalScrapeRequests = 0;
let totalCrawlRequests = 0;
let totalMapRequests = 0;
let totalExtractRequests = 0;
let totalSearchRequests = 0;

// Track response times (simple moving average)
let avgResponseTime = 0;
let responseTimeCount = 0;

// Start time for uptime calculation
const startTime = Date.now();

/**
 * Increment request counter by type
 */
export function incrementRequestCount(
  type: 'scrape' | 'crawl' | 'map' | 'extract' | 'search' | 'other',
  success: boolean
) {
  totalRequests++;
  if (success) {
    successfulRequests++;
  } else {
    failedRequests++;
  }

  switch (type) {
    case 'scrape':
      totalScrapeRequests++;
      break;
    case 'crawl':
      totalCrawlRequests++;
      break;
    case 'map':
      totalMapRequests++;
      break;
    case 'extract':
      totalExtractRequests++;
      break;
    case 'search':
      totalSearchRequests++;
      break;
  }
}

/**
 * Record response time for averaging
 */
export function recordResponseTime(durationMs: number) {
  responseTimeCount++;
  // Calculate running average
  avgResponseTime = avgResponseTime + (durationMs - avgResponseTime) / responseTimeCount;
}

/**
 * Get concurrency limit queue metrics
 */
async function getConcurrencyLimitMetrics(): Promise<string> {
  try {
    let cursor: string = "0";
    const metrics: Record<string, number> = {};
    
    do {
      const res = await redisEvictConnection.sscan(
        "concurrency-limit-queues",
        cursor,
      );
      cursor = res[0];
      const keys = res[1];

      for (const key of keys) {
        const jobCount = await redisEvictConnection.zcard(key);
        if (jobCount > 0) {
          const teamId = key.split(":")[1];
          metrics[teamId] = jobCount;
        }
      }
    } while (cursor !== "0");

    if (Object.keys(metrics).length === 0) {
      return "";
    }

    return `# HELP firecrawl_concurrency_limit_queue_job_count Jobs in concurrency limit queue per team
# TYPE firecrawl_concurrency_limit_queue_job_count gauge
${Object.entries(metrics)
  .map(([key, value]) => `firecrawl_concurrency_limit_queue_job_count{team_id="${key}"} ${value}`)
  .join("\n")}`;
  } catch (error) {
    logger.warn("Failed to get concurrency limit metrics", { error });
    return "";
  }
}

/**
 * Get queue length metrics
 */
async function getQueueMetrics(): Promise<string> {
  try {
    const [indexQueueLength, webhookQueueLength, indexRFQueueLength, omceQueueLength] = await Promise.all([
      getIndexInsertQueueLength().catch(() => 0),
      getWebhookInsertQueueLength().catch(() => 0),
      getIndexRFInsertQueueLength().catch(() => 0),
      getOMCEQueueLength().catch(() => 0),
    ]);

    return `# HELP firecrawl_index_queue_length Items in the index insert queue
# TYPE firecrawl_index_queue_length gauge
firecrawl_index_queue_length ${indexQueueLength}

# HELP firecrawl_webhook_queue_length Items in the webhook queue
# TYPE firecrawl_webhook_queue_length gauge
firecrawl_webhook_queue_length ${webhookQueueLength}

# HELP firecrawl_index_rf_queue_length Items in the index RF queue
# TYPE firecrawl_index_rf_queue_length gauge
firecrawl_index_rf_queue_length ${indexRFQueueLength}

# HELP firecrawl_omce_queue_length Items in the OMCE queue
# TYPE firecrawl_omce_queue_length gauge
firecrawl_omce_queue_length ${omceQueueLength}`;
  } catch (error) {
    logger.warn("Failed to get queue metrics", { error });
    return "";
  }
}

/**
 * Get NuQ scrape queue metrics
 */
async function getNuqScrapeQueueMetrics(): Promise<string> {
  try {
    const nuqMetrics = await scrapeQueue.getMetrics();
    return nuqMetrics || "";
  } catch (error) {
    logger.warn("Failed to get NuQ scrape queue metrics", { error });
    return "";
  }
}

/**
 * Get application metrics
 */
function getApplicationMetrics(): string {
  const uptimeSeconds = Math.floor((Date.now() - startTime) / 1000);
  const memUsage = process.memoryUsage();
  const cpuUsage = process.cpuUsage();
  
  return `# HELP firecrawl_uptime_seconds Time since service started
# TYPE firecrawl_uptime_seconds counter
firecrawl_uptime_seconds ${uptimeSeconds}

# HELP firecrawl_requests_total Total number of API requests
# TYPE firecrawl_requests_total counter
firecrawl_requests_total ${totalRequests}

# HELP firecrawl_requests_success_total Successful API requests
# TYPE firecrawl_requests_success_total counter
firecrawl_requests_success_total ${successfulRequests}

# HELP firecrawl_requests_failed_total Failed API requests
# TYPE firecrawl_requests_failed_total counter
firecrawl_requests_failed_total ${failedRequests}

# HELP firecrawl_scrape_requests_total Total scrape requests
# TYPE firecrawl_scrape_requests_total counter
firecrawl_scrape_requests_total ${totalScrapeRequests}

# HELP firecrawl_crawl_requests_total Total crawl requests
# TYPE firecrawl_crawl_requests_total counter
firecrawl_crawl_requests_total ${totalCrawlRequests}

# HELP firecrawl_map_requests_total Total map requests
# TYPE firecrawl_map_requests_total counter
firecrawl_map_requests_total ${totalMapRequests}

# HELP firecrawl_extract_requests_total Total extract requests
# TYPE firecrawl_extract_requests_total counter
firecrawl_extract_requests_total ${totalExtractRequests}

# HELP firecrawl_search_requests_total Total search requests
# TYPE firecrawl_search_requests_total counter
firecrawl_search_requests_total ${totalSearchRequests}

# HELP firecrawl_avg_response_time_ms Average response time in milliseconds
# TYPE firecrawl_avg_response_time_ms gauge
firecrawl_avg_response_time_ms ${avgResponseTime.toFixed(2)}

# HELP firecrawl_memory_heap_used_bytes Heap memory used
# TYPE firecrawl_memory_heap_used_bytes gauge
firecrawl_memory_heap_used_bytes ${memUsage.heapUsed}

# HELP firecrawl_memory_heap_total_bytes Total heap memory
# TYPE firecrawl_memory_heap_total_bytes gauge
firecrawl_memory_heap_total_bytes ${memUsage.heapTotal}

# HELP firecrawl_memory_rss_bytes Resident set size
# TYPE firecrawl_memory_rss_bytes gauge
firecrawl_memory_rss_bytes ${memUsage.rss}

# HELP firecrawl_memory_external_bytes External memory
# TYPE firecrawl_memory_external_bytes gauge
firecrawl_memory_external_bytes ${memUsage.external}

# HELP firecrawl_cpu_user_microseconds CPU user time
# TYPE firecrawl_cpu_user_microseconds counter
firecrawl_cpu_user_microseconds ${cpuUsage.user}

# HELP firecrawl_cpu_system_microseconds CPU system time
# TYPE firecrawl_cpu_system_microseconds counter
firecrawl_cpu_system_microseconds ${cpuUsage.system}

# HELP firecrawl_nodejs_active_handles Active handles
# TYPE firecrawl_nodejs_active_handles gauge
firecrawl_nodejs_active_handles ${(process as any)._getActiveHandles?.()?.length || 0}

# HELP firecrawl_nodejs_active_requests Active requests
# TYPE firecrawl_nodejs_active_requests gauge
firecrawl_nodejs_active_requests ${(process as any)._getActiveRequests?.()?.length || 0}

# HELP firecrawl_system_load_avg_1m System load average 1 minute
# TYPE firecrawl_system_load_avg_1m gauge
firecrawl_system_load_avg_1m ${os.loadavg()[0].toFixed(2)}

# HELP firecrawl_system_load_avg_5m System load average 5 minutes
# TYPE firecrawl_system_load_avg_5m gauge
firecrawl_system_load_avg_5m ${os.loadavg()[1].toFixed(2)}

# HELP firecrawl_system_load_avg_15m System load average 15 minutes
# TYPE firecrawl_system_load_avg_15m gauge
firecrawl_system_load_avg_15m ${os.loadavg()[2].toFixed(2)}

# HELP firecrawl_system_free_memory_bytes Free system memory
# TYPE firecrawl_system_free_memory_bytes gauge
firecrawl_system_free_memory_bytes ${os.freemem()}

# HELP firecrawl_system_total_memory_bytes Total system memory
# TYPE firecrawl_system_total_memory_bytes gauge
firecrawl_system_total_memory_bytes ${os.totalmem()}`;
}

/**
 * Main Prometheus metrics endpoint controller
 */
export async function prometheusMetricsController(_req: Request, res: Response) {
  try {
    const [concurrencyMetrics, queueMetrics, nuqLocalMetrics, nuqScrapeMetrics] = await Promise.all([
      getConcurrencyLimitMetrics(),
      getQueueMetrics(),
      Promise.resolve(nuqGetLocalMetrics()),
      getNuqScrapeQueueMetrics(),
    ]);

    const applicationMetrics = getApplicationMetrics();

    const allMetrics = [
      "# Firecrawl Prometheus Metrics",
      "",
      "# === Application Metrics ===",
      applicationMetrics,
      "",
      "# === Queue Metrics ===",
      queueMetrics,
      "",
      "# === NuQ Pool Metrics ===",
      nuqLocalMetrics,
      "",
      "# === NuQ Scrape Queue Metrics ===",
      nuqScrapeMetrics,
      "",
      "# === Concurrency Limit Metrics ===",
      concurrencyMetrics,
    ]
      .filter(Boolean)
      .join("\n");

    res.contentType("text/plain; charset=utf-8");
    res.send(allMetrics);
  } catch (error) {
    logger.error("Error generating Prometheus metrics", { error });
    res.status(500).contentType("text/plain").send("# Error generating metrics\n");
  }
}

/**
 * Simple health check endpoint
 */
export function healthCheckController(_req: Request, res: Response) {
  res.json({
    status: "healthy",
    service: "firecrawl-api",
    timestamp: new Date().toISOString(),
    uptime: Math.floor((Date.now() - startTime) / 1000),
  });
}
