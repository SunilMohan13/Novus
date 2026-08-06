/**
 * Novus API load test (k6)
 *
 * SLO targets (documented for staging/production gates):
 * - p95 latency < 2000 ms for /health
 * - p95 latency < 8000 ms for /query (RAG path)
 * - error rate < 1% under sustained load
 * - throughput >= 10 req/s sustained for 5 minutes
 *
 * Usage:
 *   k6 run scripts/load_test_k6.js
 *   BASE_URL=http://localhost:8000 JWT_TOKEN=... k6 run scripts/load_test_k6.js
 */

import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend } from "k6/metrics";

const errorRate = new Rate("errors");
const queryLatency = new Trend("query_latency_ms");

export const options = {
  stages: [
    { duration: "1m", target: 10 },
    { duration: "3m", target: 10 },
    { duration: "1m", target: 0 },
  ],
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<2000"],
    query_latency_ms: ["p(95)<8000"],
    errors: ["rate<0.01"],
  },
};

const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";
const JWT_TOKEN = __ENV.JWT_TOKEN || "";

export default function () {
  const headers = JWT_TOKEN
    ? { Authorization: `Bearer ${JWT_TOKEN}`, "Content-Type": "application/json" }
    : { "Content-Type": "application/json" };

  const health = http.get(`${BASE_URL}/health`, { headers });
  check(health, { "health status 200": (r) => r.status === 200 }) || errorRate.add(1);

  const queryPayload = JSON.stringify({
    query: "How do I troubleshoot BGP route reflector misconfiguration?",
    tenant_id: "cisco_com",
  });

  const queryStart = Date.now();
  const query = http.post(`${BASE_URL}/query`, queryPayload, { headers, timeout: "30s" });
  queryLatency.add(Date.now() - queryStart);

  const ok = check(query, {
    "query status 200": (r) => r.status === 200,
    "query has answer": (r) => r.body && r.body.length > 0,
  });
  if (!ok) {
    errorRate.add(1);
  }

  sleep(1);
}
