#!/usr/bin/env python3
"""
Locust load test for Novus API Gateway.

SLO targets (documented for staging/production gates):
- p95 latency < 2000 ms for /health
- p95 latency < 8000 ms for /query (RAG path)
- failure rate < 1% under 10 concurrent users for 5 minutes
- sustained throughput >= 10 req/s

Usage:
  locust -f scripts/load_test_locust.py --host http://localhost:8000
  JWT_TOKEN=... locust -f scripts/load_test_locust.py --host http://localhost:8000
"""

from __future__ import annotations

import os

from locust import HttpUser, between, task


class NovusUser(HttpUser):
    wait_time = between(0.5, 1.5)

    def on_start(self) -> None:
        token = os.getenv("JWT_TOKEN", "")
        self.headers = {"Content-Type": "application/json"}
        if token:
            self.headers["Authorization"] = f"Bearer {token}"

    @task(3)
    def health(self) -> None:
        with self.client.get("/health", headers=self.headers, catch_response=True) as response:
            if response.status_code != 200:
                response.failure(f"unexpected status {response.status_code}")

    @task(1)
    def query(self) -> None:
        payload = {
            "query": "Explain OSPF area design best practices for enterprise networks.",
            "tenant_id": "cisco_com",
        }
        with self.client.post(
            "/query",
            json=payload,
            headers=self.headers,
            timeout=30,
            catch_response=True,
        ) as response:
            if response.status_code != 200:
                response.failure(f"unexpected status {response.status_code}")
            elif not response.text:
                response.failure("empty response body")
