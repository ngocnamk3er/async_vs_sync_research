"""
Load test cho async-sync-research/app.py

Run:
    locust -f locustfile.py --host http://localhost:8001

Test từng endpoint riêng bằng tag:
    locust -f locustfile.py --host http://localhost:8001 --tags simple
    locust -f locustfile.py --host http://localhost:8001 --tags sse
"""

import json
import time
import requests
from locust import HttpUser, task, between, tag


def _read_sse(url: str, host: str) -> tuple[int, float]:
    """Read full SSE stream, return (chunk_count, elapsed_ms)."""
    t0 = time.perf_counter()
    count = 0
    try:
        with requests.get(host + url, stream=True, timeout=60) as resp:
            for line in resp.iter_lines():
                if line:
                    line = line.decode() if isinstance(line, bytes) else line
                    if line.startswith("data:") and "[DONE]" not in line:
                        count += 1
    except Exception:
        pass
    return count, (time.perf_counter() - t0) * 1000


class ResearchUser(HttpUser):
    wait_time = between(0.5, 1)

    # ── Simple endpoints ──────────────────────────────────────────────────

    @tag("simple")
    @task
    def test_sync(self):
        self.client.get("/sync")

    @tag("simple")
    @task
    def test_async(self):
        self.client.get("/async")

    # ── SSE endpoints ─────────────────────────────────────────────────────

    @tag("sse")
    @task
    def test_sse_async(self):
        chunks, elapsed = _read_sse("/sse/async", self.host)
        self.environment.events.request.fire(
            request_type="SSE",
            name="/sse/async",
            response_time=elapsed,
            response_length=chunks,
            exception=None,
            context={},
        )

    @tag("sse")
    @task
    def test_sse_sync_collect(self):
        chunks, elapsed = _read_sse("/sse/sync-collect", self.host)
        self.environment.events.request.fire(
            request_type="SSE",
            name="/sse/sync-collect",
            response_time=elapsed,
            response_length=chunks,
            exception=None,
            context={},
        )

    @tag("sse")
    @task
    def test_sse_sync_true(self):
        chunks, elapsed = _read_sse("/sse/sync-true", self.host)
        self.environment.events.request.fire(
            request_type="SSE",
            name="/sse/sync-true",
            response_time=elapsed,
            response_length=chunks,
            exception=None,
            context={},
        )
