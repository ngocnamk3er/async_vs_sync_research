"""
FastAPI demo: Async vs Sync endpoints + SSE streaming.

Endpoints:
  GET /sync          - sync def, time.sleep (blocks thread)
  GET /async         - async def, asyncio.sleep (yields to event loop)
  GET /sse/async     - async SSE, true streaming, no thread held
  GET /sse/sync      - sync SSE, collect-then-return (no streaming)
  GET /sse/sync-true - sync SSE, true streaming via queue (holds thread)

Run:
  uvicorn app:app --reload --port 8001

Test manually:
  curl http://localhost:8001/sync
  curl http://localhost:8001/async
  curl -N http://localhost:8001/sse/async
"""

import os

# Force single-threaded BLAS so numpy's own internal thread pool doesn't
# confound the GIL experiment below (must be set before numpy is imported).
os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("MKL_NUM_THREADS", "1")

import asyncio
import queue
import time
import threading

import numpy as np
from fastapi import FastAPI
from fastapi.responses import StreamingResponse

app = FastAPI()

WORK_SECONDS = 2   # simulated I/O time per chunk
NUM_CHUNKS = 5     # number of chunks to stream

CPU_ITERATIONS = 55_000_000  # calibrated to ~2s of pure CPU work on this machine


def cpu_bound_work(n: int = CPU_ITERATIONS) -> int:
    """Pure CPU-bound work (no I/O, no sleep) — holds the GIL while running."""
    total = 0
    for i in range(n):
        total += i * i
    return total


MATRIX_SIZE = 4000  # calibrated to ~2s per matmul with single-threaded BLAS


def numpy_bound_work(size: int = MATRIX_SIZE) -> float:
    """
    CPU-bound work done in numpy (BLAS matmul in C).
    Unlike the pure-Python loop above, the C code releases the GIL while
    it crunches numbers — so other Python threads can actually run in
    parallel while this is in progress.
    """
    a = np.random.rand(size, size)
    b = np.random.rand(size, size)
    return float(np.dot(a, b).sum())


# ─────────────────────────────────────────────
# 1. Simple sync vs async (no SSE)
# ─────────────────────────────────────────────

@app.get("/sync")
def sync_endpoint():
    """
    Runs in anyio thread pool (FastAPI default for def).
    time.sleep BLOCKS the thread — other requests must wait for a free thread.
    """
    time.sleep(WORK_SECONDS)
    return {"message": "sync done", "slept": WORK_SECONDS}


@app.get("/async")
async def async_endpoint():
    """
    Runs directly in the event loop.
    asyncio.sleep YIELDS — event loop can handle other requests while waiting.
    """
    await asyncio.sleep(WORK_SECONDS)
    return {"message": "async done", "slept": WORK_SECONDS}


# ─────────────────────────────────────────────
# 1b. CPU-bound sync vs async (contrast with I/O-bound above)
# ─────────────────────────────────────────────

@app.get("/cpu/sync")
def cpu_sync():
    """
    Runs in anyio thread pool (def).
    Pure CPU work — GIL means threads take turns, no real parallel speedup.
    Still: event loop itself stays free to handle other async requests.
    """
    cpu_bound_work()
    return {"message": "cpu sync done"}


@app.get("/cpu/async-blocking")
async def cpu_async_blocking():
    """
    ANTI-PATTERN: async def running CPU-bound code directly.
    Never yields — BLOCKS the entire event loop (and every async endpoint,
    including /async and /sse/async) until this finishes.
    """
    cpu_bound_work()
    return {"message": "cpu async-blocking done"}


@app.get("/cpu/async-offload")
async def cpu_async_offload():
    """
    Correct pattern for CPU-bound work in async code: offload to a thread
    via run_in_executor. Event loop stays free; work is still GIL-bound
    like /cpu/sync.
    """
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, cpu_bound_work)
    return {"message": "cpu async-offload done"}


# ─────────────────────────────────────────────
# 1c. Same 3 patterns, but CPU-bound work is numpy (releases the GIL)
# ─────────────────────────────────────────────

@app.get("/cpu-np/sync")
def cpu_np_sync():
    """def, runs in anyio thread pool. numpy releases the GIL during matmul."""
    numpy_bound_work()
    return {"message": "cpu-np sync done"}


@app.get("/cpu-np/async-blocking")
async def cpu_np_async_blocking():
    """
    async def running numpy matmul directly (no executor).
    Still runs on the event loop thread, but numpy releases the GIL
    while the C code crunches — does that change anything for other
    requests waiting on the event loop?
    """
    numpy_bound_work()
    return {"message": "cpu-np async-blocking done"}


@app.get("/cpu-np/async-offload")
async def cpu_np_async_offload():
    """async def + run_in_executor, same offload pattern as /cpu/async-offload."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, numpy_bound_work)
    return {"message": "cpu-np async-offload done"}


# ─────────────────────────────────────────────
# 2. SSE variants
# ─────────────────────────────────────────────

@app.get("/sse/async")
async def sse_async():
    """
    Async SSE — true streaming.
    Connection stays open while streaming. No thread held.
    Client sees each chunk immediately as it arrives.
    """
    async def generate():
        for i in range(NUM_CHUNKS):
            await asyncio.sleep(WORK_SECONDS)  # simulate LLM generating a token
            yield f"data: chunk-{i}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(generate(), media_type="text/event-stream")


@app.get("/sse/sync-collect")
def sse_sync_collect():
    """
    Sync SSE — collect-then-return (NOT true streaming).
    Backend finishes ALL work first, then sends everything at once.
    Client waits until ALL chunks are ready before seeing anything.
    Thread is held only during collection, but connection is very short-lived.
    """
    chunks = []
    for i in range(NUM_CHUNKS):
        time.sleep(WORK_SECONDS)
        chunks.append(f"data: chunk-{i}\n\n")
    chunks.append("data: [DONE]\n\n")

    return StreamingResponse(iter(chunks), media_type="text/event-stream")


@app.get("/sse/sync-true")
def sse_sync_true():
    """
    Sync SSE — true streaming via queue.
    Client sees each chunk immediately (like async SSE).
    BUT: thread is held for the entire duration of the stream.
    → Thread pool (40 threads) = max 40 concurrent users.
    """
    q: queue.Queue = queue.Queue()

    async def _produce():
        for i in range(NUM_CHUNKS):
            await asyncio.sleep(WORK_SECONDS)
            q.put(f"data: chunk-{i}\n\n")
        q.put(None)  # sentinel: stream ended

    # Schedule async producer on the main event loop
    loop = asyncio.get_event_loop()
    asyncio.run_coroutine_threadsafe(_produce(), loop)

    def sync_gen():
        while True:
            chunk = q.get()  # blocks this thread until chunk is ready
            if chunk is None:
                break
            yield chunk
        yield "data: [DONE]\n\n"

    return StreamingResponse(sync_gen(), media_type="text/event-stream")


# ─────────────────────────────────────────────
# 3. Concurrency visualizer
# ─────────────────────────────────────────────

_active: dict[str, int] = {"sync": 0, "async": 0, "sse_async": 0}


@app.get("/stats")
async def stats():
    """Show how many requests are currently active per endpoint type."""
    return _active


@app.get("/sync/tracked")
def sync_tracked():
    _active["sync"] += 1
    try:
        time.sleep(WORK_SECONDS)
        return {"active_at_peak": _active["sync"]}
    finally:
        _active["sync"] -= 1


@app.get("/async/tracked")
async def async_tracked():
    _active["async"] += 1
    try:
        await asyncio.sleep(WORK_SECONDS)
        return {"active_at_peak": _active["async"]}
    finally:
        _active["async"] -= 1


@app.get("/sse/async/tracked")
async def sse_async_tracked():
    _active["sse_async"] += 1

    async def generate():
        try:
            for i in range(NUM_CHUNKS):
                await asyncio.sleep(WORK_SECONDS)
                yield f"data: chunk-{i} (active={_active['sse_async']})\n\n"
            yield "data: [DONE]\n\n"
        finally:
            _active["sse_async"] -= 1

    return StreamingResponse(generate(), media_type="text/event-stream")
