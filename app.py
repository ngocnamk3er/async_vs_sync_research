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
import json
import queue
import time
import threading

import anyio
import httpx
import numpy as np
import psutil
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, StreamingResponse

_process = psutil.Process(os.getpid())
_process.cpu_percent(interval=None)  # first call primes the baseline (always returns 0.0)
psutil.cpu_percent(interval=None)    # same priming for the system-wide reading

try:
    # Internal anyio state that holds the actual worker Thread objects for the
    # `def`-endpoint pool. Not public API, but this is a research/demo app —
    # used here only to visualize real thread identities, not for logic.
    from anyio._backends._asyncio import _threadpool_idle_workers, _threadpool_workers
except ImportError:  # pragma: no cover - anyio internals moved/changed
    _threadpool_workers = None
    _threadpool_idle_workers = None

app = FastAPI()

_inflight = {"count": 0}           # total concurrent requests currently on the event loop
_executor_active = {"busy": 0}     # requests that have SUBMITTED work and are awaiting the result
                                    # (NOT the same as "currently running on a thread" — submit()
                                    # never blocks, so this can exceed max_workers when the pool
                                    # is saturated and extra work is queued internally)
_executor_running = {"count": 0}   # requests whose work is ACTUALLY executing on a worker thread
_executor_running_lock = threading.Lock()

# uvicorn defaults to uvloop, whose Loop._default_executor is a Cython-level
# attribute invisible to Python introspection (getattr returns nothing useful).
# We create our own executor with the SAME default sizing asyncio would use,
# and pass it explicitly instead of `None`, so /viz/status can inspect it
# regardless of which event loop implementation is running.
import concurrent.futures

_default_executor = concurrent.futures.ThreadPoolExecutor(thread_name_prefix="asyncio")

# Separate, dedicated pool for the "real multi-core" comparison endpoint.
# Unlike ThreadPoolExecutor, each worker here is its own OS PROCESS with its
# own GIL — pure-Python CPU-bound work actually parallelizes across cores.
# max_workers left at its default (os.cpu_count() — one worker per core).
_process_executor = concurrent.futures.ProcessPoolExecutor()
_process_active = {"submitted": 0}  # requests currently awaiting work on _process_executor


def _run_and_count(fn, *args):
    """Runs ON the worker thread — only counts time actually executing, not queued."""
    with _executor_running_lock:
        _executor_running["count"] += 1
    try:
        return fn(*args)
    finally:
        with _executor_running_lock:
            _executor_running["count"] -= 1


@app.middleware("http")
async def track_inflight(request, call_next):
    _inflight["count"] += 1
    try:
        return await call_next(request)
    finally:
        _inflight["count"] -= 1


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


@app.get("/sync/real-io")
def sync_real_io(request: Request):
    """
    Like /sync, but the 2s is REAL blocking network I/O instead of time.sleep:
    a sync httpx call over a real socket to /async on this same server (which
    answers after 2s). Runs in the anyio thread pool and holds its thread for
    the whole call; the socket wait releases the GIL, same as any sync client
    (requests, a sync DB driver...). Note the upstream /async runs on the event
    loop, so if the loop is frozen (e.g. /cpu/async-blocking) this call stalls too.
    """
    url = str(request.base_url).rstrip("/") + "/async"
    resp = httpx.get(url, timeout=30)
    return {"message": "sync real-io done", "upstream": resp.json()}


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
    _executor_active["busy"] += 1
    try:
        await loop.run_in_executor(_default_executor, _run_and_count, cpu_bound_work)
    finally:
        _executor_active["busy"] -= 1
    return {"message": "cpu async-offload done"}


@app.get("/cpu/async-offload-process")
async def cpu_async_offload_process():
    """
    Same CPU-bound work, offloaded to a ProcessPoolExecutor instead of a
    ThreadPoolExecutor. Each worker is a separate OS process with its own
    GIL — a burst of N concurrent requests here should show REAL multi-core
    speedup (pidstat total CPU ~N*100%), unlike /cpu/async-offload which
    stays pinned near ~100% total regardless of N.
    """
    loop = asyncio.get_event_loop()
    _process_active["submitted"] += 1
    try:
        await loop.run_in_executor(_process_executor, cpu_bound_work)
    finally:
        _process_active["submitted"] -= 1
    return {"message": "cpu async-offload-process done"}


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
    _executor_active["busy"] += 1
    try:
        await loop.run_in_executor(_default_executor, _run_and_count, numpy_bound_work)
    finally:
        _executor_active["busy"] -= 1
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
# 4. Live thread/pool visualizer
# ─────────────────────────────────────────────

@app.get("/viz")
async def viz_page():
    """Live dashboard: event loop, anyio threadpool, asyncio default executor."""
    return FileResponse(
        os.path.join(os.path.dirname(__file__), "dashboard.html"),
        headers={"Cache-Control": "no-store"},  # dashboard.html changes often during dev — never cache it
    )


_process_psutil_cache: dict[int, psutil.Process] = {}  # pid -> psutil handle, for per-process cpu_percent


def _collect_process_pool_workers() -> list[dict]:
    """
    ProcessPoolExecutor has no `._threads` like ThreadPoolExecutor — its
    workers are real OS processes (`._processes`, pid -> multiprocessing
    Process). We use psutil per-pid to see actual CPU usage of each one,
    which is also how we visually prove they run on separate cores.
    """
    result = []
    for pid, proc in list(_process_executor._processes.items()):
        if not proc.is_alive():
            continue
        ps_proc = _process_psutil_cache.get(pid)
        if ps_proc is None:
            try:
                ps_proc = psutil.Process(pid)
                ps_proc.cpu_percent(interval=None)  # prime baseline
            except psutil.NoSuchProcess:
                continue
            _process_psutil_cache[pid] = ps_proc
        try:
            cpu = ps_proc.cpu_percent(interval=None)
        except psutil.NoSuchProcess:
            continue
        result.append({"pid": pid, "cpu_percent": cpu, "busy": cpu > 5.0})
    return result


def _collect_viz_status() -> dict:
    """Snapshot of every thread/pool backing this FastAPI process (sync, no I/O)."""
    # anyio threadpool (used by every `def` endpoint, e.g. /sync, /cpu/sync)
    limiter = anyio.to_thread.current_default_thread_limiter()
    if _threadpool_workers is not None:
        try:
            workers = _threadpool_workers.get()
        except LookupError:
            workers = set()
        try:
            idle = _threadpool_idle_workers.get()
        except LookupError:
            idle = []
        idle_idents = {w.ident for w in idle}
        anyio_threads = [
            {"id": w.ident, "name": w.name, "busy": w.ident not in idle_idents}
            for w in sorted(workers, key=lambda w: w.ident or 0)
        ]
    else:
        anyio_threads = []

    # Our stand-in for asyncio's default executor (see comment near its creation:
    # uvloop hides the real `_default_executor` from Python introspection).
    executor_threads = list(getattr(_default_executor, "_threads", []) or [])
    executor_max = _default_executor._max_workers

    mem = _process.memory_info()
    vm = psutil.virtual_memory()

    return {
        "event_loop": {"in_flight": _inflight["count"]},
        "resources": {
            "process": {
                # % of ONE core; can exceed 100 when multiple cores are truly
                # used in parallel (e.g. numpy releasing the GIL) — this is
                # the same number `pidstat` reported throughout the research.
                "cpu_percent": _process.cpu_percent(interval=None),
                "rss_mb": mem.rss / (1024 * 1024),
                "num_threads": _process.num_threads(),
            },
            "system": {
                "cpu_percent": psutil.cpu_percent(interval=None),
                "cpu_count": psutil.cpu_count(),
                "memory_percent": vm.percent,
                "memory_used_mb": (vm.total - vm.available) / (1024 * 1024),
                "memory_total_mb": vm.total / (1024 * 1024),
            },
        },
        "anyio_pool": {
            "total_tokens": int(limiter.total_tokens),
            "spawned": len(anyio_threads),
            "busy": sum(1 for t in anyio_threads if t["busy"]),
            "threads": anyio_threads,
        },
        "executor_pool": {
            "max_workers": executor_max,
            "spawned": len(executor_threads),
            "submitted": _executor_active["busy"],       # submitted, awaiting result (submit() never blocks)
            "running": _executor_running["count"],       # actually executing on a thread right now
            "queued": max(0, _executor_active["busy"] - _executor_running["count"]),  # submitted but waiting for a free thread
            "threads": [
                {"id": t.ident, "name": t.name}
                for t in executor_threads
                if t and t.is_alive()
            ],
        },
        "process_pool": {
            "max_workers": _process_executor._max_workers,
            "spawned": len(_process_executor._processes),
            "submitted": _process_active["submitted"],
            "processes": _collect_process_pool_workers(),
        },
    }


@app.get("/viz/status")
async def viz_status():
    """One-off snapshot (handy for curl/testing). The dashboard itself uses /viz/stream."""
    return _collect_viz_status()


@app.get("/viz/stream")
async def viz_stream():
    """
    SSE push feed for the live dashboard — server sends a fresh snapshot every
    50ms over ONE persistent connection, instead of the client re-fetching
    /viz/status on a timer. Lower latency, no repeated connection overhead.
    """
    async def generate():
        while True:
            yield f"data: {json.dumps(_collect_viz_status())}\n\n"
            await asyncio.sleep(0.05)

    return StreamingResponse(generate(), media_type="text/event-stream")


@app.get("/viz/bench")
async def viz_bench(request: Request, endpoint: str, n: int = 10):
    """
    Server-side burst runner: the SERVER fires N concurrent requests to itself
    (via httpx, unlimited connections), instead of the browser doing it with
    `fetch()` — browsers cap concurrent connections per origin (commonly ~6),
    which throttles a burst test long before the server's own threadpool does.
    This endpoint sidesteps that entirely: the button click is one request,
    the actual burst happens server-side.
    """
    n = max(1, min(500, n))
    if not endpoint.startswith("/"):
        return {"error": "endpoint must start with '/'"}

    url = str(request.base_url).rstrip("/") + endpoint
    limits = httpx.Limits(max_connections=None, max_keepalive_connections=None)

    async def one(client: httpx.AsyncClient) -> float:
        t0 = time.perf_counter()
        try:
            await client.get(url, timeout=120)
        except httpx.HTTPError:
            pass
        return time.perf_counter() - t0

    async with httpx.AsyncClient(limits=limits) as client:
        t_start = time.perf_counter()
        times = await asyncio.gather(*(one(client) for _ in range(n)))
        total = time.perf_counter() - t_start

    times_sorted = sorted(times)
    return {
        "endpoint": endpoint,
        "n": n,
        "total_seconds": total,
        "min": times_sorted[0],
        "median": times_sorted[len(times_sorted) // 2],
        "avg": sum(times) / len(times),
        "max": times_sorted[-1],
    }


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
