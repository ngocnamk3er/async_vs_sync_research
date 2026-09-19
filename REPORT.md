# Async vs Sync Research — Báo cáo tổng hợp

Môi trường test: máy local, 16 core, `uvicorn app:app --port 8001`, threadpool mặc định của Starlette/anyio = 40 thread, threadpool mặc định của `asyncio.run_in_executor(None, ...)` = 20 thread (`min(32, cpu_count+4)`).

---

## 1. I/O-bound: `/sync` vs `/async`

Endpoint mô phỏng gọi I/O (DB, API ngoài...) bằng `time.sleep(2)` (sync) hoặc `await asyncio.sleep(2)` (async).

### 1.1. Concurrency tối đa đo được (bắn 50 request đồng thời thật, dùng endpoint `/tracked`)

| Endpoint | Concurrency đạt được |
|---|---|
| `/sync` | tối đa **40** (giới hạn threadpool Starlette) — 10 request phải xếp hàng |
| `/async` | **50/50** — không giới hạn, chạy hết trong event loop |

### 1.2. Tổng thời gian hoàn thành 50 request bắn đồng thời

| Endpoint | Tổng thời gian | Latency avg | Latency max |
|---|---|---|---|
| `/sync` | **~4.02s** | 2.41s | 3.997s |
| `/async` | **~2.03s** | 2.00s | 2.003s |

**Kết luận:** vượt ngưỡng 40 request đồng thời, `sync` luôn chậm hơn `async` vì phải xếp hàng chờ thread rảnh trong threadpool. `async` mở rộng gần tuyến tính cho tới khi CPU/mạng thực sự là nút thắt.

> Lưu ý: dùng Locust để đo bị nhiễu vì bản thân Locust là CPU-bound single-process trên máy này (cảnh báo "CPU usage was too high"). Số liệu tin cậy hơn lấy từ burst `curl` thật + endpoint `/tracked` đếm concurrency.

### 1.3. I/O thật thay vì `time.sleep`: `/sync/real-io`

`/sync` mô phỏng I/O bằng `time.sleep(2)`. Để chắc kết quả không phải do `sleep` "đặc biệt", đã thêm `/sync/real-io`: endpoint `def` gọi `httpx.get()` **sync qua socket thật** tới `/async` của chính server (upstream trả lời sau 2s).

```python
@app.get("/sync/real-io")
def sync_real_io(request: Request):
    url = str(request.base_url).rstrip("/") + "/async"
    resp = httpx.get(url, timeout=30)
    return {"message": "sync real-io done", "upstream": resp.json()}
```

Đo bằng `/viz/bench` (server tự bắn N request đồng thời):

| Số request đồng thời | Tổng thời gian |
|---|---|
| 1 | 2.01s |
| 10 | 2.03s |
| 40 | 2.10s |
| 50 | **4.13s** (avg 2.50s, max 4.11s) |

**Vì sao 1 request và 10 request đều ~2s (không cộng dồn):** mỗi request chạy trên 1 thread riêng của threadpool anyio, và lúc chờ socket thì thread đó **nhả GIL** — 10 thread cùng chờ chồng lên nhau thoải mái. Thời gian chỉ tăng khi có thứ bắt request xếp hàng: ở đây là giới hạn 40 thread, nên với n=50, 40 request đầu xong ở ~2s, 10 request còn lại chờ thread rảnh và xong ở ~4s. Kết quả khớp bảng 1.2 (`/sync` cũng ~4.0s cho 50 request) → `time.sleep` và I/O socket thật cho cùng một hành vi.

Hai điểm khác `/sync` khi dùng endpoint này:
- Mỗi request kéo theo 1 request `/async` chạy trên event loop, nên `in_flight` trên dashboard `/viz` gấp đôi.
- Upstream chạy trên event loop, nên nếu loop bị đóng băng (ví dụ đang bắn `/cpu/async-blocking`) thì `/sync/real-io` cũng kẹt theo — `/sync` thường thì không.

### 1.4. Sync I/O trong `async def`: GIL được nhả, nhưng event loop vẫn bị chặn

Hai khái niệm hay bị nhầm với nhau:

| | `async def` gọi I/O sync (`time.sleep`, `requests.get`, sync DB driver...) |
|---|---|
| **GIL** | **Có nhả** khi chờ OS — thread khác (worker của `def`, executor) vẫn chạy Python bình thường |
| **Event loop** | **Bị chặn** — loop chỉ có 1 thread, thread đó đang kẹt trong lời gọi sync và không có `await` để quay về loop chuyển sang request khác |

Nhả GIL chỉ giúp thread **khác** chạy; nó không giúp chính thread event loop làm việc khác vì thread đó đang bận chờ. Nguyên nhân là **thiếu điểm `await`**, không phải GIL. Bằng chứng đã đo trong repo: mục 3.4 — numpy nhả GIL thật nhưng `/cpu-np/async-blocking` vẫn tuần tự 100% và chặn `/async` từ 2s lên 4s.

Đối chiếu: cùng lời gọi blocking đó đặt trong `def` (`/sync`, `/sync/real-io`) thì thread bị chặn là thread của threadpool, không phải thread event loop → loop vẫn rảnh. Khi bắt buộc gọi I/O sync từ `async def`, dùng `await asyncio.to_thread(...)` / `run_in_executor`, hoặc tốt hơn là thư viện async (`httpx.AsyncClient`, `asyncpg`...).

> Lưu ý: mục 1.4 là suy ra từ cơ chế + bằng chứng mục 3.4. Chưa có endpoint riêng `async def` + `time.sleep` để đo trực tiếp.

---

## 2. CPU-bound (vòng lặp Python thuần): `/cpu/sync` vs `/cpu/async-blocking` vs `/cpu/async-offload`

Endpoint mô phỏng tính toán nặng bằng vòng lặp Python thuần (`for i in range(55_000_000): total += i*i`), calibrate ~2s/request trên máy này.

### 2.1. Một request đơn lẻ (baseline)
Cả 3 pattern đều ~2.0s khi chạy một mình — không có gì bất thường khi không có tải đồng thời.

### 2.2. Burst 8 request song song

| Pattern | Cách viết | Tổng thời gian (8 request) | Chặn request async khác? |
|---|---|---|---|
| `/cpu/sync` | `def`, chạy trong threadpool | ~18.0s | Không (event loop rảnh) |
| `/cpu/async-blocking` (**anti-pattern**) | `async def` chạy CPU work trực tiếp | ~15.6s, latency tăng đều 2s→4s→...→16s (tuần tự 100%) | **CÓ — chặn toàn bộ event loop** |
| `/cpu/async-offload` (**đúng cách**) | `async def` + `await loop.run_in_executor(None, fn)` | ~18.0s | Không |

### 2.3. Mức độ chặn request I/O khác (`/async`, bình thường 2.0s) khi có 1 request nền

| Request nền | `/async` xen vào mất |
|---|---|
| `/async` (I/O-bound bình thường) | 2.00s (không ảnh hưởng — baseline) |
| `/cpu/async-blocking` | **3.85s** (+1.85s) |
| `/cpu/async-offload` | 2.02s (không ảnh hưởng) |

Nếu tăng lên 8 request nền cùng lúc: `/cpu/sync` → `/async` vẫn chỉ 2.01s; `/cpu/async-blocking` → `/async` bị delay tới **16.96s** (phải chờ hết cả 8 request CPU-bound xong).

### 2.4. Vì sao 8 request CPU-bound mất ~18s thay vì ~2s? (bằng chứng đo `pidstat -t`)

```
Tổng %CPU của cả server trong lúc burst 8x /cpu/sync:  102% (~1 core, dù có 8 thread / 16 core)
```

**Nguyên nhân — GIL (Global Interpreter Lock):** CPython dùng reference counting để quản lý bộ nhớ, không an toàn nếu nhiều thread cùng sửa refcount một lúc → chỉ 1 thread được thực thi bytecode Python tại 1 thời điểm, bất kể số core.

- **I/O-bound** (`sleep`, network, disk): code C **chủ động nhả GIL** trước khi gọi OS, vì lúc chờ không đụng object Python nào → nhiều thread sleep chồng lên nhau thoải mái.
- **Vòng lặp Python thuần** (`total += i*i`): mọi bước đều đụng object Python → không có chỗ nhả GIL tự nguyện, chỉ bị ép nhường lượt định kỳ (~5ms) → nhiều thread vẫn phải xếp hàng thực thi, tổng thời gian cộng dồn gần như tuần tự (8×2s + hao phí chuyển lượt GIL ≈ 18s).

### 2.5. `run_in_executor` là gì

```python
loop = asyncio.get_event_loop()
await loop.run_in_executor(None, cpu_bound_work)
```
Đẩy hàm sang chạy ở **thread pool khác** (mặc định của asyncio, 20 thread trên máy này — **tách biệt** với threadpool 40 thread của Starlette dùng cho `def`). `await` trả quyền điều khiển về event loop trong lúc chờ, nên event loop vẫn rảnh phục vụ request khác. Đây là cách bắt buộc phải dùng khi cần gọi code blocking/CPU nặng từ trong `async def`. Vẫn dính GIL (không tăng tốc bằng nhiều core) — muốn tận dụng nhiều core thật phải dùng `ProcessPoolExecutor` thay vì `ThreadPoolExecutor` mặc định.

---

## 3. CPU-bound bằng numpy (matmul, BLAS): cùng 3 pattern

Endpoint dùng `np.dot()` trên ma trận 4000×4000, ép BLAS chạy 1 thread nội bộ (`OPENBLAS_NUM_THREADS=1` v.v.) để cô lập đúng hiệu ứng nhả GIL của numpy, calibrate ~2.2s/request.

### 3.1. Một request đơn lẻ (baseline)
Cả 3 pattern đều ~2.2s — giống hệt phần trên.

### 3.2. Burst 8 request song song — khác biệt rõ rệt so với Python thuần

| Pattern | Tổng thời gian (8 request) | So với bản Python thuần (18s) |
|---|---|---|
| `/cpu-np/sync` | **5.44s** | Nhanh gấp ~3.3 lần |
| `/cpu-np/async-blocking` | **18.7s** (staircase 2.3→4.6→...→18.7, tuần tự 100%) | Không đổi |
| `/cpu-np/async-offload` | **5.04s** | Nhanh gấp ~3.6 lần |

**Bằng chứng CPU thực dùng** (`pidstat -t` trong lúc burst `/cpu-np/sync`): **643% CPU** (~6.4 core hoạt động cùng lúc) — so với chỉ 102% ở bản Python thuần.

### 3.3. Có chặn request I/O khác không?

| Request nền | `/async` xen vào mất |
|---|---|
| 8× `/cpu-np/sync` | 2.00s (không ảnh hưởng) |
| 1× `/cpu-np/async-blocking` | **4.01s** (vẫn bị chặn y hệt bản Python thuần) |
| 1× `/cpu-np/async-offload` | 2.00s (không ảnh hưởng) |

### 3.4. Vì sao numpy nhanh hơn ở `sync`/`offload` nhưng KHÔNG cứu được `async-blocking`?

- `np.dot()` là code C (BLAS) — **chủ động nhả GIL thật** trong lúc tính (giống cơ chế I/O), không phải kiểu bị ép nhường lượt.
- `/cpu-np/sync` và `/cpu-np/async-offload`: mỗi request chạy trên **1 OS thread riêng**. Thread A nhả GIL lúc gọi `np.dot()` → thread B rảnh tay cầm GIL, cả hai cùng tính C song song trên nhiều core → **speedup thật**.
- `/cpu-np/async-blocking`: chỉ có **1 thread duy nhất** (thread event loop) xử lý mọi request. Nhả GIL vô nghĩa vì không có thread thứ 2 nào chờ dùng nó. Quan trọng hơn: `np.dot()` là lời gọi đồng bộ, không có `await` → **event loop không thể chuyển sang request khác** dù GIL có rảnh hay không → vẫn serialize y hệt bản Python thuần.

---

## 3.5. `ProcessPoolExecutor` vs `ThreadPoolExecutor` cho CPU-bound thuần Python — kiểm chứng thực nghiệm

Mục 4.6 (bản trước) đề xuất `ProcessPoolExecutor` là giải pháp cho CPU-bound bị GIL chặn, nhưng chưa test thật. Đã thêm endpoint `/cpu/async-offload-process` (dùng `ProcessPoolExecutor(max_workers=8)` riêng, độc lập với `_default_executor` dùng cho `/cpu/async-offload`) để đối chiếu trực tiếp.

```python
_process_executor = concurrent.futures.ProcessPoolExecutor(max_workers=8)

@app.get("/cpu/async-offload-process")
async def cpu_async_offload_process():
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_process_executor, cpu_bound_work)
    return {"message": "cpu async-offload-process done"}
```

### Burst 8 request đồng thời — cùng 1 tác vụ CPU-bound (`cpu_bound_work`, vòng lặp Python thuần)

| | `ThreadPoolExecutor` (`/cpu/async-offload`) | `ProcessPoolExecutor` (`/cpu/async-offload-process`) |
|---|---|---|
| Tổng thời gian (8 request) | **17.6s** | **2.9s** — nhanh gấp **~6 lần** |
| Tổng %CPU thực đo (`top`/`pidstat`) | **~105%** (≈1 core) | **~738%** (≈7.4 core — 8 process con, mỗi process ~92.3% CPU riêng biệt) |

Bằng chứng `top` trong lúc burst `ProcessPoolExecutor`:
```
PID       PPID     %CPU  COMMAND
1214199   1214036  92.3  uvicorn   (process con #1)
1214200   1214036  92.3  uvicorn   (process con #2)
...                                (8 process con, mỗi cái 1 core riêng)
```

### Vì sao chênh lệch lớn vậy — tổng kết gốc rễ GIL

- `ThreadPoolExecutor`: 8 thread **cùng 1 process**, chia sẻ **1 GIL duy nhất** → phải thay phiên nhau thực thi bytecode, tổng thời gian cộng dồn gần như tuần tự (~8×2s + hao phí chuyển GIL ≈ 17.6s).
- `ProcessPoolExecutor`: 8 process **hoàn toàn độc lập, mỗi process có GIL riêng** → không tranh chấp nhau, chạy thật song song trên 8 core vật lý → thời gian rút ngắn gần đúng theo tỷ lệ số core dùng được (8×2s / 8 core ≈ 2.9s).

### Đánh đổi khi dùng `ProcessPoolExecutor`

| | Chi phí |
|---|---|
| RAM | Mỗi process con là 1 tiến trình Python đầy đủ (~46MB RSS/process trong test này) — tốn hơn nhiều so với thread (chỉ vài trăm KB/thread) |
| Serialize dữ liệu | Tham số + kết quả phải pickle được (gửi qua IPC) — không dùng được closure/object phức tạp tuỳ tiện |
| Không chia sẻ bộ nhớ | Biến global (như `_executor_running` dùng để đếm cho dashboard `/viz`) **không đồng bộ được** giữa process cha và process con — đây là lý do `/cpu/async-offload-process` không tích hợp vào dashboard thread-visualizer như 2 endpoint kia |

**Kết luận cuối cùng (thay thế mục 6 cũ):** `ProcessPoolExecutor` là giải pháp **duy nhất** giải quyết triệt để giới hạn GIL cho CPU-bound thuần Python — đã kiểm chứng bằng số liệu thật (nhanh gấp 6 lần, dùng thật 7-8 core), không còn là suy luận lý thuyết. Đánh đổi là chi phí RAM/IPC cao hơn threadpool, nên chỉ nên dùng cho tác vụ CPU-bound thực sự nặng, không dùng tràn lan cho mọi loại code sync.

---

## 4. Kết luận & khuyến nghị

1. **I/O-bound:** luôn ưu tiên `async def` + thư viện async (httpx, asyncpg...). `sync def` chỉ chịu tải tốt trong giới hạn threadpool (mặc định 40 trên Starlette).
2. **CPU-bound:** tuyệt đối không chạy code CPU nặng trực tiếp trong `async def` mà không `await`/offload — nó sẽ **đóng băng toàn bộ server**, ảnh hưởng cả những request không liên quan.
3. Nếu bắt buộc phải gọi code CPU-bound/blocking từ `async def`, dùng `run_in_executor` (hoặc `anyio.to_thread.run_sync`) để offload sang thread khác, giữ event loop rảnh.
4. **GIL chỉ được nhả thật khi có I/O hoặc code C (numpy, BLAS...) chủ động nhả** — vòng lặp Python thuần không tận dụng được nhiều core dù chạy trên nhiều thread.
5. **numpy/BLAS giúp threadpool đạt speedup đa nhân thật** (vì nhả GIL đúng cách) — nhưng **không giải quyết được** vấn đề của anti-pattern `async-blocking`, vì gốc rễ của anti-pattern là thiếu điểm `await` để nhường event loop, không phải do GIL.
6. Muốn CPU-bound thuần Python (không nhả GIL) tận dụng nhiều core thật, phải dùng **`ProcessPoolExecutor`** (đa tiến trình, mỗi tiến trình có GIL riêng) thay vì `ThreadPoolExecutor` — **đã kiểm chứng thực nghiệm ở mục 3.5**: nhanh gấp ~6 lần, dùng thật ~7-8 core thay vì ~1 core.

---

## 5. Kiến trúc stack ASGI & mô hình triển khai (WSGI vs ASGI, process vs thread)

### 5.1. FastAPI thực chất không tự quản lý concurrency — mọi thứ đến từ 3 lớp bên dưới

Xác nhận trực tiếp qua source code cài đặt trong `.venv` (không phải suy đoán):

```
┌─────────────────────────────────────────────────┐
│ FastAPI        → validate input/output, docs...  │  (không có logic concurrency riêng)
├─────────────────────────────────────────────────┤
│ Starlette      → routing, request/response       │  (gọi anyio khi thấy endpoint là `def`)
├─────────────────────────────────────────────────┤
│ anyio          → 40-thread pool (CapacityLimiter) │  ← "40 thread" nằm ở ĐÂY
├─────────────────────────────────────────────────┤
│ asyncio        → event loop (1 thread duy nhất)   │  ← "1 thread quản lý event loop" nằm ở ĐÂY
│ (thư viện chuẩn của Python, không phải bên thứ 3) │
├─────────────────────────────────────────────────┤
│ uvicorn        → ASGI server, KHỞI ĐỘNG & CHẠY    │  (nhận request từ mạng, đẩy vào asyncio loop)
│                  event loop đó, accept connection │
└─────────────────────────────────────────────────┘
```

**Bằng chứng cụ thể (đã kiểm tra trực tiếp trong package cài đặt):**

- `anyio/_backends/_asyncio.py:3038` — hardcode `CapacityLimiter(40)`:
  ```python
  @classmethod
  def current_default_thread_limiter(cls) -> CapacityLimiter:
      try:
          return _default_thread_limiter.get()
      except LookupError:
          limiter = CapacityLimiter(40)   # ← số 40 nằm ở đây, không phải Starlette hay FastAPI tự định nghĩa
          _default_thread_limiter.set(limiter)
          return limiter
  ```
- `fastapi` package metadata: `Requires: pydantic, starlette` — không tự có engine xử lý request nào.
- `starlette` package metadata: `Requires: anyio` — mọi hành vi threadpool cho endpoint `def` (qua `run_in_threadpool`) đều là **anyio** thực thi, Starlette chỉ gọi tới.
- `asyncio` là **thư viện chuẩn của Python**, không phải dependency ngoài — bất kỳ chương trình Python nào dùng `asyncio.run(...)` (kể cả không liên quan gì web) đều chạy theo đúng mô hình 1-thread-event-loop này.
- `uvicorn` chỉ đóng vai trò **khởi động & vận hành** event loop đó — nghe socket, accept connection, đẩy request vào ASGI app (Starlette/FastAPI).

**Hệ quả quan trọng:** vì FastAPI không viết ra bất kỳ cơ chế concurrency nào, **mọi con số đo được trong nghiên cứu này (threadpool 40, hành vi 1 event loop, giới hạn CapacityLimiter...) áp dụng cho BẤT KỲ framework ASGI nào dùng chung anyio + uvicorn** — không riêng FastAPI (ví dụ: Starlette trần, Litestar).

### 5.2. FastAPI/uvicorn mặc định chỉ chạy **1 tiến trình**

Xác nhận qua `uvicorn --help`:
```
--workers INTEGER   Number of worker processes. Defaults to the
                     $WEB_CONCURRENCY environment variable if available, or 1.
```
→ Toàn bộ số liệu ở mục 1-4 của báo cáo này (threadpool 40, GIL, `pidstat` %CPU...) đều đo trên **đúng 1 process** (mặc định). Muốn chạy đa tiến trình:
```bash
uvicorn app:app --workers 4
# hoặc dùng Gunicorn làm process manager:
gunicorn app:app -k uvicorn.workers.UvicornWorker --workers 4
```

**Kiểm tra source `uvicorn/supervisors/multiprocess.py` và `_subprocess.py`:** khi dùng `--workers N`, uvicorn **bind socket đúng 1 lần ở process cha**, sau đó fork N process con **cùng gọi `accept()` trên chung 1 socket đó** — KHÔNG dùng `SO_REUSEPORT`. Điều này giải thích thực nghiệm ở mục 5.4 bên dưới: việc phân phối connection giữa các process phụ thuộc vào lịch trình của kernel (ai gọi `accept()` được đánh thức trước), không đảm bảo chia đều tuyệt đối khi có burst nhiều connection cùng lúc.

**Hệ quả với biến global trong code:** mỗi process có bộ nhớ **hoàn toàn riêng biệt**. Biến `_active` dict trong `app.py` (dùng cho endpoint `/stats`) chỉ đúng khi chạy **1 process** — nếu bật `--workers > 1`, mỗi request có thể rơi vào process khác nhau, `/stats` sẽ chỉ đếm được request của process xử lý nó, **không phản ánh đúng tổng toàn hệ thống**. Muốn đếm đúng khi multi-process, phải dùng bộ đếm dùng chung ngoài process (Redis, DB...).

### 5.3. So sánh 3 mô hình triển khai — WSGI (Django cổ điển) vs ASGI (FastAPI) vs lai (Django ASGI qua Gunicorn)

| Model | Concurrency limit | CPU-bound có tận dụng đa nhân? | Phù hợp cho |
|---|---|---|---|
| **Django + Gunicorn sync workers** | = số worker process (thường `2×core + 1`) | **Có** (mỗi process 1 GIL riêng) | Workload đồng đều, không cần giữ nhiều connection lâu |
| **FastAPI + uvicorn** (asyncio, 1 process) | Event loop: rất cao (giới hạn bởi RAM); threadpool sync: 40 | **Không** (mọi thread chung 1 GIL trong cùng process) | I/O-bound, cần giữ nhiều connection lâu (SSE, WebSocket) |
| **Gunicorn + UvicornWorker** (Django ASGI hoặc FastAPI đa-process) | Kết hợp cả 2: N process × (1 event loop + 1 threadpool riêng mỗi process) | **Có** (giữa các process, nhờ GIL riêng mỗi process), **Không** (trong cùng 1 process, vẫn chung GIL) | Cần cả throughput cao lẫn khả năng giữ nhiều connection |

**Giải thích từng dòng:**

- **Django + Gunicorn (WSGI, sync worker mặc định):** không có event loop, không có threadpool nội bộ (trừ khi đổi `--worker-class gthread`). Mỗi worker là **1 OS process riêng, xử lý đúng 1 request tại 1 thời điểm, block hoàn toàn**. Vì mỗi process có GIL độc lập, N worker chạy CPU-bound sẽ dùng thật N core (không bị nghẽn GIL như thread trong cùng process). Đánh đổi: tốn RAM hơn (mỗi process load riêng toàn bộ ứng dụng), và concurrency bị giới hạn cứng bằng đúng số worker — không thể giữ hàng trăm connection đồng thời như async.
- **FastAPI + uvicorn (ASGI, 1 process):** đúng mô hình đã đo suốt báo cáo này — 1 event loop chịu được rất nhiều connection đồng thời (giới hạn bởi RAM, không phải số thread), threadpool 40 dành riêng cho endpoint `def`. CPU-bound thuần Python **không** tận dụng được nhiều core (đã chứng minh bằng `pidstat`: 8 thread chỉ dùng ~102% CPU).
- **Gunicorn + UvicornWorker:** kết hợp — Gunicorn làm process manager fork N process, **mỗi process lại tự chạy 1 event loop uvicorn + 1 threadpool anyio riêng bên trong**. Scale ngang tốt (nhiều core, nhiều connection), nhưng vẫn giữ nguyên giới hạn GIL **trong phạm vi 1 process** — muốn CPU-bound tận dụng đa nhân phải dựa vào việc có N process, không phải nhờ event loop hay threadpool.

### 5.4. Thực nghiệm: chạy FastAPI với 2 worker process, test 81 request `/sync` đồng thời

Restart server bằng `uvicorn app:app --port 8001 --workers 2` (2 process, mỗi process 1 threadpool 40 thread riêng → tổng lý thuyết 80 "chỗ").

Bắn 81 request đồng thời tới `/sync` (mỗi request giữ thread ~2s):

| Kết quả | Số lượng |
|---|---|
| Xong ở ~2.0s (được cấp thread ngay) | 78 request |
| Xong ở ~3.98s (phải xếp hàng thêm 1 chu kỳ) | 3 request |
| **Tổng thời gian** | **~4.02s** |

**Điều bất ngờ:** lý thuyết dư đúng 1 request (81 − 80 = 1) nên chỉ 1 request phải chờ, nhưng thực tế **3 request** bị chờ. Nguyên nhân: 2 process không nhận connection đều nhau tuyệt đối (ví dụ process A nhận ~43, process B nhận ~38) — vì cơ chế accept() dùng chung 1 socket (mục 5.2), threadpool của 2 process **hoàn toàn độc lập, không "mượn" chỗ trống của nhau được**. Process A đầy (43 > 40 chỗ) vẫn phải chờ dù process B còn dư rất nhiều thread rảnh.

### 5.5. Cách phân bố đều hơn giữa các worker process

| Cách | Cơ chế | Ưu điểm | Nhược điểm |
|---|---|---|---|
| **Reverse proxy** (Nginx/HAProxy) đứng trước N process, mỗi process 1 port riêng | Proxy chủ động dùng thuật toán `least_conn`/`round-robin` để chọn backend | Kiểm soát được chính xác thuật toán chia tải | Thêm 1 lớp hạ tầng, thêm độ trễ nhỏ |
| **`SO_REUSEPORT`**: chạy N process độc lập, mỗi process tự bind cùng port | Kernel hash theo 4-tuple (IP/port nguồn-đích) để chọn process | Không cần proxy, đơn giản hơn | Với traffic từ cùng 1 client (4-tuple ít đa dạng), vẫn có thể lệch |
| Chấp nhận (traffic thực tế theo thời gian) | Không cần làm gì | Với traffic rải đều theo thời gian (không phải burst), phân phối tự hội tụ về đều | Không kiểm soát được worst-case burst |
| **Tăng `total_tokens` của 1 CapacityLimiter trong 1 process** thay vì tăng số process | 1 pool dùng chung, không có ranh giới process | Không bao giờ bị lệch phân phối vì chỉ có 1 pool duy nhất | Không tận dụng được nhiều core cho CPU-bound (vẫn chung 1 GIL) |

**Kết luận mục 5:** FastAPI/Starlette/anyio/asyncio/uvicorn là 4 lớp tách bạch, mỗi lớp chịu trách nhiệm 1 phần cụ thể (routing, threadpool, event loop, network I/O) — hiểu rõ ranh giới này giúp biết chính xác nên chỉnh gì (tăng `CapacityLimiter`, tăng `--workers`, hay đổi hẳn sang mô hình process như Gunicorn) khi gặp vấn đề nghẽn concurrency, thay vì đoán mò.

---

## Phụ lục: endpoint đã thêm vào `app.py`

| Endpoint | Ý nghĩa |
|---|---|
| `/sync`, `/async` | I/O-bound cơ bản |
| `/sync/real-io` | `def` + I/O mạng thật (httpx sync gọi `/async`, 2s) — xem mục 1.3 |
| `/sync/tracked`, `/async/tracked`, `/stats` | Đo concurrency thực tế đang chạy |
| `/sse/async`, `/sse/sync-collect`, `/sse/sync-true` | 3 kiểu SSE streaming |
| `/cpu/sync`, `/cpu/async-blocking`, `/cpu/async-offload` | CPU-bound bằng vòng lặp Python thuần |
| `/cpu-np/sync`, `/cpu-np/async-blocking`, `/cpu-np/async-offload` | CPU-bound bằng numpy (BLAS, nhả GIL thật) |
