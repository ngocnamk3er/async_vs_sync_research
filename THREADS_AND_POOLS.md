# Ai thực sự quản lý thread trong FastAPI? — Báo cáo riêng

Báo cáo này trả lời 1 câu hỏi cụ thể: trong 1 app FastAPI, **thread và event loop thực chất do ai viết ra và quản lý** — FastAPI? uvicorn? hay ai khác? Tất cả kết luận dưới đây đều được xác nhận trực tiếp bằng cách đọc source code cài đặt thật (không suy đoán).

---

## 1. Bảng tổng hợp: mỗi cơ chế thuộc về ai

| Cơ chế | Ai viết ra nó | FastAPI/uvicorn có liên quan gì không? |
|---|---|---|
| Threadpool 40 thread (cho endpoint `def`) — `WorkerThread`, `CapacityLimiter`, tự huỷ sau 10s idle | **`anyio`** (thư viện độc lập, không phải của FastAPI hay uvicorn) | Starlette chỉ **gọi tới** `anyio.to_thread.run_sync(...)`, không tự viết logic thread |
| Threadpool 20 thread (`run_in_executor`) — `ThreadPoolExecutor`, non-daemon, `_python_exit` hook | **Thư viện chuẩn Python** (`concurrent.futures` + `asyncio`) | Không liên quan gì đến FastAPI/uvicorn — bất kỳ chương trình Python nào dùng `asyncio` cũng có y hệt |
| Event loop (main thread) | **`asyncio`** (thư viện chuẩn Python) | uvicorn chỉ gọi `asyncio.run(...)`/dùng `uvloop`, không tự viết event loop |

**Kết luận cốt lõi:** FastAPI không viết ra bất kỳ cơ chế concurrency nào. uvicorn cũng vậy — nó chỉ *chạy* event loop có sẵn của asyncio, không tự tạo ra khái niệm event loop. Toàn bộ phần "nặng" (thread, giới hạn concurrency, event loop) đều là của các thư viện nằm *dưới* FastAPI, mà FastAPI/Starlette chỉ *gọi lại*.

---

## 2. Sơ đồ đầy đủ 5 lớp

```
FastAPI     → validate input/output, docs, dependency injection...
                (không có logic concurrency riêng)
    │ gọi
    ▼
Starlette   → routing, request/response, middleware
                (gọi anyio khi thấy endpoint là `def`)
    │ gọi
    ▼
anyio       → lớp trừu tượng ĐỨNG TRÊN asyncio/trio — KHÔNG thay thế asyncio
                → viết ra: WorkerThread, CapacityLimiter(40), idle timeout 10s
    │ chạy trên
    ▼
asyncio     → event loop thật (main thread), ThreadPoolExecutor mặc định (20 thread)
(thư viện chuẩn Python — không phải bên thứ 3)
    │ được điều khiển bởi
    ▼
uvicorn     → ASGI server: gọi asyncio.run()/uvloop, nghe socket, accept connection,
                đẩy request vào Starlette qua giao thức ASGI
                (không tự viết event loop, không tự viết threadpool)
```

---

## 3. Vì sao có ĐÚNG 2 threadpool khác nhau, không phải 1

| | Threadpool 40 (anyio) | Threadpool 20 (asyncio) |
|---|---|---|
| Ai gọi nó | Starlette **tự động** gọi khi thấy `def` endpoint | Code ứng dụng **tự tay gọi** (`run_in_executor`, `asyncio.to_thread`) |
| Cơ chế giới hạn | `CapacityLimiter(40)` — **do anyio tự thiết kế**, hardcode 40 | `ThreadPoolExecutor` mặc định của Python, `max_workers = min(32, cpu_count+4)` |
| Tự huỷ thread nhàn rỗi | Có — sau 10s idle (`WorkerThread.MAX_IDLE_TIME = 10`) | Không — thread sống tới khi executor bị shutdown |
| Có tách biệt với nhau không | **Có** — 2 pool độc lập hoàn toàn, không chia sẻ thread |

Đây là 2 con đường **độc lập**, không phải 1 cái thay thế cái kia:
- Starlette dùng **anyio** để tự động offload `def` endpoint.
- Nếu code của bạn tự viết `async def` và tự gọi `run_in_executor`, bạn đang dùng **thư viện chuẩn asyncio**, không đụng gì đến anyio.

---

## 4. Vì sao Starlette không gọi thẳng `asyncio.to_thread()` (thư viện chuẩn)?

Xác nhận qua source: `starlette/testclient.py` có tham số `backend: Literal["asyncio", "trio"]`, và `anyio` có đúng 2 thư mục backend (`_backends/_asyncio.py`, `_backends/_trio.py`).

**Lý do 1 — Starlette phải chạy được trên cả `asyncio` lẫn `trio`:**
`trio` là 1 thư viện async khác của Python, có event loop và mô hình threading hoàn toàn riêng, không tương thích với API của `asyncio`. Nếu Starlette gọi thẳng `asyncio.to_thread(...)`, code sẽ **không hoạt động** khi app chạy trên server dùng `trio` (ví dụ Hypercorn + trio). Gọi qua `anyio.to_thread.run_sync(...)` giúp Starlette viết code 1 lần, chạy đúng trên cả 2 backend — anyio tự phát hiện đang chạy trên asyncio hay trio rồi dùng đúng cơ chế threading của backend đó.

**Lý do 2 — anyio có tính năng thư viện chuẩn không có:**
`asyncio.to_thread()` không có giới hạn concurrency riêng (chỉ bị giới hạn bởi `max_workers` của executor dùng chung). `anyio` tự thiết kế thêm `CapacityLimiter` — 1 cơ chế giới hạn số lượng **tách biệt, tự cấu hình được** (`limiter.total_tokens = 100` để đổi), độc lập với executor khác trong app.

---

## 5. Event loop = main thread — đã xác nhận bằng code chạy thật

```python
import threading, asyncio

async def check():
    print(threading.current_thread() is threading.main_thread())

asyncio.run(check())
# → True
```

Vì `uvicorn app:app` (không `--workers`) chạy `asyncio.run(...)` **ngay trên thread gọi nó** (không spawn thread riêng cho event loop), nên: **event loop chính là main thread của process**, tên Python là `MainThread`. Đây là thread **duy nhất** trong cả app — không có "thread event loop" nào tách biệt khỏi main thread.

---

## 6. Thread phụ (worker thread) KHÔNG có event loop riêng

Xác nhận bằng test thực tế:
```python
def check_in_thread():
    import asyncio
    asyncio.get_event_loop()  # → RuntimeError: There is no current event loop in thread '...'

with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
    ex.submit(check_in_thread).result()
```

Cả `anyio.WorkerThread` lẫn `ThreadPoolExecutor` worker đều chỉ làm 1 việc: **vòng lặp chờ lấy việc từ queue, rồi gọi hàm đồng bộ trực tiếp** — không hề tạo/chạy event loop nào:

```python
# anyio WorkerThread.run()
while True:
    item = self.queue.get()
    result = context.run(func, *args)   # gọi hàm SYNC trực tiếp, không await

# concurrent.futures._worker()
while True:
    work_item = work_queue.get()
    work_item.run()                     # gọi hàm SYNC trực tiếp, không await
```

→ Đây là lý do **không thể `await` bên trong 1 hàm `def` đang chạy trên thread phụ** — không có event loop nào ở đó để giao tiếp.

---

## 7. Quan hệ giữa main thread và thread phụ

| Giai đoạn | Ai phụ thuộc ai |
|---|---|
| **Tạo ra** | Thread phụ được main thread sinh ra (khi coroutine gọi `run_in_executor`/`to_thread.run_sync`) |
| **Đang chạy** | Độc lập hoàn toàn — main thread không chờ, không điều khiển từng bước; OS lập lịch thread phụ riêng |
| **Báo kết quả về** | Thread phụ **phải** dùng `loop.call_soon_threadsafe(...)` để an toàn "nhắn" kết quả về main thread — không được tự ý động vào event loop |
| **Lúc thoát chương trình** | Ngược lại — cả 2 loại thread phụ đều **non-daemon**; Python đợi (`t.join()`) chúng xong việc trước khi tiến trình thực sự thoát (`_python_exit` hook đăng ký qua `threading._register_atexit`) |

---

## 8. Công cụ đã xây để quan sát trực tiếp — `/viz` dashboard

Thay vì chỉ đọc lý thuyết, project này có sẵn dashboard real-time (`app.py` + `dashboard.html`, chạy `uvicorn app:app --port 8001` rồi mở `http://localhost:8001/viz`) hiển thị:

- Số request đang in-flight trên **main thread/event loop**.
- Từng thread thật trong **anyio pool** (40 chỗ) — busy/idle/chưa tạo, lấy trực tiếp từ `anyio._backends._asyncio._threadpool_workers`.
- Từng thread thật trong **asyncio executor pool** (20 chỗ) — running/queued/idle/chưa tạo.
- Control panel để tự bắn N request (qua `/viz/bench`, server tự bắn bằng `httpx` để né giới hạn 6-connection/origin của trình duyệt) và ô Probe để kiểm tra request khác có bị chặn không.

Đây là cách nhanh nhất để **thấy** mọi kết luận ở trên bằng mắt, thay vì chỉ tin vào số liệu đo qua `curl`.

---

## 9. So sánh với Django (ASGI, bản mới) — cùng nguyên tắc, khác thư viện thực thi

Đã cài trực tiếp Django 6.0.6 + `asgiref` để đọc source thật (không suy đoán), xác nhận Django **không giống 100%** FastAPI dù cùng ý tưởng.

### 9.1. Django cổ điển (WSGI) — hoàn toàn khác, không có gì trong bài này cả

Không event loop, không `anyio`/`asgiref`, không threadpool kiểu 40/20. Model thuần: Gunicorn fork N process, mỗi process xử lý **đúng 1 request tại 1 thời điểm, chạy tuần tự** — vì bản thân code vốn đã đồng bộ 100%, không cần offload gì.

### 9.2. Django ASGI (3.1+) — có event loop, nhưng dùng `asgiref`, không dùng `anyio`

```
Django      → view, ORM, middleware
    │ gọi
    ▼
asgiref     → sync_to_async / async_to_sync (KHÁC anyio, do team Django viết riêng)
    │ chạy trên
    ▼
asyncio     → event loop thật (main thread) — Django ASGI vẫn chạy trên chính asyncio giống FastAPI
    │ được điều khiển bởi
    ▼
uvicorn/daphne/hypercorn  → bất kỳ ASGI server nào, Django không kén như đôi khi tưởng
```

### 9.3. Cùng 1 nguyên tắc cốt lõi: chỉ tạo thread khi callback là SYNC

Xác nhận qua source — **cả 2 framework đều check `iscoroutinefunction`/`is_async_callable` trước khi quyết định có cần thread hay không**:

```python
# Starlette — routing.py
f = func if is_async_callable(func) else functools.partial(run_in_threadpool, func)

# Django — core/handlers/base.py (_get_response_async)
if not iscoroutinefunction(wrapped_callback):
    wrapped_callback = sync_to_async(wrapped_callback, thread_sensitive=True)
```

Nếu view/endpoint là `async def` → chạy thẳng trên event loop, **0 thread phụ**, ở cả 2 framework. Chỉ khi phát hiện là `def` (sync) mới cần "mượn" 1 thread — vì code sync bắt buộc phải chặn 1 thread nào đó, không thể chạy trên event loop mà không block nó.

### 9.4. Khác biệt thật sự: LẤY thread từ đâu

| | Starlette (`anyio`) | Django (`asgiref`) |
|---|---|---|
| Phạm vi pool | 1 pool **40 thread dùng chung cho TOÀN APP** | 1 thread **MỚI riêng cho MỖI request** |
| Cơ chế | `CapacityLimiter(40)` | `ThreadSensitiveContext()` — bọc quanh mỗi request trong `ASGIHandler.__call__`, cache 1 `ThreadPoolExecutor(max_workers=1)` theo từng context |
| Có giới hạn concurrency không | **Có** — request thứ 41 phải xếp hàng | **Không có** — không giới hạn số thread được tạo, mỗi request luôn có thread riêng ngay |
| Trong 1 request, nhiều lệnh sync có song song được không | Có thể (nếu tách nhiều task) | **Không** — cố tình serialize (`thread_sensitive=True` mặc định) để an toàn cho ORM/SQLite |
| Rủi ro | Request thứ 41+ phải chờ (tăng latency) | **Không giới hạn thread sinh ra** → tải cao có thể tạo hàng trăm/nghìn thread cùng lúc → tốn RAM, rủi ro sập máy thay vì "xếp hàng an toàn" |

Xác nhận `ThreadSensitiveContext` được tạo mới cho MỖI request (không phải 1 thread chung cho cả app):
```python
# django/core/handlers/asgi.py — ASGIHandler.__call__
async def __call__(self, scope, receive, send):
    async with ThreadSensitiveContext():      # context MỚI cho MỖI request
        await self.handle(scope, receive, send)
```

**Lý do Django chọn "1 thread/request" thay vì pool dùng chung:** comment trong chính source `asgiref/sync.py` giải thích — ORM Django (đặc biệt SQLite) **lịch sử không thread-safe** nếu bị gọi xen kẽ từ nhiều thread khác nhau trong cùng 1 chuỗi request logic. Nên `asgiref` chọn phương án an toàn: mọi lệnh sync trong 1 request đều dồn về đúng 1 thread, đổi lại **không có van an toàn** chống việc tạo quá nhiều thread khi tải cao (khác hẳn triết lý `CapacityLimiter(40)` của anyio — chấp nhận xếp hàng để đổi lấy an toàn tài nguyên).

### 9.5. "Async ORM" của Django (`aget`, `acreate`...) không phải async thật

```python
# django/db/models/query.py — Django 6.0.6
async def aget(self, *args, **kwargs):
    return await sync_to_async(self.get)(*args, **kwargs)      # chỉ là wrapper quanh hàm SYNC

async def acreate(self, **kwargs):
    return await sync_to_async(self.create)(**kwargs)           # y hệt
```
Các hàm `aget()`/`acreate()` (thêm từ Django 4.1+) **không gọi driver DB bất đồng bộ thật** — vẫn là `sync_to_async` bọc quanh hàm sync vốn có, tức là vẫn cần 1 thread phụ đứng sau (theo đúng cơ chế "1 thread/request" ở mục 9.4). Khác hẳn FastAPI dùng `asyncpg`/SQLAlchemy async engine — đó mới là I/O bất đồng bộ thật, không cần thread nào.

### 9.6. Event loop có còn cần thiết không, nếu dù gì cũng phải tạo thread cho code sync?

**Có, rất cần** — vì thread chỉ được tạo **khi callback là sync** (mục 9.3), không phải luôn luôn:

1. **Giữ nhiều connection đồng thời mà không tốn 1 thread/connection**: WebSocket, SSE, long-polling giữ connection mở hàng chục giây — nếu là WSGI cổ điển (không event loop), mỗi connection bắt buộc chiếm 1 thread/process suốt thời gian mở. Có event loop, connection đó chỉ là 1 coroutine `await`, gần như không tốn gì lúc rảnh.
2. **Middleware, routing chạy trên event loop, không cần thread** — chỉ phần thực thi view/ORM sync mới bị đẩy sang thread; phần "vỏ" xung quanh không tốn thread nào.
3. **View `async def` thật sự** (gọi `httpx.AsyncClient`, cache backend async...) chạy với **0 thread**, hưởng lợi y hệt FastAPI.

### 9.7. Tổng kết Django vs FastAPI

| | FastAPI/Starlette | Django ASGI |
|---|---|---|
| Có event loop (main thread) | Có | Có — giống nhau |
| Thư viện bridge sync↔async | `anyio` | `asgiref` (khác thư viện, viết riêng bởi team Django) |
| Chỉ tạo thread khi cần (callback sync) | Có | Có — **giống nhau về nguyên tắc** |
| Phạm vi thread pool | 1 pool 40, dùng chung, có giới hạn | 1 thread mới/request, không dùng chung, **không giới hạn** |
| ORM/DB "async" có async thật không | Có (nếu dùng `asyncpg`/SQLAlchemy async) | **Không** — `aget`/`acreate` vẫn là `sync_to_async` wrapper |

**Kết luận:** Django ASGI và FastAPI/Starlette giống nhau ở **nguyên tắc nền tảng** (chỉ dùng thread khi code là sync, event loop chạy trên main thread) nhưng **khác nhau ở cách quản lý pool** (dùng chung có giới hạn vs riêng từng request không giới hạn) và **khác nhau ở mức độ "async thật"** của ORM (Django ORM vẫn core sync bên dưới, FastAPI có thể dùng driver async thật).

---

## Tổng kết 1 câu

**FastAPI và uvicorn không quản lý thread — chúng chỉ là 2 lớp "khách hàng" gọi lại các cơ chế đã có sẵn từ `anyio`(threadpool 40, để portable qua asyncio/trio) và thư viện chuẩn `asyncio`/`concurrent.futures` (event loop + threadpool 20). Django ASGI đi theo đúng nguyên tắc "chỉ cần thread khi code sync" giống hệt, nhưng dùng thư viện riêng (`asgiref`) với chiến lược pool khác hẳn: 1 thread mới cho mỗi request, không giới hạn, thay vì 1 pool 40 dùng chung có giới hạn.**
