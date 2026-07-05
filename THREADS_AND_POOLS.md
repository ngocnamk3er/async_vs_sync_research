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

## Tổng kết 1 câu

**FastAPI và uvicorn không quản lý thread — chúng chỉ là 2 lớp "khách hàng" gọi lại các cơ chế đã có sẵn từ `anyio`(threadpool 40, để portable qua asyncio/trio) và thư viện chuẩn `asyncio`/`concurrent.futures` (event loop + threadpool 20).**
