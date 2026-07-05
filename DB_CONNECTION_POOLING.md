# Database Connection Pool và Threadpool — Báo cáo riêng

Câu hỏi gốc: khi dùng FastAPI, mỗi thread (trong threadpool anyio 40, hay asyncio executor 20) có tự tạo 1 connection pool riêng không? Và nên đặt pool size DB bao nhiêu cho vừa?

---

## 1. Nguyên tắc cốt lõi: 1 pool DUY NHẤT dùng chung, không phải "mỗi thread 1 pool"

Kiến trúc chuẩn của bất kỳ connection pool nào (sync hay async): **khởi tạo 1 lần lúc app start, dùng chung cho toàn bộ app**. Mỗi thread/coroutine xử lý request chỉ **mượn tạm 1 connection** từ pool đó, dùng xong trả lại — không sở hữu riêng, không tự tạo pool riêng.

**Vì sao không thể "mỗi thread 1 pool":** connection pool tồn tại để **giới hạn tổng số connection mở tới DB**, bảo vệ DB server khỏi quá tải. Nếu 40 thread mỗi thread tự tạo 1 pool 10 connection → 400 connection cùng lúc tới DB — phá vỡ hoàn toàn mục đích của việc pooling.

---

## 2. Hai kịch bản khác nhau tuỳ loại driver DB

### A. Driver đồng bộ (`psycopg2`, SQLAlchemy sync engine) — chạy qua threadpool anyio

```
1 pool DUY NHẤT (vd: SQLAlchemy QueuePool, pool_size=10)
        │
        ├─ Thread anyio #1 (request A) → mượn connection #3 → trả lại khi xong
        ├─ Thread anyio #2 (request B) → mượn connection #7 → trả lại khi xong
        └─ ... tối đa 40 thread cạnh tranh, nhưng pool DB chỉ có 10 connection
```

**Rủi ro "2 tầng xếp hàng":** nếu pool DB (10) nhỏ hơn threadpool anyio (40):
1. Request phải chờ **có thread trống** (tối đa 40).
2. Có thread rồi, request lại phải chờ **có connection DB trống** (tối đa pool_size) — **thread đó bị chiếm dụng trong lúc chờ**, dù không làm gì cả.

→ Hệ quả: threadpool 40 có thể bão hoà nhanh hơn dự kiến, không phải vì tải CPU/I/O thật sự nặng, mà vì thread bị "kẹt" chờ connection DB.

### B. Driver bất đồng bộ (`asyncpg`, `psycopg[pool]` async, SQLAlchemy async engine) — chạy thẳng trên event loop

```
1 pool DUY NHẤT, sống trên event loop (main thread)
        │
        ├─ Coroutine request A → await pool.acquire() → mượn connection → trả lại
        ├─ Coroutine request B → await pool.acquire() → mượn connection → trả lại
        └─ Nếu pool hết connection → chỉ `await` chờ, KHÔNG chiếm thread nào cả
```

Đây là pattern đã thấy thật ở project Jarvis (`app/db/connection.py` dùng `psycopg_pool.AsyncConnectionPool`) — không hề có threadpool nào tham gia. Nếu pool hết connection, coroutine chỉ nhường lại event loop chờ tới lượt, không lãng phí tài nguyên OS nào.

### So sánh

| | Driver sync (qua threadpool anyio) | Driver async (event loop) |
|---|---|---|
| Số pool | 1 pool dùng chung | 1 pool dùng chung |
| Rủi ro nếu pool DB nhỏ hơn threadpool | **Có** — thread bị kẹt chờ connection, lãng phí slot | **Không** — chỉ coroutine chờ, không tốn thread |

---

## 3. Có nên đặt pool DB = 40 + 20 = 60 (khớp tổng 2 threadpool)?

**Không nên.** Lý do:

1. Con số 40 (anyio) và 20 (asyncio executor mặc định) là capacity của **2 threadpool tổng quát**, dùng cho MỌI loại việc sync (CPU-bound, file I/O, DB, thư viện sync bất kỳ...) — không phải lúc nào cả 60 thread cũng đụng DB cùng lúc.
2. DB server có giới hạn riêng (PostgreSQL mặc định `max_connections=100`, MySQL `~151`), dùng chung cho **mọi app/process** kết nối tới — không chỉ app này.
3. Nếu chạy nhiều worker process (`uvicorn --workers 4`), **mỗi process có pool riêng** → 4 × 60 = 240 connection, dễ vượt giới hạn DB.
4. Giữ sẵn 60 connection liên tục dù không dùng hết là lãng phí tài nguyên DB.

---

## 4. `anyio` cho phép tạo `CapacityLimiter` RIÊNG — xác nhận qua API thật

```python
import anyio.to_thread, inspect
print(inspect.signature(anyio.to_thread.run_sync))
# (func, *args, abandon_on_cancel=False, cancellable=None, limiter: CapacityLimiter | None = None)
```

Tham số `limiter` cho phép **tách 1 giới hạn riêng cho DB**, độc lập hoàn toàn với pool 40 mặc định (Starlette dùng cho mọi endpoint `def` qua `run_in_threadpool`, không truyền `limiter` riêng nên luôn dùng chung pool 40 — xác nhận qua `starlette/concurrency.py`).

---

## 5. Khuyến nghị — 3 hướng, từ tốt nhất tới tạm chấp nhận

### Hướng 1 (tốt nhất): dùng driver DB async, loại bỏ hẳn vấn đề

```python
pool = await asyncpg.create_pool(dsn, min_size=10, max_size=20)

async def endpoint():
    async with pool.acquire() as conn:
        await conn.fetch(...)
```
Pool size chỉ cần khớp với **số query DB đồng thời thực tế** kỳ vọng — hoàn toàn không liên quan đến threadpool 40/20 nào cả.

### Hướng 2: nếu buộc dùng driver sync — tạo `CapacityLimiter` riêng cho DB

```python
import anyio

db_limiter = anyio.CapacityLimiter(20)   # đặt CHÍNH XÁC bằng pool_size của DB

async def endpoint():
    result = await anyio.to_thread.run_sync(sync_db_query, limiter=db_limiter)
```
DB có giới hạn riêng, tách biệt khỏi pool 40 (dùng cho việc khác) và pool 20 asyncio executor (dùng cho việc khác nữa). Đặt `db_limiter` = đúng `pool_size` DB → không có thread nào chờ DB một cách vô ích.

### Hướng 3 (tạm chấp nhận): đo tải thực tế rồi tune, không áng chừng theo lý thuyết

Dùng dashboard `/viz` (đã xây ở phần trước của project) để đo số thread thực sự đang bận DB cùng lúc dưới tải thật, rồi đặt `pool_size` theo con số đó cộng biên an toàn — thay vì tính theo tổng capacity threadpool (40+20).

---

## Tổng kết

| Cách | Pool DB nên đặt bao nhiêu |
|---|---|
| Driver async (khuyến nghị) | Theo tải query thực tế — không liên quan 40/20 |
| Driver sync + `CapacityLimiter` riêng | = đúng `pool_size` DB, tách biệt khỏi 2 pool tổng quát |
| Không tách limiter, dùng chung pool 40 mặc định | Rủi ro 2-tầng-xếp-hàng — nên tránh |

**Câu trả lời ngắn gọn nhất:** không tính pool DB theo tổng 40+20. Nếu dùng driver sync, tách 1 `CapacityLimiter` riêng cho DB bằng đúng `pool_size` thật, độc lập hoàn toàn với threadpool tổng quát. Tốt nhất vẫn là chuyển hẳn sang driver async để loại bỏ toàn bộ vấn đề phối hợp thread/pool này.
