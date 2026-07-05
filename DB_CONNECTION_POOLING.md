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

---

## 6. Ví dụ cụ thể: DB cho phép 150 connection, có 300 request cùng lúc — có phải đợi nhau không?

**Có — đây là hành vi cố ý của pool, không phải lỗi.**

```
DB/pool có 150 "chỗ"
300 request cùng lúc cần dùng DB
        ↓
150 request đầu → được cấp connection ngay → chạy query
150 request còn lại → XẾP HÀNG chờ, tới khi 1 trong 150 connection đang dùng được TRẢ LẠI
```

Không phải "150 xong hết rồi 150 kia mới chạy" theo đợt cứng nhắc — thực tế **liên tục**: hễ có 1 connection bất kỳ trong 150 vừa trả lại, request đầu hàng đợi được cấp ngay. (Chỉ khi tất cả 300 request tới cùng lúc VÀ mỗi query mất đúng cùng khoảng thời gian mới thấy rõ hiện tượng "2 đợt" — y hệt thí nghiệm 41 request `/sync` vào threadpool 40 đã làm ở phần đầu báo cáo.)

### Chờ theo kiểu nào phụ thuộc driver

| | Driver sync (qua thread) | Driver async |
|---|---|---|
| Request đang chờ | **Thread xử lý nó bị block** (đứng im chờ `pool.getconn()`), chiếm 1 slot threadpool anyio/executor suốt lúc chờ | Chỉ `await pool.acquire()` — không tốn thread/OS resource |
| Hệ quả | Thread bị "kẹt" vô ích → góp phần threadpool tổng quát bão hoà sớm hơn | Chỉ DB pool bị nghẽn, không lan sang tầng thread |

### Không chờ vô hạn — có timeout

Hầu hết pool có tham số timeout (SQLAlchemy: `pool_timeout`, asyncpg: `timeout` khi `acquire()`). Quá thời gian đó mà chưa có connection trống → ném exception (`TimeoutError`...), thường trả về lỗi 500 cho client — không phải treo mãi mãi.

---

## 7. Pool DB do AI quy định — không phải FastAPI/uvicorn

FastAPI/Starlette/anyio/asyncio/uvicorn **không biết gì về DB cả**. Pool được quyết định bởi 3 lớp hoàn toàn tách biệt:

```
FastAPI/Starlette/anyio/asyncio/uvicorn   → KHÔNG liên quan gì tới DB pool
            │
            ▼ (bạn tự chọn cài, tự gọi trong code)
Thư viện driver/ORM (psycopg_pool, asyncpg, SQLAlchemy...)
            → VIẾT RA cơ chế pool, có sẵn giá trị default nếu không set
            │
            ▼ (bạn tự truyền tham số)
min_size / max_size / pool_size   → BẠN quyết định con số cụ thể
            │
            ▼ (bị giới hạn bởi)
max_connections của DB server   → DBA/admin quyết định trần cứng, không vượt được
```

**Ví dụ thật từ project Jarvis** (`app/db/connection.py`):
```python
pool = AsyncConnectionPool(
    conninfo=settings.DATABASE_URL,
    open=False,
    kwargs={"autocommit": True},
    # không truyền min_size/max_size → dùng mặc định của chính psycopg_pool
)
```
Kiểm tra source `psycopg_pool` (`pool_async.py`):
```python
min_size: int = 4
max_size: int | None = None   # nếu None → tự set max_size = min_size
```
→ Vì Jarvis không cấu hình gì thêm, **pool DB thật sự hiện tại chỉ có tối đa 4 connection** — hoàn toàn do default của thư viện `psycopg_pool` quyết định, không liên quan gì đến 40/20 thread đã bàn.

---

## 8. Nhiều process — DB không tự chia trần cho bạn

`max_connections` là **tổng số đếm chung** của DB cho **mọi nguồn** kết nối tới — DB không biết và không quan tâm bạn chạy mấy process.

```
DB: max_connections = 150   (cố định)
App chạy: --workers 4       (4 process riêng biệt, mỗi process 1 pool riêng)

Nếu mỗi process TỰ Ý đặt pool_size = 150 (nghĩ "DB cho phép 150 mà"):
   4 process × 150 = tổng nhu cầu 600 >> 150 DB có

→ Một số process/request nhận LỖI CỨNG ngay lập tức:
   "FATAL: sorry, too many clients already"
   — KHÔNG PHẢI xếp hàng êm đẹp như CapacityLimiter, mà là lỗi thẳng.
```

**Bạn phải tự chia:** `150 ÷ 4 process ≈ 35-37 mỗi process` (trừ hao cho app/service khác cùng dùng DB). Không có cơ chế nào tự động làm việc này giùm bạn.

### Giải pháp bền vững hơn: connection pooler trung gian (PgBouncer...)

```
4 process (mỗi process pool nội bộ nhỏ, vd 20)
        │
        ▼
   PgBouncer (1 pooler trung gian, giữ ĐÚNG 1 pool tới DB thật, vd 100)
        │
        ▼
   PostgreSQL (max_connections=150)
```
PgBouncer/pgpool/RDS Proxy đứng giữa app và DB, gộp connection từ mọi process/instance thành 1 pool duy nhất tới DB thật — loại bỏ nhu cầu tự tính `max_connections ÷ số process` bằng tay.

---

## 9. Cách tăng `max_connections` của DB

### PostgreSQL
```bash
# Sửa postgresql.conf
max_connections = 300

# Hoặc qua SQL (vẫn cần restart)
ALTER SYSTEM SET max_connections = 300;

sudo systemctl restart postgresql   # max_connections KHÔNG reload được, bắt buộc restart
```
Kiểm tra: `SHOW max_connections;` / `SELECT count(*) FROM pg_stat_activity;`

### MySQL/MariaDB
```sql
SET GLOBAL max_connections = 300;   -- tạm thời, mất khi restart
```
```ini
# my.cnf — vĩnh viễn
[mysqld]
max_connections = 300
```
Kiểm tra: `SHOW VARIABLES LIKE 'max_connections';`

### ⚠️ Không miễn phí — mỗi connection tốn RAM thật trên DB server

Tăng `max_connections` mà không tăng RAM tương ứng → DB có thể **hết bộ nhớ (OOM)** hoặc chậm hẳn do tranh chấp tài nguyên giữa các connection. Nguyên tắc PostgreSQL: `shared_buffers ≈ 25% RAM server`, tăng kèm khi tăng `max_connections`.

### DB trên cloud (RDS, Cloud SQL...)

Không sửa file config trực tiếp — phải qua **Parameter Group** (AWS) / **Database Flags** (GCP). Nhiều dịch vụ managed **tự tính `max_connections` theo RAM instance** (RDS PostgreSQL: `LEAST(DBInstanceClassMemory/9531392, 5000)`) — muốn tăng thật sự thường phải **nâng cấp instance** (nhiều RAM hơn), không chỉ đổi 1 con số.

### Thay vì tăng mãi `max_connections` → dùng pooler (mục 8)

Tăng vô hạn sẽ đụng trần RAM server thật; pooler cho phép hàng nghìn "connection ảo" phía app dùng chung 1 số ít connection thật tới DB — giải pháp bền vững hơn nhiều so với liên tục tăng con số cứng.
