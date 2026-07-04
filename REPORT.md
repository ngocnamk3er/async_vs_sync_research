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

## 4. Kết luận & khuyến nghị

1. **I/O-bound:** luôn ưu tiên `async def` + thư viện async (httpx, asyncpg...). `sync def` chỉ chịu tải tốt trong giới hạn threadpool (mặc định 40 trên Starlette).
2. **CPU-bound:** tuyệt đối không chạy code CPU nặng trực tiếp trong `async def` mà không `await`/offload — nó sẽ **đóng băng toàn bộ server**, ảnh hưởng cả những request không liên quan.
3. Nếu bắt buộc phải gọi code CPU-bound/blocking từ `async def`, dùng `run_in_executor` (hoặc `anyio.to_thread.run_sync`) để offload sang thread khác, giữ event loop rảnh.
4. **GIL chỉ được nhả thật khi có I/O hoặc code C (numpy, BLAS...) chủ động nhả** — vòng lặp Python thuần không tận dụng được nhiều core dù chạy trên nhiều thread.
5. **numpy/BLAS giúp threadpool đạt speedup đa nhân thật** (vì nhả GIL đúng cách) — nhưng **không giải quyết được** vấn đề của anti-pattern `async-blocking`, vì gốc rễ của anti-pattern là thiếu điểm `await` để nhường event loop, không phải do GIL.
6. Muốn CPU-bound thuần Python (không nhả GIL) tận dụng nhiều core thật, phải dùng **`ProcessPoolExecutor`** (đa tiến trình, mỗi tiến trình có GIL riêng) thay vì `ThreadPoolExecutor`.

---

## Phụ lục: endpoint đã thêm vào `app.py`

| Endpoint | Ý nghĩa |
|---|---|
| `/sync`, `/async` | I/O-bound cơ bản |
| `/sync/tracked`, `/async/tracked`, `/stats` | Đo concurrency thực tế đang chạy |
| `/sse/async`, `/sse/sync-collect`, `/sse/sync-true` | 3 kiểu SSE streaming |
| `/cpu/sync`, `/cpu/async-blocking`, `/cpu/async-offload` | CPU-bound bằng vòng lặp Python thuần |
| `/cpu-np/sync`, `/cpu-np/async-blocking`, `/cpu-np/async-offload` | CPU-bound bằng numpy (BLAS, nhả GIL thật) |
