# Báo cáo cá nhân — Lab 18 Data Pipelines

Bản nháp kỹ thuật do Codex chuẩn bị. Các số liệu bên dưới lấy từ lượt chạy thật trên dữ liệu LogiX-VN được cấp.

## 1. Thông tin

- Họ và tên — Nguyễn Quốc Hưng
- MSSV — `2A202603553`
- Khóa và track — K5, L3/L4, Track2
- Tên repo — `K5-L3L4-Track2-DAY18-NguyenQuocHung-2A202603553-Data-Pipelines`
- Commit mã nguồn đã kiểm chứng — `7987161c91f0c9c4a68702d8c5a5f0657e08e601`
- Môi trường — Windows 11, Python 3.15.2, pytest 8.4.2, SQLite 3.53.4

## 2. Cách làm

M1 so sánh ảnh chụp bảng vận đơn với lịch sử CDC trong WAL. M2 đặt ghi vận đơn và sự kiện outbox trong cùng một transaction, rồi định tuyến sự kiện theo loại aggregate và khóa vận đơn. M3 chạy cùng luồng sự kiện CDC qua bốn tổ hợp sink và crash. M4 đo lag của replication slot khi connector ngừng tiến và sau hai bước phục hồi. M5 kiểm tra schema mới so với version gần nhất đã đăng ký. [Mã nguồn](../../lab/src/template.py)

SQLite chạy trong bộ nhớ. Broker, WAL và registry mô phỏng hành vi của hệ thống thật trong một tiến trình. Crash ở đây dừng consumer trước khi commit offset và giữ sink cho lượt replay. Phép thử này chưa bao quát mất máy hoặc khởi động lại cả cụm.

## 3. Kết quả và bằng chứng

FROZEN khớp 17/17 tệp. Core đạt **10/10**, edge và FROZEN đạt **18/18**, toàn bộ bộ kiểm thử đạt **33/33**. [Log core](../../lab/results/pytest-core.txt) · [Log edge](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

Batch trả về 9 vận đơn, thiếu `LX-DEL-001` và chỉ còn trạng thái cuối `COD_COLLECTED` cho `LX-HOP-001`. CDC có một delete tại LSN 14 với `after=null`, sau đó có một tombstone cùng key với `value=null`. Chuỗi trạng thái nhận được của `LX-HOP-001` là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

### M2 — Transactional Outbox

Lượt thành công ghi **1 vận đơn và 1 sự kiện outbox**. Lượt tiêm lỗi giữa hai lần ghi để lại **0 dòng ở cả hai bảng**. Lượt định tuyến mẫu vào topic `logix.outbox.event.Shipment`, partition 2, với key `LX-M2-PROBE` và headers `event_id=evt-ok`, `event_type=ShipmentCreated`. Dùng `aggregateid` làm key giữ các thông điệp của cùng vận đơn trong một partition.

### M3 — Crash-and-Replay Proof

Hai lượt replay mô phỏng crash sau 4 thông điệp, trước khi commit offset.

| Lượt đối chứng | Số dòng | Tổng COD (đồng) | SHA-256 |
| --- | ---: | ---: | --- |
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden cả số dòng, tổng COD và SHA-256. Sink upsert theo mã vận đơn, dùng LSN để chặn ghi đè cũ và giữ mốc delete để bản ghi cũ không hồi sinh dòng đã xóa.

Append lưu lịch sử cập nhật và bỏ qua delete. Vì vậy ngay cả lượt không crash đã chênh **7 dòng và 5.200.000 đồng** so với golden. So với append baseline, replay làm tăng riêng **4 dòng và 3.050.000 đồng**.

Dùng lệnh PowerShell sau ở thư mục gốc để tái hiện bốn lượt đo.

```powershell
.\.venv\Scripts\python.exe -c "import json, sys; sys.path.insert(0, 'lab/src'); import template; print(json.dumps(template.run_crash_and_replay_proof(), indent=2))"
```

### M4 — Replication Slot Hygiene

Với 12 lần ghi ngoài publication, lag khi tạm dừng connector đạt **50.918 byte**, vượt ngưỡng **32.768 byte**. Sau resume và heartbeat, lag còn **0 byte**. Sau khi drop slot và reclaim, lượng WAL còn giữ cũng là **0 byte**.

### M5 — Schema Evolution BACKWARD

| Schema thử | Kết quả | Lý do |
| --- | --- | --- |
| v1 | Đăng ký version 1 | Subject chưa có schema |
| v2 | Đăng ký version 2 | `cod_fee_vnd` có default `0` |
| v3 | Từ chối | `customs_clearance_code` bắt buộc và thiếu default |
| v4 | Từ chối | `cod_amount_vnd` đổi từ `int` sang `string` |

Registry còn đúng hai version. Phần Docker/dbt nằm ngoài lượt kiểm thử này.

## 4. Quyết định kỹ thuật

Consumer ghi sink trước, rồi commit offset sau khi xử lý xong batch. Nó lưu offset tiếp theo lớn nhất cho từng partition vì thứ tự theo LSN có thể khác thứ tự offset. Tombstone tiêu thụ một offset mà không ghi vào sink. Cách này cho phép phát lại thông điệp từ offset cũ nếu consumer dừng giữa chừng và đòi hỏi sink xử lý được sự kiện lặp.

## 5. Khó khăn và cách xử lý

Lần kiểm tra edge đầu tiên gặp `PermissionError [WinError 5]` ở thư mục tạm mặc định của pytest. Lượt chạy lại truyền `--basetemp` tới thư mục riêng dưới `.venv` và đạt 18/18. Dùng các lệnh PowerShell sau để tái hiện lượt chạy.

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
$lab18EdgeTemp = Join-Path (Resolve-Path .venv).Path ("pytest-edge-" + [guid]::NewGuid().ToString("N"))
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q --basetemp $lab18EdgeTemp
```

## 6. Tự đánh giá và sử dụng AI

Các mốc M1–M5 đạt ở lượt tự kiểm cục bộ do Codex chạy. Điểm và vấn đáp do TA đánh giá. Codex đã triển khai code, chạy kiểm thử và soạn bản nháp báo cáo. Học viên cần tự kiểm chứng, viết phần trình bày cá nhân và đối chiếu quy định sử dụng AI trước khi nộp. [Quy định](../../docs/RULES.md) · [Rubric](../../docs/RUBRIC.md)

## 7. Tài liệu tham khảo

- [Hướng dẫn học viên](../../docs/student_guide.md) và [README của đề](../../README.md).
- [Pipeline engine được cấp](../../lab/src/pipeline_engine.py) cho mô phỏng transaction, WAL, Kafka, sink và schema registry.
