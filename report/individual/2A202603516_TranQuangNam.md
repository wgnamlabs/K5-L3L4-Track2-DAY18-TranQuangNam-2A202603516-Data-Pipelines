# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Trần Quang Nam
- **MSSV:** 2A202603516
- **Lớp:** K5 · L3/L4 · Track2 · Day18 . H201
- **Repo bài nộp:** `K5-L3L4-Track2-DAY18-TranQuangNam-2A202603516-Data-Pipelines` (`https://github.com/wgnamlabs/K5-L3L4-Track2-DAY18-TranQuangNam-2A202603516-Data-Pipelines`)
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python `3.10.11`, hệ điều hành `Windows-10-10.0.26200-SP0`, `pytest==8.4.2`

## 2. Tóm tắt cách làm

Bài làm hoàn thiện 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN nhằm kiểm chứng toàn bộ luồng dữ liệu **CDC → Outbox → Sink → Slot Hygiene → Schema Evolution**:

1. **CP0 (Chuẩn bị):** Kiểm tra toàn vẹn tệp khóa bằng `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), cài đặt môi trường ảo `.venv` với `pytest==8.4.2`, chạy smoke test ban đầu và đổi tên mẫu báo cáo thành `2A202603516_TranQuangNam.md`.
2. **CP1 / M1 (`run_delete_visibility_drill`):** Tạo replication slot `logix_m1_slot` ở `start_lsn=0` trước khi nạp 10 vận đơn từ `logix_shipments_seed.json`, cập nhật `LX-HOP-001` qua 3 trạng thái (`IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`), xóa cứng `LX-DEL-001`, rồi đối chiếu kết quả đọc từ nightly batch (`extract_nightly_batch`) với log-based CDC (`read_cdc_events(..., include_tombstones=True)`).
3. **CP2 / M2 (`write_order_and_outbox_atomic`, `route_outbox_event`):** Bọc thao tác ghi `cod_shipments` và `outbox_events` trong một SQLite transaction (`with db.transaction():`) để cùng commit hoặc cùng rollback khi gặp lỗi giữa chừng (`fail_after_order=True`); sau đó mô phỏng Debezium Outbox Event Router SMT định tuyến theo `aggregatetype` và gắn key bằng `aggregateid`.
4. **CP3 / M3 (`consume_batch_with_sink`, `run_crash_and_replay_proof`):** Triển khai consumer theo ngữ nghĩa at-least-once (xử lý an toàn tombstone `value=None`, ghi sink trước khi gọi `commit_offset` sau khi hoàn tất batch) và chạy **4 lượt đối chứng** trên `logix_cod_events.jsonl`: (1) Merge không crash (Golden), (2) Merge có crash (`crash_after_n=4`) và replay, (3) Append không crash (Baseline), (4) Append có crash (`crash_after_n=4`) và replay.
5. **CP4 / M4 (`run_slot_hygiene_drill`):** Tạm dừng connector trên slot `logix_cod_slot`, ghi 12 sự kiện nhiễu vào bảng ngoài publication (`audit_noise`), đo lag vượt ngưỡng cảnh báo `32.768` bytes, sau đó khôi phục bằng heartbeat (`resume_connector` + `emit_heartbeat`) và dọn dẹp dài hạn (`drop_replication_slot` + `reclaim_wal`).
6. **CP5 / M5 (`check_schema_evolution_backward`):** Cài đặt kiểm tra tương thích `BACKWARD` cục bộ: chấp nhận thêm trường có `default` (`v2`), từ chối thêm trường bắt buộc không có `default` (`v3`) và đổi kiểu dữ liệu trường cũ (`v4`).

**Giới hạn mô phỏng cục bộ:** Engine trong `pipeline_engine.py` sử dụng SQLite `:memory:` để mô phỏng WAL, replication slot, `LocalKafkaBroker` (phân vùng theo MD5 key) và `LocalSchemaRegistry` (quy tắc `BACKWARD` giản lược). Mô phỏng này giúp kiểm chứng logic và tính chất nhất quán dữ liệu một cách tất định, nhưng không thay thế cho việc vận hành cụm PostgreSQL/Kafka/Debezium/Schema Registry thực tế (không kiểm tra phân tán đa node, network partition, rebalance consumer group phức tạp hay toàn bộ đặc tả Avro/Protobuf).

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [lab/src/template.py](../../lab/src/template.py)
- **Log kiểm thử Core (M1–M5):** [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed in 0.03s`)
- **Log kiểm thử Edge Cases & FROZEN:** [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed in 1.54s`)
- **Kiểm tra toàn bộ bộ test (`python lab/tools/test_lab.py -q`):** `33 passed in 1.60s` (gồm 10 test autograder, 5 test edge cases, 13 test frozen và 5 test content scope).

### M1 — Delete Visibility

- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -q
  ```
- **Hành vi quan sát được:**
  - Luồng **Nightly Batch** (`extract_nightly_batch(since_ts_ms=0)`) chỉ đọc được 9 vận đơn hiện hữu: `["LX-1001", "LX-1002", "LX-1003", "LX-1004", "LX-1005", "LX-1006", "LX-1007", "LX-1008", "LX-HOP-001"]`.
  - `batch_saw_delete = False` (vận đơn `LX-DEL-001` đã bị `DELETE` khỏi bảng nguồn nên batch hoàn toàn không thấy) và `batch_saw_intermediate_failed = False` (vì `LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED`).
  - Luồng **Log-based CDC** đọc đủ toàn bộ lịch sử WAL của `LX-HOP-001`: `cdc_hop_statuses = ["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.
  - Đồng thời ghi nhận đúng 1 sự kiện xóa (`op="d"`, `lsn=14`, `after=None`, `before.shipment_id="LX-DEL-001"`) và 1 bản ghi tombstone (`key="LX-DEL-001"`, `value=None`). Nhờ kiểm tra `isinstance(evt["value"], dict)` trước khi đọc payload, chương trình không gặp lỗi khi duyệt qua tombstone.
- **Bằng chứng:** Hàm `run_delete_visibility_drill` trong [lab/src/template.py](../../lab/src/template.py) và 2 test M1 đạt trong [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt).

### M2 — Transactional Outbox

- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -q
  ```
- **Hành vi quan sát được:**
  - Khi `fail_after_order=False`, `write_order_and_outbox_atomic` trả về `True`; cả bảng `cod_shipments` và `outbox_events` đều có 1 bản ghi khớp `shipment_id` / `aggregateid` (`LX-OBX-01`).
  - Khi `fail_after_order=True`, `RuntimeError` được ném sau lệnh `insert_shipment` và trước `insert_outbox_event`. Do nằm trong cùng khối `with db.transaction():`, SQLite thực hiện `ROLLBACK` toàn bộ, khiến cả `cod_shipments` và `outbox_events` đều còn `0` bản ghi — loại bỏ triệt để tình trạng dual write dở dang.
  - Khi định tuyến 3 sự kiện của vận đơn `LX-KEY-99` qua `route_outbox_event`, cả 3 thông điệp đều vào cùng topic `logix.outbox.event.Shipment`, cùng `key="LX-KEY-99"`, cùng 1 partition và giữ nguyên thứ tự trạng thái `["CREATED", "IN_TRANSIT", "COD_COLLECTED"]`, kèm headers `{"event_id": ..., "event_type": ...}`.
- **Bằng chứng:** Các hàm `write_order_and_outbox_atomic`, `route_outbox_event` trong [lab/src/template.py](../../lab/src/template.py) và 3 test M2 đạt trong [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt).

### M3 — Crash-and-Replay Proof

- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -q
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py -q
  ```
- **Bảng đối chứng 4 lượt chạy thực tế trên `logix_cod_events.jsonl` (`crash_after_n=4`):**

| Lượt chạy | Kiểu Sink | Crash/Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Replay | `merge` | Crash sau 4 msg + Replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Replay | `append` | Crash sau 4 msg + Replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích và phân tách 2 nguồn sai số:**
  - **Merge Sink (`merge_matches_golden = True`):** Dù crash ở thông điệp thứ 4 trước khi `commit_offset` và xử lý lại từ đầu, `CodSinkTable(mode="merge")` sử dụng `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` cùng `_delete_lsn` watermark nên bỏ qua bản ghi cũ/trùng (`LX-2002` `lsn=109`), giữ dấu xóa cho `LX-2003` (`lsn=108`) và khôi phục chính xác `5` dòng, `2.650.000` VND, SHA-256 trùng khớp 100% Golden Run (cũng đạt khi kiểm tra biên với `crash_after_n=2` và `crash_after_n=8`).
  - **Sai số do bản chất Append (không crash):** Ngay cả khi không crash (lượt 3), `append` đã tạo `12` dòng với tổng COD `7.850.000` VND vì chèn mù mọi sự kiện `c`/`u` (gồm các cập nhật trạng thái và 1 bản ghi duplicate retry `LX-2002`), đồng thời không thể xóa dòng `LX-2003` khi gặp `op="d"`.
  - **Sai số tăng thêm do Replay (lượt 4 vs. lượt 3):** Khi crash sau 4 thông điệp đầu (LSN 101–104) trước lúc commit offset, lần replay đọc lại toàn bộ batch khiến `append` chèn trùng thêm `replay_extra_rows = 16 - 12 = 4` dòng, làm tổng COD tăng thêm `10.900.000 - 7.850.000 = 3.050.000` VND (`500.000 + 850.000 + 1.200.000 + 500.000`).
- **Bằng chứng:** Các hàm `consume_batch_with_sink`, `run_crash_and_replay_proof` trong [lab/src/template.py](../../lab/src/template.py), log trong [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) và [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt).

### M4 — Replication Slot Hygiene

- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -q
  ```
- **Hành vi quan sát được:**
  - Sau khi `pause_connector("logix_cod_slot")` và ghi 12 sự kiện nhiễu (`4096` bytes extra mỗi sự kiện) vào `audit_noise` (bảng không thuộc `PUBLICATION_TABLES`), lag của slot tăng lên `lag_while_paused_bytes = 50.918` bytes, vượt ngưỡng cảnh báo `32.768` bytes (`alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** Sau khi `resume_connector` và `emit_heartbeat("logix_cod_slot")`, `confirmed_flush_lsn` tiến qua các LSN của bảng nhiễu, đưa `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop Slot):** Sau khi `drop_replication_slot("logix_cod_slot")` và `reclaim_wal()`, toàn bộ WAL không còn bị ghim được giải phóng, `retained_wal_after_drop_bytes = 0`.
- **Bằng chứng:** Hàm `run_slot_hygiene_drill` trong [lab/src/template.py](../../lab/src/template.py) và 1 test M4 đạt trong [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt).

### M5 — Schema Evolution BACKWARD

- **Lệnh kiểm tra:**
  ```powershell
  .\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -q
  ```
- **Hành vi quan sát được trên subject `logix.public.cod_shipments-value`:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`, `breaking_fields = []`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd`, `type="int"`, `required=False`, `default=0`): `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default` (thêm `customs_clearance_code`, `type="string"`, `required=True`, không có `default`): `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`, lý do: `"New required field 'customs_clearance_code' has no default value"`.
  - `v4_breaking_type_change` (đổi `cod_amount_vnd` từ `int` sang `string`): `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string'"`.
- **Bằng chứng:** Hàm `check_schema_evolution_backward` trong [lab/src/template.py](../../lab/src/template.py) và 2 test M5 đạt trong [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc và đối chiếu 3 tệp tham khảo trong [docs/references/docker](../../docs/references/docker) với engine mô phỏng của Lab 18 (chỉ đối chiếu kiến thức, không dựng cụm Docker và không có test pytest stretch):

- **[docker-compose.yml](../../docs/references/docker/docker-compose.yml):** PostgreSQL 18 bật `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, `max_slot_wal_keep_size=2GB` (tương ứng phần WAL retention và slot ceiling của M4); Kafka 4.3.0 chạy chế độ **KRaft-only** (`broker,controller`), bỏ hoàn toàn ZooKeeper; Debezium Connect 3.7.0.Final quản lý config/offset/status qua các topic Kafka.
- **[debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json):** Cấu hình `plugin.name: pgoutput`, `publication.name: logix_pub`, `slot.name: logix_cod_slot`, `tombstones.on.delete: true` (ứng với M1), `heartbeat.interval.ms` + `heartbeat.action.query` cập nhật `public.debezium_heartbeat` để đẩy `confirmed_flush_lsn` qua WAL của các bảng ngoài publication (ứng với M4), `signal.data.collection` cho incremental snapshot, và SMT `io.debezium.transforms.outbox.EventRouter` có predicate `isOutboxTable` khớp `logix.public.outbox_events` định tuyến về `logix.outbox.event.${routedByValue}` với key `aggregateid` (ứng với M2).
- **[dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql):** Mô hình incremental sử dụng `incremental_strategy='merge'`, `unique_key='shipment_id'` (tương ứng `CodSinkTable(mode="merge")` ở M3). Chọn `on_schema_change='append_new_columns'` để tự động tiếp nhận cột mới an toàn theo quy tắc tiến hóa tương thích ngược (như `v2` ở M5) mà không phá vỡ pipeline, và lọc `where op is not null` trước khi `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` nhằm loại bỏ các bản ghi tombstone (`value IS NULL`) để không làm nhiễu bước xếp hạng trạng thái mới nhất theo `lsn`.

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm:** Trong `consume_batch_with_sink`, lựa chọn ngữ nghĩa **at-least-once** (chỉ gọi `broker.commit_offset` sau khi toàn bộ batch được ghi thành công vào sink, tuyệt đối không commit trong `except`/`finally` khi crash) kết hợp với **idempotent merge sink** (`CodSinkTable(mode="merge")` kiểm tra `lsn >= last_lsn` và lưu `_delete_lsn` watermark).
- **Đầu vào / Đầu ra:** Đầu vào là luồng thông điệp CDC theo thứ tự LSN từ `poll_ordered_by_lsn` (có chứa `c`, `u`, `d`, tombstone `value=None` và bản ghi duplicate retry). Đầu ra là trạng thái bảng `cod_settlement` và offset đã commit trên broker.
- **Đánh đổi:**
  - Nếu commit offset *trước* khi ghi sink (at-most-once), khi crash sẽ mất dữ liệu vĩnh viễn.
  - Ngược lại, commit *sau* khi ghi sink chấp nhận việc consumer sẽ đọc lại các thông điệp chưa commit khi khởi động lại (replay). Cách này đòi hỏi sink phải có khóa chính (`shipment_id`) và cơ chế chống ghi đè ngược thứ tự (`last_lsn` + delete watermark), đổi lấy tính đúng tuyệt đối sau crash/replay so với append sink (chi phí ghi đơn giản nhưng nhân đôi dữ liệu và sai lệch tổng tiền COD).
- **Phân biệt mô phỏng vs. Production:** Trong engine cục bộ, `poll_ordered_by_lsn` sắp xếp toàn cục theo `lsn` trên 1 tiến trình Python và `CodSinkTable` dùng SQLite in-memory; trong production, Kafka chỉ đảm bảo thứ tự trong phạm vi 1 partition (nhờ key `shipment_id` / `aggregateid`), còn warehouse (như dbt merge model) phải tự khử trùng lặp và xếp thứ tự theo `(lsn, ts_ms)` trên từng partition dữ liệu khi chạy batch incremental.

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi tombstone (`value=None`) trong M1 và M3:** Nếu truy cập trực tiếp `msg.value["op"]` hoặc `evt["value"]["after"]` khi gặp tombstone (sau sự kiện `op="d"` của `LX-DEL-001` hoặc `LX-2003`), Python sẽ phát sinh `TypeError: 'NoneType' object is not subscriptable`. Cách xử lý: luôn kiểm tra `msg.value is None` (hoặc `isinstance(evt["value"], dict)`) trước khi đọc các trường bên trong, đồng thời vẫn cộng `processed += 1` và cập nhật `max_offset_by_partition` để khi hoàn tất batch không bị kẹt ở offset tombstone (được kiểm chứng thêm bởi `test_tombstone_only_batch_does_not_crash_consumer`).
2. **Tách biệt nguyên nhân sai số trong M3:** Ban đầu dễ nhầm toàn bộ chênh lệch giữa `append_count` (16) và `golden_count` (5) là do crash/replay. Qua việc bổ sung lượt `append_baseline` không crash (`12` dòng, `7.850.000` VND), đã tách rõ `7` dòng sai lệch do bản chất append (lưu cả update/duplicate, không xóa được record) và đúng `4` dòng tăng thêm trực tiếp do replay sau crash (`replay_extra_rows = 4`).
3. **Môi trường kiểm thử trên Windows:** Python global trên máy chưa cài sẵn `pytest`, nên đã tạo môi trường ảo `.venv` tại root repo (được `.gitignore` loại trừ), cài đúng `pytest==8.4.2` từ `lab/config/requirements.txt` và chạy mọi lệnh qua `.\.venv\Scripts\python.exe lab/tools/test_lab.py` để đồng bộ `--rootdir` và `lab/config/pytest.ini`.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Tự đánh giá | Trạng thái & bằng chứng |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15/15 | Đạt 2/2 test autograder (`m1`); giải thích đầy đủ batch vs. CDC & tombstone. |
| CP2 / M2 — Transactional Outbox | 20 | 20/20 | Đạt 3/3 test autograder (`m2`); kiểm chứng rollback & partition routing theo `aggregateid`. |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35/35 | Đạt 2/2 test autograder (`m3`) + các test biên (`test_edge_cases.py`); đủ cả 2 tiêu chí merge (`5` dòng, `2.650.000`, khớp SHA-256) và append (`12 -> 16`, `replay_extra_rows=4`). |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15/15 | Đạt 1/1 test autograder (`m4`); lag `50.918 > 32.768`, heartbeat về `0`, drop + reclaim về `0`. |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15/15 | Đạt 2/2 test autograder (`m5`); nhận `v1`/`v2`, chặn `v3`/`v4` kèm tên trường & lý do. |
| **Tổng điểm chính** | **100** | **100/100** | Đạt tất cả tiêu chí core và `FROZEN OK: 17/17`. |

### Sử dụng AI và tự kiểm chứng

- **Công cụ AI đã dùng:** Trợ lý lập trình AI (Antigravity / Gemini) hỗ trợ rà soát yêu cầu đề bài, hoàn thiện 7 hàm TODO trong `lab/src/template.py`, chạy kiểm thử và tổng hợp cấu trúc báo cáo theo đúng dữ liệu chạy thực tế.
- **Cách tự kiểm chứng:** Đọc lại toàn bộ mã nguồn đã sửa trong [lab/src/template.py](../../lab/src/template.py), chạy kiểm tra tính toàn vẹn `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), chạy smoke test `python lab/src/template.py`, và chạy trực tiếp cả 2 bộ kiểm thử lưu log ra [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`) và [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed`), cũng như toàn bộ `lab/tools/test_lab.py -q` (`33 passed`).

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy định trong repo: [README.md](../../README.md), [docs/student_guide.md](../../docs/student_guide.md), [docs/exercises.md](../../docs/exercises.md), [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md), [docs/references/README.md](../../docs/references/README.md).
- Cấu hình tham khảo Docker/dbt trong repo: [docs/references/docker/docker-compose.yml](../../docs/references/docker/docker-compose.yml), [docs/references/docker/debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json), [docs/references/docker/dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql).
- Tài liệu chính thức được dẫn trong repo: [PostgreSQL Logical Decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html), [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html).
