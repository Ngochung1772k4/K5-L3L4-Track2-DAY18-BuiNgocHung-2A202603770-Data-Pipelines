# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox, Crash/Replay)

## 1. Thông tin

- Họ và tên: Bùi Ngọc Hưng
- MSSV: 2A202603770
- Lớp: L3L4
- Repo bài nộp: `K5-L3L4-Track2-DAY18-BuiNgocHung-2A202603770-Data-Pipelines`
- Commit được nộp: `4f95c48` (code, log và báo cáo); commit sau đó chỉ điền mã commit này vào báo cáo.
- Môi trường: Python 3.13 (venv `.venv`), Windows 11 (10.0.26200), pytest 8.4.2 (theo `lab/config/requirements.txt`). Không dùng Docker, không API key.

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong [lab/src/template.py](../../lab/src/template.py); `pipeline_engine.py`, dữ liệu và test giữ nguyên (`check_frozen.py` báo `FROZEN OK: 17/17`).

Luồng dữ liệu mô phỏng:

1. **Nguồn (SourceDatabase / SQLite)** ghi `cod_shipments` và `outbox_events`; mỗi thay đổi sinh một bản ghi WAL có LSN tăng dần. Replication slot giữ `confirmed_flush_lsn`.
2. **CDC** đọc WAL qua slot → envelope kiểu Debezium (`op`, `lsn`, `before`, `after`) + tombstone `value=None` sau mỗi delete.
3. **Outbox** ghi nghiệp vụ và sự kiện trong một transaction; router chuyển bản ghi outbox thành message Kafka `logix.outbox.event.<aggregatetype>` với key = `aggregateid`.
4. **Consumer → Sink**: đọc message chưa commit, ghi vào sink (merge/upsert hoặc append) **rồi mới** commit offset (at-least-once). M3 chứng minh bằng bốn lượt đối chứng: merge không crash (golden), merge có replay, append không crash (baseline), append có replay.

Giới hạn mô phỏng: WAL, slot, Kafka và registry đều là cấu trúc in-memory trong SQLite/Python. Kích thước WAL là ước lượng (`payload_bytes`), phân vùng Kafka dùng MD5 thay cho murmur2, registry chỉ kiểm một tập quy tắc BACKWARD giản lược. Kết quả chứng minh khái niệm, không thay cho một lần chạy Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

Log chạy thật: [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed`) và [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed`). Ngoài ra `test_content_scope.py` cũng đạt 5/5. Số liệu chi tiết của M3 (bốn lượt đối chứng) và M4 được lưu ở [lab/results/metrics-m3-m4.txt](../../lab/results/metrics-m3-m4.txt).

Lệnh đã chạy từ root repo:

```bash
python lab/tools/check_frozen.py                     # FROZEN OK: 17/17 protected files match.
python lab/src/template.py                           # smoke không crash
python lab/tools/test_lab.py lab/tests/autograder -q # 10 passed
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q  # 18 passed
```

### M1 — Delete Visibility

Hàm `run_delete_visibility_drill`: tạo slot `logix_m1_slot` tại LSN 0 **trước** khi nạp 10 vận đơn seed, chuyển `LX-HOP-001` qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, rồi hard-delete `LX-DEL-001`.

Kết quả quan sát:

| Luồng đọc | Thấy gì |
|---|---|
| Nightly batch (`extract_nightly_batch`) | 9 vận đơn, **không có** `LX-DEL-001`; `LX-HOP-001` chỉ còn `COD_COLLECTED` → `batch_saw_delete=False`, `batch_saw_intermediate_failed=False` |
| CDC (`read_cdc_events`) | Trạng thái `LX-HOP-001` theo LSN: `CREATED, IN_TRANSIT, DELIVERY_FAILED, COD_COLLECTED`; 1 sự kiện `op="d"` (LSN 14, `after=None`, `before.shipment_id=LX-DEL-001`); 1 tombstone `{"key": "LX-DEL-001", "value": None}` |

Điểm cần chú ý: phải kiểm tra `isinstance(e["value"], dict)` trước khi đọc `e["value"]["op"]` vì tombstone có `value=None`. Test: `-k m1` → 2/2 passed.

### M2 — Transactional Outbox

- `write_order_and_outbox_atomic`: mở `with db.transaction():`, gọi `insert_shipment` rồi `insert_outbox_event` (`aggregatetype="Shipment"`, `aggregateid=shipment_id`). Hai hàm insert của engine tự mở `db.transaction()` lồng nhau, nhưng engine bỏ qua BEGIN khi đã ở trong transaction nên cả hai thuộc **một** transaction ngoài. Khi `fail_after_order=True`, `RuntimeError` được ném giữa hai lần ghi → engine `ROLLBACK` → cả `cod_shipments` và `outbox_events` đều rỗng (không có dual write).
- `route_outbox_event`: topic `logix.outbox.event.Shipment`, key = `aggregateid`, value = `json.loads(payload)` nếu payload là chuỗi, headers `event_id`/`event_type`. Ba sự kiện của `LX-KEY-99` rơi vào cùng một partition nên giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`.

Test: `-k m2` → 3/3 passed.

### M3 — Crash-and-Replay Proof

`consume_batch_with_sink` đọc theo `poll_ordered_by_lsn`, ghi sink từng message, crash (`SimulatedCrashError`) ngay khi `processed == crash_after_n` — **trước** vòng commit offset. Offset chỉ được commit (`max offset + 1` cho mỗi partition) sau khi cả batch chạy xong. Tombstone chỉ đếm `processed`, không gọi sink; append sink bỏ qua `op="d"`.

`run_crash_and_replay_proof` dùng broker và sink mới cho mỗi lượt, nạp 14 dòng `logix_cod_events.jsonl` vào topic `logix.public.cod_shipments` (6 partition). Kết quả với `crash_after_n=4`:

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 (rút gọn) |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| 2. Merge crash sau 4 + replay | 5 | 2.650.000 | `f5f29671…98fa56` (trùng golden) |
| 3. Append không crash (baseline) | 12 | 7.850.000 | `36500a95…b17a9` |
| 4. Append crash sau 4 + replay | 16 | 10.900.000 | `dee53df5…4b65b` |

Phân tích, tách hai nguồn sai số:

- **Sai số do kiểu sink append (không liên quan replay):** baseline đã có 12 dòng thay vì 5, vì file có 14 dòng = 12 sự kiện c/u (kể cả bản retry trùng LSN 109 của `LX-2002`) + 1 delete + 1 tombstone; append ghi cả 12 sự kiện c/u thành 12 dòng và không xóa được `LX-2003`. Chênh lệch 12 − 5 = 7 dòng, 7.850.000 − 2.650.000 = 5.200.000 đồng là do bản chất append.
- **Sai số tăng thêm do replay:** 16 − 12 = **4 dòng** (`replay_extra_rows = 4`), tăng 10.900.000 − 7.850.000 = 3.050.000 đồng. Đó chính là 4 message đầu (LSN 101–104: 500.000 + 850.000 + 1.200.000 + 500.000) đã ghi vào sink nhưng chưa commit offset, nên được đọc và ghi lại.
- **Merge** an toàn khi replay: upsert theo `shipment_id` với bảo vệ LSN đơn điệu và delete watermark, nên ghi lại 4 message cũ không đổi kết quả; số dòng, tổng tiền và SHA-256 trùng golden → `merge_matches_golden=True`, `append_corrupted=True`.

Kiểm tra thêm (edge test): crash sau 2 và sau 8 message, merge vẫn trùng golden SHA-256. Với `crash_after_n=8`, append chỉ dư 7 dòng (không phải 8) vì message thứ 8 là delete của `LX-2003`, append bỏ qua. Test: `-k m3` → 2/2 passed; `test_append_control_isolates_replayed_rows` passed.

### M4 — Replication Slot Hygiene

`run_slot_hygiene_drill`: tạo slot `logix_cod_slot`, `pause_connector`, ghi 12 sự kiện nhiễu (4096 byte mỗi sự kiện, bảng `audit_noise` không thuộc publication).

| Bước | Giá trị |
|---|---|
| Lag khi connector dừng | **50.918 byte** > ngưỡng 32.768 → `alert_triggered=True` |
| Phục hồi A: `resume_connector` + `emit_heartbeat` | lag = **0** (heartbeat ghi vào bảng thuộc publication, đẩy `confirmed_flush_lsn` vượt qua WAL nhiễu) |
| Phục hồi B: `drop_replication_slot` + `reclaim_wal` | retained WAL = **0** |

Heartbeat dùng khi vẫn cần giữ luồng CDC; drop slot chỉ dùng khi dừng CDC lâu dài vì sẽ mất vị trí đã đọc. Test: `-k m4` → 1/1 passed.

### M5 — Schema Evolution BACKWARD

`check_schema_evolution_backward` so schema ứng viên với bản mới nhất: trường mới `required=True` mà không có `default` → breaking; trường cũ đổi `type` → breaking. Chỉ đăng ký khi không có trường breaking.

| Schema | Kết quả |
|---|---|
| v1 baseline | chấp nhận, version 1 |
| v2 thêm `cod_fee_vnd` (default 0) | chấp nhận, version 2 |
| v3 thêm `customs_clearance_code` bắt buộc, không default | từ chối: `breaking_fields=["customs_clearance_code"]`, lý do "New required field … has no default" |
| v4 đổi `cod_amount_vnd` int → string | từ chối: `breaking_fields=["cod_amount_vnd"]`, lý do "changed type from 'int' to 'string'" |

Version không tăng khi bị từ chối (`registered_version=None`). Đây là bộ quy tắc giản lược, không phải toàn bộ quy tắc Avro/Schema Registry. Test: `-k m5` → 2/2 passed.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc, không chạy cụm thật:

- `docker-compose.yml`: Postgres 18 với `wal_level=logical` (bật logical decoding, tương ứng `wal_log` của engine) và `max_slot_wal_keep_size=2GB` (giới hạn WAL mà slot được giữ — chặn đúng sự cố M4 ở production). Kafka 4.3 chạy KRaft (`KAFKA_PROCESS_ROLES: broker,controller`), không có ZooKeeper.
- `debezium-postgres-connector.json`: `plugin.name=pgoutput`, `slot.name=logix_cod_slot`, `publication.name=logix_pub` + `table.include.list` (tương ứng `PUBLICATION_TABLES`), `tombstones.on.delete=true` (tombstone ở M1), `heartbeat.action.query` ghi `debezium_heartbeat` (heartbeat ở M4), `signal.data.collection` cho incremental snapshot kiểu DBLog, và SMT `EventRouter` với `table.field.event.key=aggregateid`, `route.by.field=aggregatetype`, topic `logix.outbox.event.${routedByValue}` — đúng các quy tắc tôi cài trong `route_outbox_event`.
- `dbt_fct_cod_settlement.sql`: `incremental_strategy='merge'` + `unique_key='shipment_id'` là phiên bản SQL của merge sink. `on_schema_change='append_new_columns'` khớp với tiến hóa schema kiểu thêm cột (v2) mà không làm hỏng bảng cũ. `where op is not null` loại tombstone trước, rồi `row_number()` theo `lsn desc` giữ bản mới nhất mỗi vận đơn, nên các bản ghi trùng do replay không nhân dòng.

## 4. Quyết định kỹ thuật

**Vị trí commit offset trong consumer (M3).** Đầu vào: danh sách message chưa commit; đầu ra: sink đã cập nhật và offset mới. Tôi chọn ghi sink trước, commit offset sau cùng, ngoài vòng lặp, và không dùng `finally`. Nếu commit trong `finally` hoặc commit trước khi ghi sink, lần crash sẽ làm mất 4 message (at-most-once) và merge sẽ thiếu dữ liệu. Đánh đổi: at-least-once chấp nhận ghi lặp, nên sink phải idempotent — merge theo khóa + LSN thì an toàn, append thì không. Ở production, tương đương là `enable.auto.commit=false` và commit thủ công sau khi sink xác nhận ghi; engine ở đây đơn giản hóa thành commit một lần cho cả batch.

## 5. Khó khăn và cách xử lý

- Máy chưa có pytest ở Python hệ thống (`No module named pytest`). Xử lý: tạo `.venv`, cài `lab/config/requirements.txt` (pytest 8.4.2), chạy lại toàn bộ lệnh bằng Python trong venv. `.venv/` đã nằm trong `.gitignore`.
- Tombstone có `value=None`, và trong `poll_ordered_by_lsn` nó được xếp cuối (khóa sort LSN = 10^9). Consumer phải kiểm tra `msg.value is None` trước khi đọc `op`; edge test `test_tombstone_only_batch_does_not_crash_consumer` xác nhận consumer vẫn commit offset cho batch chỉ có tombstone.
- Giải thích con số replay khi `crash_after_n=8`: số dòng dư là 7, không phải 8, vì message thứ 8 là delete — kiểm lại bằng cách in kết quả với n = 2, 4, 8.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---|---|
| M1 Delete Visibility | 15 | Đạt | 2/2 test m1, bảng mục M1 |
| M2 Transactional Outbox | 20 | Đạt | 3/3 test m2 |
| M3 Crash-and-Replay | 35 | Đạt cả hai tiêu chí | 2/2 test m3 + edge test append control; bảng 4 lượt |
| M4 Slot Hygiene | 15 | Đạt | 1/1 test m4 |
| M5 Schema BACKWARD | 15 | Đạt | 2/2 test m5 |

Không có mục nào chưa đạt theo test. Số test xanh không thay cho phần vấn đáp của TA.

Sử dụng AI: dùng Claude Code (Anthropic) để đọc repo, gợi ý code cho 7 TODO và soạn báo cáo này. Tôi tự kiểm chứng bằng: chạy `check_frozen.py`, smoke `template.py`, toàn bộ autograder/edge/frozen/content-scope test; in số liệu thật của M1–M5 (kể cả crash sau 2 và 8) để đối chiếu với bảng trong báo cáo. Log trong `lab/results` là output chạy thật, không sửa tay.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/references/docker/*`.
- Debezium documentation — PostgreSQL connector và Outbox Event Router (khái niệm tombstone, heartbeat, EventRouter).
- Không dùng code hoặc dữ liệu bên ngoài.
