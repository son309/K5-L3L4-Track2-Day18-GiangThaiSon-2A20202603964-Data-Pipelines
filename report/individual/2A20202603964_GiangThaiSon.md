# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: **Giang Thái Sơn**.
- MSSV: **2A20202603964**.
- Khóa / level / track: **K5 / L3L4 / Track2**, Day18.
- Repo bài nộp: [K5-L3L4-Track2-Day18-GiangThaiSon-2A20202603964-Data-Pipelines](https://github.com/son309/K5-L3L4-Track2-Day18-GiangThaiSon-2A20202603964-Data-Pipelines).
- Nhánh bài nộp: `main`.
- Commit code và bằng chứng: [`5460562677ad0410b6316e11f28615aae9bc19e9`](https://github.com/son309/K5-L3L4-Track2-Day18-GiangThaiSon-2A20202603964-Data-Pipelines/commit/5460562677ad0410b6316e11f28615aae9bc19e9).
- Commit chứa báo cáo: tra bằng `git log -1 --format=%H -- report/individual/2A20202603964_GiangThaiSon.md` sau khi checkout bài nộp.
- Môi trường đã chạy: Windows 11, Python **3.13.2**, virtual environment `.venv`, pytest **8.4.2** theo requirements.

Báo cáo này được Codex hỗ trợ soạn từ code và kết quả lệnh đã thực thi trong workspace. Phạm vi AI hỗ trợ và phần người học cần tự xác nhận được công khai tại mục 6.

## 2. Tóm tắt cách làm

Bài thực hiện đủ bảy hàm trong [lab/src/template.py](../../lab/src/template.py), theo năm milestone. M1 dùng WAL mô phỏng để so sánh lịch sử CDC với kết quả polling hiện tại. M2 ghi vận đơn và outbox trong cùng transaction, sau đó chuyển outbox thành message có topic, key và headers theo contract. M3 đọc sự kiện CDC vào sink theo hai cách merge và append, chủ động gây crash trước commit offset rồi replay. M4 kiểm tra WAL bị giữ khi connector dừng và hai cách xử lý. M5 chỉ đăng ký schema tương thích với các quy tắc BACKWARD giản lược của đề.

M1, M2 và M3 là các thí nghiệm riêng; M3 nạp trực tiếp file sự kiện CDC được cấp, không sử dụng payload outbox của M2 làm CDC envelope. Mỗi lượt đối chứng M3 có broker và sink mới để không dùng chung dữ liệu hoặc offset.

Source database dùng SQLite trong RAM; WAL, replication slot, broker Kafka và Schema Registry đều là mô phỏng cục bộ. Kết quả dưới đây không chứng minh đã triển khai PostgreSQL, Kafka, Debezium hoặc dbt thật, cũng không chứng minh transaction phân tán hay exactly-once trên production.

## 3. Kết quả và bằng chứng

### 3.1. Lệnh và kết quả tổng hợp

Các lệnh được chạy từ root repo bằng Python trong `.venv`:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests -v
```

| Kiểm tra | Kết quả thực tế | Bằng chứng |
|---|---|---|
| FROZEN | 17/17 file khớp manifest | [frozen.txt](../../lab/results/frozen.txt) |
| Smoke | Hoàn tất, không crash | [smoke.txt](../../lab/results/smoke.txt) |
| Core M1–M5 | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Edge cases và FROZEN | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Toàn bộ bộ kiểm thử | 33 passed, có tên từng test | [pytest-all.txt](../../lab/results/pytest-all.txt) |

Số 33 gồm 10 core, 5 edge cases, 13 kiểm tra FROZEN và 5 kiểm tra phạm vi/tài liệu. Đây là các cách chọn test có phần trùng nhau; không cộng 10 + 18 + 33 thành số test độc lập.

Số liệu M1, M3, M4, M5 và kiểm tra bổ sung nằm trong [run-evidence.json](../../lab/results/run-evidence.json). Trường `environment.template_sha256` gắn kết quả với nội dung `template.py` đã chạy; SHA-256 của code là:

```text
299d5ce9fc38b078b33e81d2882a9e1f41afc4ef8d2f771a979fab761eba8503
```

### 3.2. M1 — Delete Visibility

Hàm `run_delete_visibility_drill` tạo replication slot tại LSN 0 trước khi nạp 10 vận đơn. Vận đơn `LX-HOP-001` được cập nhật lần lượt qua `IN_TRANSIT`, `DELIVERY_FAILED`, `COD_COLLECTED`; sau đó xóa cứng `LX-DEL-001`.

Batch trả về 9 vận đơn và không còn `LX-DEL-001`. Trường `batch_saw_delete` bằng `false`; `batch_saw_intermediate_failed` cũng bằng `false` vì batch chỉ giữ trạng thái cuối của `LX-HOP-001`. CDC trả về đúng một delete event có `op="d"`, `after=null`, `before.shipment_id="LX-DEL-001"`, và đúng một tombstone có `value=null`. Lịch sử trạng thái ghi nhận là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Kết luận trong phạm vi thí nghiệm: truy vấn trạng thái hiện tại không giữ đủ lịch sử thay đổi; CDC giữ được trạng thái trung gian và sự kiện xóa. Tombstone được kiểm tra trước khi truy cập payload để tránh lỗi truy cập `None`.

Tự chạy lại riêng M1 bằng `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v`. Hai test M1 đều PASSED trong [log toàn bộ](../../lab/results/pytest-all.txt); dữ liệu chi tiết ở khóa `m1` của file bằng chứng.

### 3.3. M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` bao hai lần ghi trong `with db.transaction()`. Nếu `fail_after_order=True`, hàm ném `RuntimeError` ngay sau ghi vận đơn và trước ghi outbox; transaction ngoài rollback các thay đổi. Khi thành công, outbox có `aggregatetype="Shipment"`, `aggregateid=shipment_id`, mã sự kiện, loại sự kiện và payload vận đơn.

Hàm `route_outbox_event` tạo topic `{topic_prefix}.outbox.event.{aggregatetype}`, chuyển `aggregateid` thành Kafka key dạng chuỗi, parse payload JSON nếu cần và giữ `event_id`, `event_type` trong headers. Cùng key vào cùng partition của broker mô phỏng, giúp giữ thứ tự sự kiện của một vận đơn trong partition đó.

Ba test M2 đều PASSED: ghi thành công có một vận đơn và một outbox; tiêm lỗi giữa hai lần ghi làm cả hai bảng rỗng; ba sự kiện cùng vận đơn vào cùng partition, đúng thứ tự trạng thái. Kiểm tra bổ sung gây trùng ID outbox khi đã có một bản ghi trước đó cũng xác nhận vận đơn mới và WAL mới được rollback, còn dữ liệu cũ được giữ. Router được kiểm tra thêm với payload dạng dictionary, key số và prefix tùy chỉnh.

Tự chạy lại bằng `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v`. Bằng chứng là các test M2 trong [pytest-all.txt](../../lab/results/pytest-all.txt) và phần `additional_checks` trong [run-evidence.json](../../lab/results/run-evidence.json).

### 3.4. M3 — Crash-and-Replay Proof

Consumer lấy message bằng `poll_ordered_by_lsn`. Với `op` thuộc `c/u/r`, sink merge gọi upsert, sink append gọi insert; delete chỉ tác động đến sink merge. Tombstone được tính vào số message đã xử lý và offset nhưng không ghi sink. Khi đã xử lý đủ số message cần tiêm lỗi, hàm ném `SimulatedCrashError` trước khi commit offset của bất kỳ partition nào.

Sau một batch thành công, consumer commit offset lớn nhất đã xử lý cộng 1 cho từng partition. Sink đã ghi trước offset, nên crash có thể khiến message được đọc lại; merge sử dụng khóa vận đơn và LSN guard có sẵn trong engine để chịu được replay.

Bốn lượt đối chứng với cùng dữ liệu đầu vào và `crash_after_n=4` cho kết quả:

| Lượt chạy | Số dòng | Tổng COD (VND) | Đối chiếu |
|---|---:|---:|---|
| Golden: merge không crash | 5 | 2.650.000 | Kết quả chuẩn |
| Merge crash rồi replay | 5 | 2.650.000 | Khớp count, tổng COD và SHA-256 với golden |
| Append không crash | 12 | 7.850.000 | Đối chứng riêng cho append |
| Append crash rồi replay | 16 | 10.900.000 | Tăng 4 dòng và 3.050.000 VND so với append không crash |

SHA-256 của từng kết quả:

```text
Golden và merge replay:
f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56

Append không crash:
36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9

Append crash/replay:
dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b
```

`merge_matches_golden=true`, `append_corrupted=true`, `replay_extra_rows=4`. Append đã có nhiều dòng hơn merge ngay cả khi không crash, vì append giữ các lần cập nhật và bản retry có sẵn, đồng thời không xóa dòng cũ khi gặp delete. Vì vậy phần sai lệch tăng thêm do replay phải so 16 với 12 dòng, và 10.900.000 với 7.850.000 VND; không quy toàn bộ chênh lệch giữa append và merge cho crash.

Kiểm tra bổ sung đã tiêm crash lần lượt tại từng vị trí từ 1 đến 14 message, kể cả tombstone. Mỗi lần đều xác nhận các offset vẫn bằng 0 ngay sau crash, replay đọc lại 14 message và checksum merge khớp golden; gọi consumer thêm lần nữa sau khi commit thành công trả về 0 message.

Tự chạy lại hai test core M3 bằng `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v`. Có thể xem trực tiếp bốn lượt đối chứng từ root bằng:

```powershell
.\.venv\Scripts\python.exe -c "import sys,json; sys.path.insert(0,'lab/src'); import template; print(json.dumps(template.run_crash_and_replay_proof(), indent=2))"
```

Bằng chứng: hai test M3 và các test edge tương ứng trong [pytest-all.txt](../../lab/results/pytest-all.txt), cùng khóa `m3` và `additional_checks` trong [run-evidence.json](../../lab/results/run-evidence.json).

### 3.5. M4 — Replication Slot Hygiene

Hàm `run_slot_hygiene_drill` tạo slot `logix_cod_slot`, pause connector, rồi ghi 12 noise event với `bytes_each=4096`. Noise không thuộc publication nhưng vẫn làm tăng WAL cần giữ trong mô phỏng.

| Thời điểm | Kết quả |
|---|---:|
| Lag khi connector pause | 50.918 byte |
| Ngưỡng cảnh báo | 32.768 byte |
| Cảnh báo | `true` |
| Lag sau resume và heartbeat | 0 byte |
| WAL còn giữ sau drop slot và reclaim | 0 byte |

Heartbeat sau khi connector hoạt động lại giúp tiến vị trí xác nhận qua WAL đã phát sinh. Drop slot được dùng cho trường hợp chấm dứt lượt CDC đó, vì bỏ slot cũng bỏ điểm tiếp tục do slot quản lý; đây không phải thao tác thay thế resume cho mọi tình huống.

Tự chạy lại bằng `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v`. Test M4 PASSED trong [pytest-all.txt](../../lab/results/pytest-all.txt); số liệu ở khóa `m4` của file bằng chứng.

### 3.6. M5 — Schema Evolution BACKWARD

Hàm `check_schema_evolution_backward` lấy schema mới nhất của subject. Nếu chưa có phiên bản, đăng ký schema đầu tiên. Với các phiên bản sau, hàm đối chiếu field theo tên: trường mới bắt buộc nhưng thiếu khóa `default` hoặc trường cũ đổi `type` đều bị từ chối; schema bị từ chối không được đăng ký.

| Schema thử | Tương thích | Version được đăng ký | Lý do |
|---|---|---:|---|
| v1 baseline | Có | 1 | Chưa có schema trước |
| v2 thêm trường có default | Có | 2 | `cod_fee_vnd` có default 0 |
| v3 thêm trường bắt buộc thiếu default | Không | Không có | `customs_clearance_code` thiếu default |
| v4 đổi kiểu dữ liệu | Không | Không có | `cod_amount_vnd` đổi từ `int` sang `string` |

Registry cuối cùng có đúng hai phiên bản. Đây là bộ quy tắc BACKWARD giản lược theo contract của lab, không bao phủ toàn bộ quy tắc tương thích của Avro hay Schema Registry thực tế.

Tự chạy lại bằng `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v`. Hai test M5 PASSED trong [pytest-all.txt](../../lab/results/pytest-all.txt); chi tiết `reasons` và `breaking_fields` nằm ở khóa `m5` của file bằng chứng.

### 3.7. S1 — Đối chiếu cấu hình Docker/dbt

Phần này chỉ đọc cấu hình tham khảo được cấp, không khởi động hoặc nghiệm thu stack thật và không tính điểm cộng.

Trong [docker-compose.yml](../../docs/references/docker/docker-compose.yml), Kafka được cấu hình KRaft với vai trò `broker,controller`; PostgreSQL có `wal_level=logical`, `max_replication_slots=10` và `max_slot_wal_keep_size=2GB`. Trong [connector JSON](../../docs/references/docker/debezium-postgres-connector.json), `topic.prefix=logix`, `plugin.name=pgoutput`, `slot.name=logix_cod_slot`, `publication.name=logix_pub`, `tombstones.on.delete=true`; cấu hình còn có heartbeat query và `signal.data.collection=public.debezium_signal`. Publication giới hạn bảng được phát sự kiện, còn slot quản lý vị trí xác nhận; trong engine, hai vai trò này lần lượt được mô phỏng bằng `PUBLICATION_TABLES` và bảng `replication_slots`.

SMT `EventRouter` trong file tham khảo dùng `aggregateid` làm key, `aggregatetype` để chọn topic và predicate để chỉ áp dụng cho topic outbox. Điều này tương ứng quy tắc định tuyến của M2, trong khi M1/M3 đọc CDC envelope của vận đơn.

Ba câu giải thích [model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql):

1. `on_schema_change='append_new_columns'` thể hiện lựa chọn thêm cột mới cho mô hình incremental khi cấu trúc nguồn mở rộng, không thay thế việc kiểm tra tương thích schema.
2. Điều kiện `where op is not null` loại tombstone trước bước xếp hạng, vì tombstone không có payload nghiệp vụ để chọn làm trạng thái vận đơn.
3. `row_number()` nhóm theo `shipment_id`, ưu tiên `lsn` rồi `ts_ms` lớn nhất và lấy `rn=1` để chọn sự kiện mới nhất trước merge; delete trong model tham khảo được biểu diễn bằng `is_deleted`, khác với xóa vật lý ở sink M3.

## 4. Quyết định kỹ thuật

Quyết định chính là ghi sink trước và chỉ commit offset sau khi xử lý xong cả batch. Đầu vào là các message chưa commit; đầu ra là dữ liệu sink đã cập nhật cùng offset tiếp theo của từng partition. Nếu ghi sink lỗi hoặc tiêm crash giữa batch, code thoát trước vòng commit nên broker vẫn giữ offset cũ, cho phép đọc lại.

Đánh đổi là một phần công việc đã ghi sink có thể bị thực hiện lại. Merge giảm tác động bằng primary key `shipment_id`, LSN guard và watermark xóa sẵn có trong engine; append không có tính lặp lại an toàn nên làm tăng dòng và tổng COD. Đây là at-least-once kết hợp sink idempotent trong mô phỏng, không phải transaction nguyên tử chung giữa Kafka và một database độc lập.

Offset được tổng hợp bằng giá trị lớn nhất trên từng partition, thay vì lấy offset của message cuối cùng duyệt qua, vì thứ tự LSN toàn cục và offset cục bộ là hai khái niệm khác nhau. Bốn lượt đối chứng dùng broker/sink mới giúp tách ảnh hưởng của replay khỏi đặc điểm lưu lịch sử của append.

## 5. Khó khăn và cách xử lý

Trở ngại môi trường đã gặp là lần đầu cài requirements trong `.venv` thất bại do kết nối mạng bị chặn với thông báo `WinError 10013`. Sau khi chạy lại cài đặt qua quyền mạng được công cụ cho phép, pytest 8.4.2 được cài thành công. Môi trường Python hệ thống đang có pytest 7.4.3, nên các lần chạy dùng trực tiếp `.venv\Scripts\python.exe` để tránh dùng nhầm dependency.

Các trường hợp cần xử lý trong thuật toán là tombstone không có payload, replay của trạng thái cũ và delete, và sai lệch append vốn đã tồn tại trước crash. Chúng được xử lý bằng nhánh kiểm tra `value is None`, dùng các phương thức merge/delete có LSN guard của engine, và thêm lượt append baseline. Đây là các trường hợp đã chủ động kiểm tra; không mô tả chúng thành lỗi chạy thực tế nếu không có log lỗi tương ứng.

Các lần kiểm thử sau triển khai đều thành công như bảng mục 3.1. Engine, test, raw-data và manifest FROZEN được giữ nguyên; kết quả kiểm tra FROZEN là 17/17.

## 6. Tự đánh giá và sử dụng AI

| Checkpoint | Bằng chứng kỹ thuật hiện có | Khung điểm rubric |
|---|---|---:|
| CP0 | `.venv`, smoke chạy được, FROZEN OK | Chuẩn bị |
| CP1 / M1 | Batch và CDC khác nhau đúng yêu cầu; 2 test core pass | 15 |
| CP2 / M2 | Atomic write, rollback và keyed routing; 3 test core pass | 20 |
| CP3 / M3 | Đủ bốn lượt đối chứng, merge khớp golden và append tăng do replay; 2 test core pass | 35 |
| CP4 / M4 | Lag vượt ngưỡng, heartbeat và drop/reclaim về 0; 1 test core pass | 15 |
| CP5 / M5 | Chấp nhận v1/v2, từ chối v3/v4, không tăng version khi bị từ chối; 2 test core pass | 15 |

Code và bằng chứng chạy đáp ứng các hành vi kỹ thuật được kiểm tra trong M1–M5. Bảng điểm là khung đối chiếu rubric, không phải điểm TA đã xác nhận; 33 test pass không thay thế kiểm tra code, vấn đáp và điều kiện tác giả bài làm.

**Công cụ AI:** OpenAI Codex. Theo yêu cầu của người học, Codex đã hỗ trợ đọc đề, triển khai bảy hàm, thiết lập môi trường, thực thi lệnh kiểm thử, lưu output, tổng hợp số liệu và soạn báo cáo này. Log được ghi từ stdout/stderr của chương trình; số liệu JSON được lấy khi gọi các hàm đã triển khai, không sửa tay thành kết quả mong muốn. Người học đã xác nhận họ tên/MSSV dùng theo tên repo.

**Phần chưa xác nhận:** chưa có bằng chứng trong phiên này rằng người học đã tự chạy lại các lệnh, tự viết phần giải thích hoặc hoàn thành vấn đáp. Quy định AI trong [RULES.md](../../docs/RULES.md) yêu cầu người học tự kiểm chứng và không dùng AI viết báo cáo thay; vì vậy báo cáo công khai đầy đủ phạm vi hỗ trợ, không tự nhận đây là nội dung do người học độc lập viết. Người học cần đọc, tự kiểm tra, điều chỉnh bằng diễn giải của mình và đối chiếu yêu cầu với coach/TA trước khi dùng làm bài nộp chính thức.

Phần S1 chỉ được đối chiếu qua file, chưa có log vận hành stack thật. Chưa có xác nhận nộp link LMS; push GitHub và nộp LMS là hai bước riêng.

## 7. Tài liệu tham khảo

Không dùng lời giải supporter hoặc nguồn ngoài để tạo số liệu. Nguồn nội bộ đã đối chiếu:

- [README của đề](../../README.md).
- [Student guide](../../docs/student_guide.md), [exercises](../../docs/exercises.md), [checkpoints](../../docs/CHECKPOINTS.md).
- [Rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [hướng dẫn nộp](../../docs/SUBMISSION.md).
- [Engine được cấp](../../lab/src/pipeline_engine.py), [core tests](../../lab/tests/autograder/test_lab.py), [edge cases](../../lab/tests/test_edge_cases.py).
- [Dữ liệu seed](../../lab/raw-data/logix_shipments_seed.json), [sự kiện CDC](../../lab/raw-data/logix_cod_events.jsonl), [schema versions](../../lab/raw-data/schema_versions.json).
- [Phạm vi mô phỏng](../../docs/references/README.md) và ba file Docker/connector/dbt dẫn tại mục 3.7.
