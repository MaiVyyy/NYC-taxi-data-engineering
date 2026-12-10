# 🚕 Nền tảng dữ liệu NYC Taxi trên Google Cloud
### Batch Processing · Streaming CDC · Data Modeling · Data Quality · Analytics

Dự án xây dựng nền tảng dữ liệu trên Google Cloud để xử lý dữ liệu lịch sử NYC Yellow Taxi và Green Taxi, đồng thời thử nghiệm luồng CDC từ hệ thống giao dịch PostgreSQL mô phỏng. Hai luồng dữ liệu được chuẩn hóa và hợp nhất vào BigQuery Gold Mart theo mô hình Star Schema, sau đó khai thác trên Looker Studio.

> **Phạm vi cần hiểu đúng:** Batch xử lý dữ liệu lịch sử TLC với quy mô hơn 212 triệu bản ghi sau làm sạch. Streaming là phần Proof of Concept (PoC), sử dụng dữ liệu giao dịch mô phỏng với quy mô kiểm thử vài trăm sự kiện; không đại diện cho một hệ thống streaming production ở quy mô lớn.

---

## 📌 Tổng quan dự án

| Hạng mục | Mô tả |
|---|---|
| Mục tiêu | Xây dựng pipeline dữ liệu trên Google Cloud, từ thu thập, xử lý, kiểm tra chất lượng đến mô hình hóa và trực quan hóa |
| Kiến trúc | Medallion Architecture kết hợp Batch Processing và Streaming CDC |
| Dữ liệu Batch | NYC TLC Yellow Taxi và Green Taxi |
| Dữ liệu Streaming | CDC từ Cloud SQL PostgreSQL mô phỏng |
| Quy mô Batch | Hơn 212 triệu bản ghi trong `stg_taxi_trips_clean` |
| Phạm vi thời gian | 2021 – 05/2026 |
| Nền tảng phân tích | BigQuery Gold Mart – Star Schema |
| Công cụ điều phối | Cloud Composer (Apache Airflow) |
| Công cụ xử lý | PySpark trên Dataproc Serverless; Apache Beam trên Dataflow |
| Kiểm soát chất lượng | Great Expectations và dbt tests |
| Trực quan hóa | Looker Studio |


![Tổng quan NYC Taxi Dashboard](images/dashboard.png)

## 📖 1. Bài toán và thách thức

Dự án tập trung giải quyết các vấn đề thường gặp trong một nền tảng dữ liệu:

- **Tích hợp nhiều nguồn và định dạng:** dữ liệu chuyến đi được cung cấp dưới dạng Parquet theo tháng; dữ liệu khu vực, thời tiết, ngày lễ và dữ liệu CDC có cấu trúc khác nhau.
- **Xử lý dữ liệu quy mô lớn:** hơn 212 triệu bản ghi Batch đòi hỏi xử lý phân tán, tổ chức lưu trữ theo phân vùng và tối ưu phạm vi truy vấn.
- **Đảm bảo chất lượng dữ liệu:** cần phát hiện bản ghi sai thời gian, khu vực, quãng đường hoặc giá trị tài chính trước khi đưa vào lớp phân tích.
- **Hợp nhất Batch và Realtime:** hai nguồn không có business key chung. Một chuyến có thể được ghi nhận ở cả hai nguồn; luồng CDC còn có INSERT, UPDATE và DELETE nên không thể cộng trực tiếp các bản ghi.
- **Vận hành có khả năng khôi phục:** pipeline cần hỗ trợ retry và xử lý lại dữ liệu, đồng thời hạn chế ghi trùng khi chạy lại.

## 👨‍💻 Phần công việc đảm nhiệm

Dự án được thực hiện bởi 2 thành viên. Tôi phụ trách hai phần chính: xử lý dữ liệu Batch và triển khai luồng CDC ban đầu.

### 1. Batch Processing
- Sử dụng **Dataproc và PySpark** để xử lý dữ liệu, chuyển đổi từ Bronze sang Silver và lưu trữ trên Cloud Storage.
- Đưa dữ liệu từ Silver vào các bảng Staging trên **BigQuery**.
- Thiết lập kiểm tra chất lượng dữ liệu bằng **Great Expectations**, kiểm tra số lượng bản ghi, tính đầy đủ và tính hợp lệ của dữ liệu.
- Sử dụng **dbt** để xây dựng các mô hình chuyển đổi dữ liệu và tạo các bảng phân tích trong BigQuery Gold Mart.

### 2. Streaming CDC – Giai đoạn khởi tạo
- Thiết lập nguồn dữ liệu PostgreSQL trên **Cloud SQL** để mô phỏng hệ thống giao dịch.
- Cấu hình **Datastream** để ghi nhận các thay đổi dữ liệu (CDC) và lưu dữ liệu vào Cloud Storage dưới định dạng Avro.
- Sử dụng **Eventarc** để nhận sự kiện khi có tệp CDC mới được ghi vào Cloud Storage.
- Triển khai **Cloud Run Publisher** để nhận thông tin tệp CDC và gửi metadata lên Pub/Sub, phục vụ bước xử lý tiếp theo.

### 3. Phần công việc của thành viên còn lại
- Thu thập dữ liệu và xây dựng Data Lake trên Cloud Storage.
- Xây dựng luồng xử lý Realtime bằng **Pub/Sub và Dataflow**.
- Đưa dữ liệu Realtime vào BigQuery.
- Xây dựng mô hình dbt hợp nhất dữ liệu Batch và Realtime.
- Xây dựng dashboard trực quan hóa dữ liệu bằng **Looker Studio**.

> Các phần việc trên được phân chia theo trách nhiệm của từng thành viên và tích hợp thành nền tảng dữ liệu chung của dự án.

## 🏗️ 2. Kiến trúc hệ thống

Hệ thống được thiết kế với hai luồng xử lý độc lập. **Batch Pipeline** phục vụ xử lý dữ liệu lịch sử từ NYC TLC, trong khi **Streaming CDC Pipeline (PoC)** tiếp nhận các thay đổi dữ liệu từ PostgreSQL mô phỏng.

Dữ liệu từ hai luồng được chuẩn hóa và tích hợp tại BigQuery Gold Mart theo mô hình Star Schema, sau đó được sử dụng để xây dựng các báo cáo phân tích trên Looker Studio.

![NYC Taxi Data Engineering Architecture](images/architecture.png)

### Công nghệ sử dụng

| Nhóm | Công nghệ | Vai trò |
|---|---|---|
| Lưu trữ | Cloud Storage, BigQuery | Lưu dữ liệu Bronze/Silver, Staging, Realtime và Gold Mart |
| Xử lý Batch | PySpark, Dataproc Serverless | Chuẩn hóa, làm sạch, kết hợp và làm giàu dữ liệu |
| Điều phối | Cloud Composer, Apache Airflow | Lập lịch và điều phối các bước Batch |
| Streaming / CDC | Cloud SQL, Datastream, Eventarc, Cloud Run, Pub/Sub, Dataflow | Thu nhận và xử lý thay đổi dữ liệu từ PostgreSQL |
| Data Modeling | dbt | Xây dựng Staging, Mart, Fact, Dimension và Aggregate |
| Data Quality | Great Expectations, dbt tests | Kiểm tra chất lượng dữ liệu ở các giai đoạn |
| Đóng gói và triển khai | Docker, Artifact Registry, Cloud Run Jobs | Đóng gói và thực thi các tác vụ độc lập |
| Trực quan hóa | Looker Studio | Khai thác dữ liệu từ Gold Mart |

## 🧱 3. Tổ chức dữ liệu và mô hình phân tích

### 3.1. Các lớp dữ liệu

| Lớp | Công nghệ / đối tượng | Vai trò |
|---|---|---|
| Bronze | Cloud Storage | Lưu dữ liệu nguồn TLC ở dạng gần nguyên bản |
| Silver | Cloud Storage, Parquet | Chuẩn hóa schema, làm sạch, loại bản ghi không hợp lệ và làm giàu dữ liệu |
| Staging | BigQuery | Lưu dữ liệu đã xử lý để kiểm tra chất lượng và làm đầu vào cho dbt |
| Realtime | BigQuery | Lưu lịch sử sự kiện CDC và cung cấp view trạng thái mới nhất |
| Gold | BigQuery | Cung cấp mô hình dữ liệu phục vụ phân tích và dashboard |

### 3.2. Mô hình Gold Mart – Star Schema

| Nhóm | Bảng / thành phần | Vai trò |
|---|---|---|
| Fact | `fact_taxi_trips` | Lưu thông tin chuyến đi đã qua bước chuẩn hóa và hợp nhất |
| Dimension | Thời gian, vị trí, nhà cung cấp, loại dịch vụ, phương thức thanh toán, mã giá, thời tiết, ngày lễ | Cung cấp các chiều phân tích |
| Aggregate | `agg_revenue_by_date`, `agg_trips_by_day_of_week`, `agg_trips_by_zone_hour`, `agg_pickup_zone_map`, `agg_dropoff_zone_map`, `agg_weather_impact_weekly` | Tổng hợp trước các chỉ số phục vụ dashboard |

Fact được thiết kế với grain là **một chuyến taxi sau bước chuẩn hóa và đối sánh dữ liệu**. Bảng có các trường `record_source`, `source_trip_id` và `source_timestamp` để truy vết nguồn và thời điểm ghi nhận.

> **Lưu ý về khử trùng lặp:** Batch và Realtime không có business key chung. Dự án sử dụng surrogate key được tạo từ 9 thuộc tính nghiệp vụ và quy tắc ưu tiên nguồn để đối sánh. Vì một số thuộc tính tham gia tạo khóa như `trip_distance`, `fare_amount` và `total_amount` có thể thay đổi sau UPDATE, phương pháp này có giới hạn: cùng một chuyến có thể sinh khóa khác nếu các thuộc tính đó thay đổi. Vì vậy, không nên hiểu thiết kế hiện tại là bảo đảm nhận diện chính xác tuyệt đối mọi chuyến trùng giữa hai nguồn.

Các chỉ số dẫn xuất như thời lượng chuyến, doanh thu trên mỗi dặm và chuyến đi sân bay được chuẩn bị trong mô hình dữ liệu để hỗ trợ phân tích.

## ⚙️ 4. Triển khai pipeline

### 4.1. Batch Pipeline: Bronze → Silver → Staging → Gold

Batch Pipeline xử lý dữ liệu lịch sử TLC. DAG được tham số hóa theo năm, tháng và chế độ chạy, giúp lựa chọn kỳ dữ liệu cần xử lý mà không phải sửa mã nguồn.

#### Điều phối bằng Cloud Composer (Airflow)

Các bước chính của DAG:

| Bước | Công việc |
|---|---|
| Kiểm tra nguồn | Xác nhận dữ liệu của kỳ cần xử lý đã sẵn sàng |
| `ingest_bronze` | Thu thập dữ liệu nguồn vào Cloud Storage |
| `bronze_to_silver` | Dùng PySpark chuẩn hóa, làm sạch và làm giàu dữ liệu |
| `silver_to_staging` | Nạp dữ liệu từ Silver vào BigQuery Staging |
| `gx_validation` | Chạy kiểm tra chất lượng bằng Great Expectations |
| `dbt_run` | Thực thi các model dbt |
| `dbt_test` | Kiểm thử các model sau khi xây dựng |

![Cloud Composer DAG – Batch Pipeline](images/airflow_dag.png)

*Hình: DAG trên Cloud Composer thể hiện thứ tự thực thi và trạng thái các task của Batch Pipeline.*

#### Xử lý dữ liệu bằng PySpark

Trong bước Bronze → Silver, PySpark thực hiện:

- Chuẩn hóa schema giữa Yellow Taxi và Green Taxi; hợp nhất dữ liệu bằng `unionByName` để ghép cột theo tên.
- Loại bản ghi trùng và bản ghi không hợp lệ theo các điều kiện làm sạch được triển khai, bao gồm kiểm tra thời gian, quãng đường và giá trị tài chính.
- Làm giàu thông tin khu vực bằng **Broadcast Join** với Taxi Zone Lookup.
- Kết hợp dữ liệu thời tiết và ngày lễ.
- Ghi dữ liệu Parquet theo phân vùng năm/tháng.

#### Nạp dữ liệu vào BigQuery Staging

Spark BigQuery Connector được sử dụng để nạp dữ liệu từ Silver vào Staging. Chương trình hỗ trợ ba chế độ `validate`, `check` và `write`; đồng thời kiểm tra kỳ `year`, `month` đã tồn tại trước khi ghi nhằm hạn chế ghi trùng khi retry hoặc xử lý lại.

#### Kiểm soát chất lượng bằng Great Expectations

Great Expectations được chạy dưới dạng Cloud Run Job. Expectation Suite `taxi_trips_suite` có 8 điều kiện kiểm tra trên `stg_taxi_trips_clean`, tập trung vào:

- Quy mô dữ liệu, bao gồm điều kiện số dòng tối thiểu 200 triệu.
- Tính đầy đủ của các trường bắt buộc.
- Tính hợp lệ nghiệp vụ, chẳng hạn tháng trong khoảng 1–12, `trip_distance` lớn hơn 0 và `total_amount` lớn hơn 0.

Nếu bước validation thất bại, DAG dừng trước khi chạy dbt. Kết quả kiểm tra được lưu và hiển thị trong Data Docs.

![Great Expectations – Data Quality Validation](images/great_expectations.png)

*Hình: Kết quả kiểm tra chất lượng dữ liệu bằng Great Expectations.*

#### Mô hình hóa dữ liệu bằng dbt

Các model dbt được tổ chức theo ba nhóm:

1. **Staging:** chuẩn hóa dữ liệu đầu vào, chủ yếu sử dụng view.
2. **Mart:** xây dựng Dimension dạng table và Fact dạng incremental.
3. **Aggregate:** tạo các bảng tổng hợp phục vụ dashboard.

Dự án sử dụng `source()` và `ref()` để khai báo phụ thuộc giữa các model, từ đó tạo Data Lineage. Các kiểm thử gồm `not_null`, `unique` và `relationships` giữa Fact và Dimension.

dbt được đóng gói thành Docker image, đẩy lên Artifact Registry và thực thi bằng Cloud Run Jobs. Cloud Composer gọi các job thông qua `CloudRunExecuteJobOperator`, thay vì cài dbt trực tiếp trên Airflow worker.

![dbt Data Lineage](images/dbt_lineage.png)

*Hình: Quan hệ phụ thuộc giữa các model Staging, Mart và Aggregate trong dbt.*

### 4.2. Streaming Pipeline: CDC từ PostgreSQL (PoC)

Streaming Pipeline mô phỏng hệ thống giao dịch bằng Cloud SQL PostgreSQL. Chương trình tạo các sự kiện INSERT, UPDATE và DELETE để kiểm thử khả năng tiếp nhận và xử lý CDC.

```text
Cloud SQL PostgreSQL
    → Datastream
    → Cloud Storage (Avro)
    → Eventarc
    → Cloud Run (cdc-publisher)
    → Pub/Sub
    → Dataflow (Apache Beam)
    → BigQuery Realtime
```

| Thành phần | Vai trò |
|---|---|
| Cloud SQL PostgreSQL | Mô phỏng hệ thống OLTP; bật Logical Replication và publication cho các bảng theo dõi |
| Datastream | Thu nhận thay đổi từ PostgreSQL thông qua WAL |
| Cloud Storage (Avro) | Lưu tệp CDC trung gian |
| Eventarc | Nhận sự kiện Object Finalized khi tệp được ghi vào bucket |
| Cloud Run `cdc-publisher` | Nhận CloudEvent và gửi metadata của đối tượng lên Pub/Sub |
| Pub/Sub | Làm bộ đệm thông điệp giữa Cloud Run và Dataflow |
| Dataflow (Apache Beam) | Đọc Avro, phân tách sự kiện, chuẩn hóa schema và định tuyến bản ghi hợp lệ hoặc lỗi |

Cloud Run `cdc-publisher` chỉ gửi metadata như bucket, object và generation lên Pub/Sub; Dataflow chịu trách nhiệm đọc nội dung Avro và xử lý sự kiện.

#### Các bảng Realtime

| Đối tượng | Vai trò |
|---|---|
| `realtime_taxi_trips` | Bảng append-only lưu các sự kiện CDC, bao gồm INSERT, UPDATE và DELETE |
| `realtime_taxi_trips_latest` | View lựa chọn phiên bản mới nhất của từng chuyến và loại các chuyến có trạng thái cuối là xóa |
| `realtime_taxi_errors` | Dead Letter Table lưu thông tin sự kiện lỗi và giai đoạn phát sinh lỗi |

Tại thời điểm ghi nhận trong báo cáo dự án: 504 sự kiện CDC, 503 trạng thái hiện hành và 9 bản ghi lỗi. Đây là số liệu của lần kiểm thử, không phải số liệu vận hành liên tục.

### 4.3. Hợp nhất Batch và Realtime bằng dbt

Hai nguồn dữ liệu không có business key chung, vì vậy dự án sử dụng quy trình chuẩn hóa và đối sánh trước khi ghi vào Gold Mart.

| Bước | Model / thành phần | Xử lý |
|---|---|---|
| 1. Chuẩn hóa Realtime | `stg_realtime_taxi_trips` | Đọc từ view Latest, loại sự kiện DELETE, dùng `SAFE_CAST`, bổ sung các cột còn thiếu để thống nhất schema |
| 2. Tạo khóa đối sánh | Surrogate key | Dùng `dbt_utils.generate_surrogate_key` từ 9 thuộc tính nghiệp vụ; giữ `source_trip_id` để truy vết mã nguồn |
| 3. Hợp nhất | `int_taxi_trips_unified` | Dùng `UNION ALL`, sau đó `ROW_NUMBER()` theo `trip_id`, `source_priority` và `source_timestamp` |
| 4. Ghi Fact | `fact_taxi_trips` | Liên kết Dimension và ghi vào Gold Mart bằng incremental MERGE |

**Quy tắc ưu tiên dữ liệu được triển khai:**

- Chỉ xuất hiện ở Batch: giữ bản ghi Batch.
- Chỉ xuất hiện ở Realtime: giữ bản ghi Realtime.
- Xuất hiện ở cả hai: ưu tiên Batch.
- Có nhiều phiên bản Realtime: chọn phiên bản có `source_timestamp` mới nhất.

Quy tắc ưu tiên Batch được lựa chọn trong phạm vi PoC vì dữ liệu Batch đã đi qua các bước xử lý và kiểm tra chất lượng. Tuy nhiên, cách tiếp cận này có thể bỏ qua một bản Realtime mới hơn nếu bản ghi đó xuất hiện sau khi dữ liệu Batch đã được nạp. Đây là một giới hạn được ghi nhận trong thiết kế hiện tại.

## 🔍 5. Câu hỏi phân tích

Dữ liệu Gold Mart được sử dụng để trả lời các câu hỏi phân tích:

1. Số chuyến taxi thay đổi như thế nào theo ngày, tháng, giờ và ngày trong tuần?
2. Những khu vực đón và trả khách nào có nhu cầu cao?
3. Doanh thu, giá cước, quãng đường và thời lượng chuyến biến động ra sao?
4. Phân bố chuyến đi khác nhau như thế nào giữa các điều kiện thời tiết và giữa ngày lễ với ngày thường?
5. Dữ liệu Realtime được tích hợp như thế nào với dữ liệu lịch sử trong cùng mô hình phân tích?

## 📊 6. Kết quả nổi bật

### 6.1. Kết quả xử lý dữ liệu

- `stg_taxi_trips_clean` có hơn **212 triệu bản ghi** trong giai đoạn 2021 – 05/2026.
- Dữ liệu vượt qua các điều kiện kiểm tra được cấu hình trong Great Expectations.
- Các bước `dbt_run` và `dbt_test` hoàn tất thành công theo kết quả được ghi nhận trong báo cáo dự án.
- Gold Mart cung cấp Fact, Dimension và 6 bảng Aggregate phục vụ truy vấn và dashboard.

### 6.2. Một số chỉ số phân tích

| Chỉ số | Kết quả được ghi nhận |
|---|---:|
| Tổng số chuyến trên dashboard | ~212,3 triệu |
| Giá cước trung bình | 12,80 USD |
| Quãng đường trung bình | 1,87 dặm |
| Chuyến đi trong điều kiện trời quang | ~75,8% |
| Chuyến đi trong điều kiện mưa nhẹ | ~14,9% |
| Chuyến đi trong điều kiện giá lạnh | ~8,9% |

Các tỷ lệ thời tiết phản ánh phân bố chuyến đi theo nhóm điều kiện được sử dụng trong dự án; không được diễn giải thành quan hệ nhân quả giữa thời tiết và nhu cầu đi taxi.

### 6.3. Hiệu năng truy vấn

Gold Mart sử dụng ba cơ chế chính để hỗ trợ truy vấn:

- **Partitioning:** phân vùng Fact theo tháng dựa trên `pickup_date`.
- **Clustering:** tổ chức dữ liệu theo các trường `pickup_location_id`, `dropoff_location_id` và `service_type_id`.
- **Aggregate Tables:** chuẩn bị trước các chỉ số tổng hợp để dashboard không phải thực hiện lại toàn bộ phép nhóm trên bảng Fact lớn.

## 📈 7. Dashboard Looker Studio

Dashboard khai thác dữ liệu từ `fact_taxi_trips` và 6 bảng Aggregate, đồng thời hiển thị một số thông tin từ lớp Realtime.

Các nhóm nội dung chính:

1. **Tổng quan:** tổng số chuyến, doanh thu, giá cước và quãng đường trung bình; bộ lọc theo thời gian, thời tiết và nguồn dữ liệu.
2. **Nhu cầu theo thời gian:** xu hướng chuyến đi theo ngày, thời điểm cao điểm trong ngày và ngày trong tuần.
3. **Thời tiết và không gian:** phân bố chuyến theo điều kiện thời tiết; bản đồ khu vực đón và trả khách theo Taxi Zone.
4. **Realtime:** số trạng thái hiện hành và bảng Latest Realtime Trips để minh họa dữ liệu CDC đã được đưa vào BigQuery.

![NYC Taxi Dashboard trên Looker Studio](images/dashboard.png)


> Gold Mart là lớp phân tích hợp nhất dữ liệu Batch và Realtime. Vì vậy, các chỉ số trên dashboard cần được hiểu là kết quả từ mô hình hợp nhất, không phải toàn bộ đều là số liệu riêng của Batch. Quy mô Streaming trong dự án hiện ở mức PoC.

## 🛡️ 8. Chất lượng dữ liệu, độ tin cậy và tối ưu

| Mục tiêu | Cách triển khai |
|---|---|
| Chất lượng dữ liệu | Làm sạch bằng PySpark → Great Expectations tại Staging → dbt tests tại lớp mô hình |
| Hạn chế ghi trùng | Kiểm tra kỳ dữ liệu trước khi ghi; sử dụng incremental MERGE cho Fact |
| Khả năng khôi phục | DAG hỗ trợ retry và xử lý lại theo tham số kỳ dữ liệu |
| Xử lý sự kiện lỗi | Dead Letter Table `realtime_taxi_errors` cho luồng CDC |
| Giám sát | Airflow UI, Dataproc Batch history, Cloud Run Jobs, Dataflow Console, Pub/Sub metrics, Cloud Logging, Data Docs và kết quả dbt tests |
| Hiệu năng | Broadcast Join, Incremental model, Partitioning, Clustering và Aggregate Tables |
| Khả năng mở rộng | Sử dụng các dịch vụ quản lý/serverless như Dataproc Serverless, Cloud Run, Pub/Sub và BigQuery |
| Bảo mật | Service Account riêng theo nguyên tắc Least Privilege; Cloud Run xác thực bằng Service Account; lưu trữ image trên Artifact Registry |

## ⚠️ 9. Hạn chế và hướng phát triển

### Hạn chế hiện tại

- **Streaming ở mức PoC:** dữ liệu được tạo từ PostgreSQL mô phỏng và quy mô kiểm thử chỉ vài trăm sự kiện; chưa đánh giá khả năng chịu tải ở quy mô production.
- **Giới hạn của surrogate key:** khóa được tạo từ 9 thuộc tính, trong đó có các giá trị có thể thay đổi sau UPDATE như `trip_distance`, `fare_amount` và `total_amount`. Điều này có thể khiến một chuyến sinh ra khóa khác giữa các phiên bản.
- **Quy tắc ưu tiên nguồn:** luôn ưu tiên Batch có thể không phù hợp nếu dữ liệu Realtime mới hơn hoặc chính xác hơn được ghi nhận sau đó.
- **Data Quality:** bộ expectation hiện tập trung vào các điều kiện tổng quát; chưa bao phủ đầy đủ kiểm tra phân phối, freshness và bất thường dữ liệu.
- **Data Governance và cảnh báo:** quản trị dữ liệu và cơ chế cảnh báo tự động chưa được triển khai đầy đủ.

### Hướng phát triển

- Nghiên cứu khóa nhận diện ổn định hơn hoặc xây dựng cơ chế matching riêng cho hai nguồn không có business key chung.
- Bổ sung kiểm tra tỷ lệ NULL, phân phối giá trị, tính duy nhất, độ trễ dữ liệu và biến động số bản ghi giữa các kỳ.
- Xây dựng cảnh báo tự động khi DAG, Cloud Run Job, Dataflow hoặc kiểm tra chất lượng dữ liệu thất bại.
- Mở rộng thử nghiệm Streaming với tải lớn hơn và đánh giá độ trễ đầu-cuối, khả năng xử lý trùng lặp và khả năng phục hồi.
- Kết nối thêm dữ liệu vận hành thực tế và nghiên cứu ứng dụng Machine Learning để dự báo nhu cầu.

## 🎓 10. Kiến thức và kỹ năng thể hiện qua dự án

- **Data Architecture:** Medallion Architecture, phân tách Batch và Streaming, Star Schema.
- **Data Processing:** Python, PySpark, Apache Spark, Apache Beam.
- **Cloud Data Platform:** Cloud Storage, BigQuery, Dataproc Serverless, Cloud Composer.
- **Workflow Orchestration:** Apache Airflow, DAG tham số hóa, retry và xử lý lại dữ liệu.
- **Data Quality:** Great Expectations, dbt tests, Dead Letter Pattern.
- **CDC & Streaming:** Datastream, Eventarc, Cloud Run, Pub/Sub, Dataflow.
- **Data Modeling:** dbt, Fact, Dimension, Aggregate, incremental MERGE, Data Lineage.
- **Query Optimization:** Partitioning, Clustering, Broadcast Join.
- **Container & IAM:** Docker, Artifact Registry, Cloud Run Jobs, Service Account và Least Privilege.

