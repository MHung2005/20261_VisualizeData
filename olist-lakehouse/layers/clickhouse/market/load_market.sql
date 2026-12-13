-- Reload ClickHouse serving tables from Spark Parquet exports on MinIO (chạy sau init_gold.sql).
-- MinIO credentials: không ghi ở đây. infrastructure/clickhouse/config.xml (<s3><minio>) gắn
-- MINIO_ROOT_USER / MINIO_ROOT_PASSWORD của container cho mọi URL bắt đầu bằng http://minio:9000/.
-- insert_null_as_default = 0: NULL vào cột không Nullable sẽ báo lỗi thay vì âm thầm thành 0 / ''.
-- Nạp vào <t>__new, chỉ EXCHANGE sang bảng phục vụ khi cả 8 bảng nạp xong. --multiquery dừng ở lỗi đầu tiên,
-- nên lỗi giữa chừng để bảng phục vụ giữ dữ liệu cũ thay vì rỗng.
-- s3() khớp 0 file vẫn nạp 0 dòng mà không lỗi (s3_throw_on_zero_files_match = 0 mặc định), nên throwIf chặn __new rỗng.

TRUNCATE TABLE olist_gold.report_period__new;
INSERT INTO olist_gold.report_period__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/report_period/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.report_period__new is empty: no Parquet loaded') FROM olist_gold.report_period__new FORMAT Null;

TRUNCATE TABLE olist_gold.fact_order_summary__new;
INSERT INTO olist_gold.fact_order_summary__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/fact_order_summary/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.fact_order_summary__new is empty: no Parquet loaded') FROM olist_gold.fact_order_summary__new FORMAT Null;

TRUNCATE TABLE olist_gold.fact_item_sales__new;
INSERT INTO olist_gold.fact_item_sales__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/fact_item_sales/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.fact_item_sales__new is empty: no Parquet loaded') FROM olist_gold.fact_item_sales__new FORMAT Null;

TRUNCATE TABLE olist_gold.dim_date__new;
INSERT INTO olist_gold.dim_date__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/dim_date/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.dim_date__new is empty: no Parquet loaded') FROM olist_gold.dim_date__new FORMAT Null;

TRUNCATE TABLE olist_gold.dim_state__new;
INSERT INTO olist_gold.dim_state__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/dim_state/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.dim_state__new is empty: no Parquet loaded') FROM olist_gold.dim_state__new FORMAT Null;

TRUNCATE TABLE olist_gold.dim_category__new;
INSERT INTO olist_gold.dim_category__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/dim_category/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.dim_category__new is empty: no Parquet loaded') FROM olist_gold.dim_category__new FORMAT Null;

TRUNCATE TABLE olist_gold.dim_seller__new;
INSERT INTO olist_gold.dim_seller__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/dim_seller/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.dim_seller__new is empty: no Parquet loaded') FROM olist_gold.dim_seller__new FORMAT Null;

TRUNCATE TABLE olist_gold.dim_customer_profile__new;
INSERT INTO olist_gold.dim_customer_profile__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/dim_customer_profile/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;
SELECT throwIf(count() = 0, 'olist_gold.dim_customer_profile__new is empty: no Parquet loaded') FROM olist_gold.dim_customer_profile__new FORMAT Null;

EXCHANGE TABLES olist_gold.report_period__new AND olist_gold.report_period;
EXCHANGE TABLES olist_gold.fact_order_summary__new AND olist_gold.fact_order_summary;
EXCHANGE TABLES olist_gold.fact_item_sales__new AND olist_gold.fact_item_sales;
EXCHANGE TABLES olist_gold.dim_date__new AND olist_gold.dim_date;
EXCHANGE TABLES olist_gold.dim_state__new AND olist_gold.dim_state;
EXCHANGE TABLES olist_gold.dim_category__new AND olist_gold.dim_category;
EXCHANGE TABLES olist_gold.dim_seller__new AND olist_gold.dim_seller;
EXCHANGE TABLES olist_gold.dim_customer_profile__new AND olist_gold.dim_customer_profile;
