-- Nạp forecast từ Parquet export trên MinIO (chạy sau init_forecast.sql). Credentials: infrastructure/clickhouse/config.xml.
-- insert_null_as_default = 0: NULL vào cột không Nullable sẽ báo lỗi thay vì âm thầm thành 0 / ''.
-- --multiquery dừng ở lỗi đầu tiên, nên lỗi nạp để bảng phục vụ giữ forecast cũ thay vì rỗng.

TRUNCATE TABLE olist_gold.monthly_forecast__new;
INSERT INTO olist_gold.monthly_forecast__new SELECT * FROM s3('http://minio:9000/lakehouse/exports/gold/monthly_forecast/*.parquet', 'Parquet') SETTINGS insert_null_as_default = 0;

-- s3() khớp 0 file vẫn nạp 0 dòng mà không lỗi (s3_throw_on_zero_files_match = 0 mặc định), nên chặn trước EXCHANGE.
SELECT throwIf(count() = 0, 'monthly_forecast__new is empty: no forecast Parquet loaded') FROM olist_gold.monthly_forecast__new FORMAT Null;

EXCHANGE TABLES olist_gold.monthly_forecast__new AND olist_gold.monthly_forecast;
