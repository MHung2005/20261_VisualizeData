-- ClickHouse serving schema cho forecast ML (docs/ML_FORECASTING_DESIGN.md §5).
-- Nhánh riêng, không nằm trong DAG etl_lakehouse_medallion: stage `forecast` chạy tay, nên Parquet có thể chưa tồn tại.
-- CREATE OR REPLACE chỉ tạo lại bảng tạm monthly_forecast__new; bảng phục vụ giữ nguyên dữ liệu đến khi load_forecast.sql EXCHANGE.
-- Thứ tự cột phải trùng iceberg.gold.monthly_forecast trong layers/gold/market/create_gold_tables.sql (SELECT * map theo vị trí).

CREATE DATABASE IF NOT EXISTS olist_gold;

CREATE OR REPLACE TABLE olist_gold.monthly_forecast__new (
    origin_month                Date,
    cutoff_date                 Date,
    target_month                Date,
    metric                      LowCardinality(String),
    forecast_value              Float64,
    model_name                  String,
    model_version               String,
    training_start              Nullable(Date),
    training_end                Nullable(Date),
    validation_mae              Nullable(Float64),
    validation_rmse             Nullable(Float64),
    validation_month_count      Nullable(Int32),
    generated_at                DateTime64(6),
    explanation_text            String,
    driver_1_name               Nullable(String),
    driver_1_value              Nullable(Float64),
    driver_1_contribution       Nullable(Float64),
    driver_2_name               Nullable(String),
    driver_2_value              Nullable(Float64),
    driver_2_contribution       Nullable(Float64)
) ENGINE = MergeTree
ORDER BY (origin_month, metric);

CREATE TABLE IF NOT EXISTS olist_gold.monthly_forecast AS olist_gold.monthly_forecast__new;
