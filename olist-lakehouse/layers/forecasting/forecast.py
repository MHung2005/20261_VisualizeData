"""Spark adapter that builds the monthly_forecast output contract."""

from __future__ import annotations

from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from layers.forecasting.core import (
    FORECAST_COLUMNS,
    MonthlyObservation,
    add_months,
    build_forecast_records,
    month_start,
    parse_month_end,
)

FORECAST_SCHEMA = StructType(
    [
        StructField("origin_month", DateType(), nullable=False),
        StructField("cutoff_date", DateType(), nullable=False),
        StructField("target_month", DateType(), nullable=False),
        StructField("metric", StringType(), nullable=False),
        StructField("forecast_value", DoubleType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("training_start", DateType(), nullable=True),
        StructField("training_end", DateType(), nullable=True),
        StructField("validation_mae", DoubleType(), nullable=True),
        StructField("validation_rmse", DoubleType(), nullable=True),
        StructField("validation_month_count", IntegerType(), nullable=True),
        StructField("generated_at", TimestampType(), nullable=False),
        StructField("explanation_text", StringType(), nullable=False),
        StructField("driver_1_name", StringType(), nullable=True),
        StructField("driver_1_value", DoubleType(), nullable=True),
        StructField("driver_1_contribution", DoubleType(), nullable=True),
        StructField("driver_2_name", StringType(), nullable=True),
        StructField("driver_2_value", DoubleType(), nullable=True),
        StructField("driver_2_contribution", DoubleType(), nullable=True),
    ]
)


def build_monthly_forecast(
    spark: SparkSession,
    forecast_max_origin: str | date | datetime,
) -> DataFrame:
    """Build two forecast rows per eligible origin through the explicit month-end cutoff.

    The returned DataFrame is intentionally not persisted; the infrastructure stage owns
    writing the agreed schema to Iceberg and exporting it for ClickHouse.
    """
    cutoff = parse_month_end(forecast_max_origin)
    summary = spark.table("iceberg.gold.fact_order_summary")
    required_summary = {"order_id", "purchase_date", "order_gmv", "is_valid", "review_score"}
    missing_summary = required_summary.difference(summary.columns)
    if missing_summary:
        raise RuntimeError(
            "iceberg.gold.fact_order_summary is missing required columns: "
            + ", ".join(sorted(missing_summary))
        )

    latest_purchase_date = summary.agg(F.max("purchase_date").alias("max_date")).first()["max_date"]
    if latest_purchase_date is None:
        raise FileNotFoundError("iceberg.gold.fact_order_summary is empty; run the Gold stage first")
    if month_start(latest_purchase_date) < month_start(cutoff):
        raise ValueError(
            f"forecast_max_origin {cutoff.isoformat()} is later than the latest Gold purchase month "
            f"{month_start(latest_purchase_date).isoformat()}"
        )

    source = summary.filter(F.col("purchase_date") <= F.lit(cutoff))
    month = F.trunc(F.col("purchase_date"), "month").alias("month")
    monthly_rows = (
        source.groupBy(month)
        .agg(
            F.sum(F.when(F.col("is_valid") == 1, F.coalesce(F.col("order_gmv"), F.lit(0.0)))
                  .otherwise(F.lit(0.0))).alias("gmv"),
            F.sum(F.when(F.col("is_valid") == 1, F.lit(1)).otherwise(F.lit(0))).alias("valid_order_count"),
            F.count(F.lit(1)).alias("order_count"),
            F.avg("review_score").alias("actual_review_score"),
        )
        .orderBy("month")
        .collect()
    )
    if not monthly_rows:
        raise FileNotFoundError("Gold has no purchase rows through forecast_max_origin")

    observations = [
        MonthlyObservation(
            month=row["month"],
            gmv=float(row["gmv"] or 0.0),
            valid_order_count=int(row["valid_order_count"] or 0),
            order_count=int(row["order_count"] or 0),
            actual_review_score=(
                float(row["actual_review_score"])
                if row["actual_review_score"] is not None
                else None
            ),
        )
        for row in monthly_rows
    ]
    first_month = min(item.month for item in observations)
    origin_months = []
    current = first_month
    max_origin = month_start(cutoff)
    while current <= max_origin:
        origin_months.append((current, date(current.year, current.month, 1)))
        current = add_months(current, 1)

    origin_schema = StructType(
        [
            StructField("origin_month", DateType(), nullable=False),
            StructField("cutoff_month_start", DateType(), nullable=False),
        ]
    )
    origins = spark.createDataFrame(origin_months, schema=origin_schema)
    order_months = (
        source.select(
            "order_id",
            F.trunc(F.col("purchase_date"), "month").alias("purchase_month"),
        )
        .dropDuplicates(["order_id"])
    )

    reviews = spark.table("iceberg.silver.order_reviews")
    required_reviews = {"order_id", "review_score", "review_creation_date"}
    missing_reviews = required_reviews.difference(reviews.columns)
    if missing_reviews:
        raise RuntimeError(
            "iceberg.silver.order_reviews is missing required columns: "
            + ", ".join(sorted(missing_reviews))
        )
    eligible_reviews = (
        reviews.filter(
            F.col("review_score").between(1, 5)
            & F.col("review_creation_date").isNotNull()
        )
        .select("order_id", "review_score", "review_creation_date")
        .join(order_months, "order_id", "inner")
    )
    order_scores_asof = (
        eligible_reviews.crossJoin(origins)
        .filter(
            (F.to_date("review_creation_date") <= F.last_day("cutoff_month_start"))
            & (F.col("purchase_month") <= F.col("origin_month"))
        )
        .groupBy("origin_month", "purchase_month", "order_id")
        .agg(F.avg(F.col("review_score").cast("double")).alias("order_score"))
    )
    monthly_reviews_asof = (
        order_scores_asof.groupBy("origin_month", "purchase_month")
        .agg(F.avg("order_score").alias("avg_review_score"))
        .collect()
    )
    review_asof = {
        (row["origin_month"], row["purchase_month"]): float(row["avg_review_score"])
        for row in monthly_reviews_asof
        if row["avg_review_score"] is not None
    }

    records = build_forecast_records(observations, review_asof, cutoff)
    if tuple(FORECAST_SCHEMA.fieldNames()) != FORECAST_COLUMNS:
        raise RuntimeError("monthly_forecast Spark schema no longer matches the Data/ML output contract")
    output = spark.createDataFrame(records, schema=FORECAST_SCHEMA)
    counts = output.groupBy("origin_month").agg(
        F.count(F.lit(1)).alias("row_count"),
        F.countDistinct("metric").alias("metric_count"),
        F.min("target_month").alias("first_target"),
        F.max("target_month").alias("last_target"),
    )
    invalid = counts.filter(
        (F.col("row_count") != 2)
        | (F.col("metric_count") != 2)
        | (F.col("first_target") != F.add_months("origin_month", 1))
        | (F.col("last_target") != F.add_months("origin_month", 1))
    )
    if invalid.limit(1).count():
        raise RuntimeError("monthly_forecast violated the two-metrics-per-origin contract")
    print(f"monthly_forecast: {output.count()} rows across {counts.count()} origins")
    return output
