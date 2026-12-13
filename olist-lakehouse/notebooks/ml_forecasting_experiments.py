# %% [markdown]
# # Thử nghiệm dự báo GMV và điểm review Olist
#
# Notebook tái dựng chuỗi tháng từ CSV Olist theo định nghĩa gần với Silver/Gold,
# sau đó đánh giá bằng walk-forward theo thời gian. Không xáo trộn dữ liệu.
#
# **Chia dữ liệu:** dùng các target tháng Jan-Jun 2017 làm giai đoạn khởi tạo train;
# Jul-Dec 2017 làm validation để chọn mô hình/alpha; Jan-Aug 2018 là test cuối,
# chỉ dùng một lần sau khi đã cố định lựa chọn. Mỗi fold chỉ train trên các target
# trước target đang dự báo. Actual review test lấy từ snapshot hiện tại và có thể
# thay đổi khi có review mới.

# %%
from __future__ import annotations

from pathlib import Path
import warnings
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from IPython import get_ipython
from IPython.display import Image, display as display_image
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

warnings.filterwarnings("ignore", category=FutureWarning)
pd.set_option("display.max_columns", 30)
pd.set_option("display.width", 180)

def display(value):
    if isinstance(value, pd.DataFrame):
        print(value.to_string())
    else:
        print(value)

if "__file__" in globals():
    ROOT = Path(__file__).resolve().parents[2]
else:
    ROOT = next(
        (candidate for candidate in [Path.cwd(), *Path.cwd().parents] if (candidate / "hosting_server").is_dir()),
        None,
    )
    if ROOT is None:
        raise FileNotFoundError("Run this notebook from the repository or a subfolder inside it.")
DATA = ROOT / "hosting_server" / "Data"
OUT = ROOT / "olist-lakehouse" / "docs" / "experiment-results"
OUT.mkdir(parents=True, exist_ok=True)

VAL_TARGETS = pd.period_range("2017-07", "2017-12", freq="M")
TEST_TARGETS = pd.period_range("2018-01", "2018-08", freq="M")
INITIAL_TRAIN_START = pd.Period("2017-01", freq="M")
ALPHAS = [0.01, 0.1, 1.0, 10.0, 100.0]
INVALID_STATUSES = {"canceled", "unavailable"}

print("Repository:", ROOT)
print("Validation targets:", VAL_TARGETS[0], "to", VAL_TARGETS[-1], f"({len(VAL_TARGETS)} months)")
print("Final test targets:", TEST_TARGETS[0], "to", TEST_TARGETS[-1], f"({len(TEST_TARGETS)} months)")

# %% [markdown]
# ## 1. Dựng dữ liệu order gần với Silver/Gold
#
# Silver giữ order có purchase timestamp, có customer mapping và không vi phạm
# timeline A1-A6. Gold tính GMV từ item còn product/seller mapping, rồi đánh dấu
# valid nếu trạng thái không phải canceled/unavailable và có ít nhất một item.
# Trạng thái order trong CSV là snapshot cuối, không phải trạng thái point-in-time.

# %%
orders_raw = pd.read_csv(
    DATA / "olist_orders_dataset.csv",
    usecols=[
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
)
customers = pd.read_csv(
    DATA / "olist_customers_dataset.csv",
    usecols=["customer_id", "customer_unique_id"],
)
items_raw = pd.read_csv(
    DATA / "olist_order_items_dataset.csv",
    usecols=["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
)
products = pd.read_csv(DATA / "olist_products_dataset.csv", usecols=["product_id"])
sellers = pd.read_csv(DATA / "olist_sellers_dataset.csv", usecols=["seller_id"])
reviews_raw = pd.read_csv(
    DATA / "olist_order_reviews_dataset.csv",
    usecols=["review_id", "order_id", "review_score", "review_creation_date"],
)

DATE_COLUMNS = [
    "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
    "order_delivered_customer_date", "order_estimated_delivery_date",
]
for column in DATE_COLUMNS:
    orders_raw[column] = pd.to_datetime(orders_raw[column], errors="coerce")
reviews_raw["review_creation_date"] = pd.to_datetime(
    reviews_raw["review_creation_date"], errors="coerce"
)

silver_orders = orders_raw[
    orders_raw["order_purchase_timestamp"].notna()
    & orders_raw["customer_id"].isin(customers["customer_id"])
].copy()

timeline_rules = [
    ("order_approved_at", "order_purchase_timestamp"),
    ("order_delivered_carrier_date", "order_purchase_timestamp"),
    ("order_delivered_carrier_date", "order_approved_at"),
    ("order_delivered_customer_date", "order_delivered_carrier_date"),
    ("order_delivered_customer_date", "order_purchase_timestamp"),
    ("order_delivered_customer_date", "order_approved_at"),
]
invalid_timeline = pd.Series(False, index=silver_orders.index)
for earlier, later in timeline_rules:
    invalid_timeline |= (
        silver_orders[earlier].notna()
        & silver_orders[later].notna()
        & (silver_orders[earlier] < silver_orders[later])
    )
silver_orders = silver_orders.loc[~invalid_timeline].copy()
silver_orders["purchase_month"] = silver_orders["order_purchase_timestamp"].dt.to_period("M")

# Mirror latest_bronze keys and Silver's required natural-key mappings.
items = items_raw.drop_duplicates(["order_id", "order_item_id"], keep="last").copy()
items = items[
    items["order_id"].isin(silver_orders["order_id"])
    & items["product_id"].isin(products["product_id"])
    & items["seller_id"].isin(sellers["seller_id"])
].copy()
items["price"] = pd.to_numeric(items["price"], errors="coerce")
items["freight_value"] = pd.to_numeric(items["freight_value"], errors="coerce")
item_order = (
    items.groupby("order_id", as_index=False)
    .agg(
        item_count=("order_item_id", "size"),
        product_value=("price", "sum"),
        freight_value=("freight_value", "sum"),
    )
)
item_order["product_value"] = item_order["product_value"].round(2)
item_order["freight_value"] = item_order["freight_value"].round(2)
item_order["order_gmv"] = (item_order["product_value"] + item_order["freight_value"]).round(2)

gold_like_orders = silver_orders.merge(item_order, on="order_id", how="left")
gold_like_orders["is_valid"] = (
    ~gold_like_orders["order_status"].isin(INVALID_STATUSES)
    & gold_like_orders["item_count"].notna()
)
gold_like_orders["is_valid"] = gold_like_orders["is_valid"].astype(bool)

monthly_orders = (
    gold_like_orders.groupby("purchase_month")
    .apply(
        lambda group: pd.Series(
            {
                "order_count": len(group),
                "valid_order_count": int(group["is_valid"].sum()),
                "gmv": group.loc[group["is_valid"], "order_gmv"].sum(),
            }
        ),
        include_groups=False,
    )
    .sort_index()
)
monthly_orders.index = pd.PeriodIndex(monthly_orders.index, freq="M")
month_index = pd.period_range(
    gold_like_orders["purchase_month"].min(),
    gold_like_orders["purchase_month"].max(),
    freq="M",
)
monthly = monthly_orders.reindex(month_index).fillna(
    {"order_count": 0, "valid_order_count": 0, "gmv": 0.0}
)
monthly["valid_order_count"] = monthly["valid_order_count"].astype(int)
monthly["aov"] = monthly["gmv"].div(monthly["valid_order_count"].replace(0, np.nan))
# This is feature-only imputation: carry the latest known AOV forward through a
# zero-order month; never backfill from a future month.
monthly["aov_feature"] = monthly["aov"].ffill()
monthly["time_index"] = np.arange(len(monthly), dtype=float)

print("Silver-like fact_orders:", len(silver_orders))
print("Gold-like order summary rows:", len(gold_like_orders))
assert len(silver_orders) == 98059, "Unexpected Silver-like fact_orders count; recheck source dataset or filters."
assert len(gold_like_orders) == len(silver_orders), "Gold-like order summary should have one row per Silver order."
print("Month range:", monthly.index.min(), "to", monthly.index.max(), "| continuous months:", len(monthly))
print("Zero-valid-order months:", list(monthly.index[monthly["valid_order_count"] == 0].astype(str)))
display(monthly.loc["2017-01":"2018-10"])

# %% [markdown]
# ## 2. Chuỗi review as-of và kiểm tra bản ghi trùng
#
# Silver giữ một bản ghi mới nhất cho mỗi `review_id`. CSV snapshot không lưu
# đủ thứ tự Bronze `source_updated_at`/`loaded_at` để khôi phục chính xác thứ tự
# khi hai bản ghi trùng key. Vì vậy chạy cả hai cách tie-break (dòng đầu/cuối)
# và báo cáo độ nhạy. Điểm được gán về purchase month, tính trung bình cấp đơn
# trước rồi mới lấy trung bình cấp tháng, đúng grain của Gold/Power BI.

# %%
reviews_raw["review_score"] = pd.to_numeric(reviews_raw["review_score"], errors="coerce")
reviews_raw["review_id"] = reviews_raw["review_id"].astype("string")

def prepare_reviews(keep: str) -> pd.DataFrame:
    deduped = reviews_raw.drop_duplicates("review_id", keep=keep).copy()
    deduped = deduped[
        deduped["review_score"].between(1, 5)
        & deduped["review_creation_date"].notna()
    ]
    return deduped.merge(
        silver_orders[["order_id", "purchase_month"]],
        on="order_id",
        how="inner",
        validate="many_to_one",
    )

review_variants = {
    keep: prepare_reviews(keep)
    for keep in ["first", "last"]
}

orders_per_month = silver_orders.groupby("purchase_month")["order_id"].nunique()
_REVIEW_ASOF_CACHE: dict[tuple[int, int], pd.DataFrame] = {}
_REVIEW_FEATURE_CACHE: dict[tuple[int, pd.Period], dict] = {}

def month_end(month: pd.Period) -> pd.Timestamp:
    return month.end_time.normalize() + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)

review_snapshot_end = reviews_raw["review_creation_date"].max().normalize() + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)

def build_review_snapshot_lookup(reviews: pd.DataFrame) -> dict[int, pd.DataFrame]:
    """Incrementally aggregate new review arrivals to avoid regrouping all rows per cutoff."""
    started = time.perf_counter()
    cutoffs = sorted(
        {int(month_end(month).value) for month in month_index}
        | {int(review_snapshot_end.value)}
    )
    ordered = reviews.sort_values("review_creation_date", kind="stable").reset_index(drop=True)
    review_dates = ordered["review_creation_date"].to_numpy(dtype="datetime64[ns]")
    row_index = 0
    order_totals: dict[tuple[pd.Period, str], list[float]] = {}
    month_score_sums: dict[pd.Period, float] = {}
    month_reviewed_orders: dict[pd.Period, int] = {}
    snapshots = {}

    for cutoff_index, cutoff_value in enumerate(cutoffs):
        cutoff = pd.Timestamp(cutoff_value)
        stop = int(review_dates.searchsorted(np.datetime64(cutoff.value, "ns"), side="right"))
        arriving = ordered.iloc[row_index:stop]
        if not arriving.empty:
            grouped = (
                arriving.groupby(["purchase_month", "order_id"], as_index=False)
                .agg(score_sum=("review_score", "sum"), review_count=("review_score", "count"))
            )
            for row in grouped.itertuples(index=False):
                month = row.purchase_month
                key = (month, str(row.order_id))
                added_sum = float(row.score_sum)
                added_count = int(row.review_count)
                if key in order_totals:
                    old_sum, old_count = order_totals[key]
                    old_mean = old_sum / old_count
                    new_sum, new_count = old_sum + added_sum, old_count + added_count
                    new_mean = new_sum / new_count
                    month_score_sums[month] += new_mean - old_mean
                    order_totals[key] = [new_sum, new_count]
                else:
                    new_mean = added_sum / added_count
                    month_score_sums[month] = month_score_sums.get(month, 0.0) + new_mean
                    month_reviewed_orders[month] = month_reviewed_orders.get(month, 0) + 1
                    order_totals[key] = [added_sum, added_count]
        row_index = stop

        scores = pd.Series(
            {
                month: score_sum / month_reviewed_orders[month]
                for month, score_sum in month_score_sums.items()
            },
            dtype=float,
        )
        reviewed_counts = pd.Series(month_reviewed_orders, dtype=float)
        snapshot = pd.DataFrame(index=month_index)
        snapshot["avg_review_score"] = scores.reindex(month_index)
        snapshot["reviewed_order_count"] = reviewed_counts.reindex(month_index).fillna(0).astype(int)
        snapshot["order_count"] = orders_per_month.reindex(month_index).fillna(0).astype(int)
        snapshot["review_coverage"] = (
            snapshot["reviewed_order_count"] / snapshot["order_count"].replace(0, np.nan)
        )
        snapshots[cutoff_value] = snapshot
        if cutoff_index % 5 == 0 or cutoff_index == len(cutoffs) - 1:
            print(
                f"Built review snapshot {cutoff_index + 1}/{len(cutoffs)} "
                f"({len(reviews)} rows; {time.perf_counter() - started:.1f}s)",
                flush=True,
            )
    return snapshots

for variant_reviews in review_variants.values():
    _REVIEW_ASOF_CACHE.update(
        {
            (id(variant_reviews), cutoff): snapshot
            for cutoff, snapshot in build_review_snapshot_lookup(variant_reviews).items()
        }
    )

def review_monthly_asof(reviews: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    key = (id(reviews), int(cutoff.value))
    if key not in _REVIEW_ASOF_CACHE:
        raise KeyError(f"No point-in-time review snapshot precomputed for cutoff {cutoff}")
    return _REVIEW_ASOF_CACHE[key]

def review_monthly_asof_reference(reviews: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Straightforward independent computation used to verify cached incremental snapshots."""
    visible = reviews[reviews["review_creation_date"] <= cutoff]
    per_order = visible.groupby(["purchase_month", "order_id"], as_index=False)["review_score"].mean()
    summary = per_order.groupby("purchase_month").agg(
        avg_review_score=("review_score", "mean"),
        reviewed_order_count=("order_id", "nunique"),
    )
    summary = summary.reindex(month_index)
    summary["reviewed_order_count"] = summary["reviewed_order_count"].fillna(0).astype(int)
    summary["order_count"] = orders_per_month.reindex(month_index).fillna(0).astype(int)
    summary["review_coverage"] = (
        summary["reviewed_order_count"] / summary["order_count"].replace(0, np.nan)
    )
    return summary

review_monthly_final = {
    keep: review_monthly_asof(reviews, review_snapshot_end)
    for keep, reviews in review_variants.items()
}
for cutoff_month in [pd.Period("2017-12", freq="M"), pd.Period("2018-03", freq="M"), pd.Period("2018-08", freq="M")]:
    cutoff = month_end(cutoff_month)
    incremental = review_monthly_asof(review_variants["last"], cutoff)
    reference = review_monthly_asof_reference(review_variants["last"], cutoff)
    pd.testing.assert_frame_equal(incremental, reference, check_dtype=False, atol=1e-12, rtol=1e-12)
print("As-of aggregator parity checks passed for 3 cutoffs.")

duplicate_review_rows = reviews_raw[reviews_raw.duplicated("review_id", keep=False)]
print("CSV review rows:", len(reviews_raw))
print("Unique review_id:", reviews_raw["review_id"].nunique())
print("Rows belonging to duplicate review_id keys:", len(duplicate_review_rows))
print("Deduplicated review row count (first/last):", {
    keep: len(reviews) for keep, reviews in review_variants.items()
})
display(review_monthly_final["last"].loc["2017-01":"2018-09"])

# %% [markdown]
# ## 3. Quy tắc backtest và metric
#
# Mỗi lần dự báo tháng T, origin là T-1 và cutoff là cuối origin. Mô hình train
# trên target tháng Jan 2017 đến ngay trước T; các feature của một hàng train
# được tạo theo origin lịch sử riêng của hàng đó. Train mở rộng theo thời gian.
# Validation Jul-Dec 2017 chỉ dùng để chọn alpha/mô hình; test Jan-Aug 2018 giữ
# riêng. Báo cáo test là đánh giá cuối, không dùng để chọn mô hình.
#
# GMV là snapshot-like vì trạng thái đơn trong CSV là trạng thái cuối. Review
# input được tái dựng point-in-time theo `review_creation_date`; actual test
# chính là snapshot mới nhất hiện có. Đánh giá thêm score/coverage tại cuối
# target month để thấy độ trễ ghi nhận, không dùng một ngưỡng ngày chờ.

# %%
def score_metrics(actual, predicted) -> dict[str, float]:
    pairs = pd.DataFrame({"actual": actual, "predicted": predicted}).dropna()
    error = pairs["predicted"] - pairs["actual"]
    nonzero = pairs["actual"].abs() > 1e-12
    return {
        "n": int(len(pairs)),
        "MAE": float(error.abs().mean()) if len(pairs) else np.nan,
        "RMSE": float(np.sqrt(np.mean(error**2))) if len(pairs) else np.nan,
        "MAPE_pct": float((error[nonzero].abs() / pairs.loc[nonzero, "actual"].abs()).mean() * 100)
        if nonzero.any() else np.nan,
        "Bias": float(error.mean()) if len(pairs) else np.nan,
    }

def lag_values(series: pd.Series, target: pd.Period, lags=(1, 2, 3)) -> list[float]:
    return [float(series.get(target - lag, np.nan)) for lag in lags]

def gm_feature_vector(target: pd.Period, columns: list[str]) -> np.ndarray:
    values = []
    for column in columns:
        if column in {"count_lag1", "count_lag2", "count_lag3"}:
            lag = int(column[-1])
            values.append(float(monthly["valid_order_count"].get(target - lag, 0)))
        elif column in {"aov_lag1", "aov_lag2", "aov_lag3"}:
            lag = int(column[-1])
            values.append(float(monthly["aov_feature"].get(target - lag, np.nan)))
        elif column == "time_index":
            values.append(float(monthly["time_index"].get(target, np.nan)))
        elif column in {"gmv_lag1", "gmv_lag2", "gmv_lag3"}:
            lag = int(column[-1])
            values.append(float(monthly["gmv"].get(target - lag, 0.0)))
    return np.asarray(values, dtype=float)

def fit_ridge_predict(X_train, y_train, X_test, alpha: float) -> float:
    model = make_pipeline(StandardScaler(), Ridge(alpha=alpha))
    model.fit(np.asarray(X_train), np.asarray(y_train))
    return float(model.predict(np.asarray(X_test).reshape(1, -1))[0])

GMV_FULL_FEATURES = [
    "count_lag1", "count_lag2", "count_lag3", "time_index",
    "aov_lag1", "aov_lag2", "aov_lag3",
]
GMV_NO_TIME = [feature for feature in GMV_FULL_FEATURES if feature != "time_index"]

def fit_gmv_decomposition(target: pd.Period, alpha: float, features=GMV_FULL_FEATURES):
    train_targets = [
        month for month in monthly.index
        if INITIAL_TRAIN_START <= month < target
    ]
    X_count, y_count, X_aov, y_aov = [], [], [], []
    for train_target in train_targets:
        x = gm_feature_vector(train_target, features)
        if np.isfinite(x).all():
            X_count.append(x)
            y_count.append(float(monthly.loc[train_target, "valid_order_count"]))
            if monthly.loc[train_target, "valid_order_count"] > 0:
                X_aov.append(x)
                y_aov.append(float(monthly.loc[train_target, "aov"]))
    x_target = gm_feature_vector(target, features)
    if not X_count or not X_aov or not np.isfinite(x_target).all():
        return np.nan, np.nan
    count_prediction = max(0.0, fit_ridge_predict(X_count, y_count, x_target, alpha))
    aov_prediction = max(0.0, fit_ridge_predict(X_aov, y_aov, x_target, alpha))
    return count_prediction, aov_prediction

def predict_gmv_decomposition(target: pd.Period, alpha: float, features=GMV_FULL_FEATURES) -> float:
    count_pred, aov_pred = fit_gmv_decomposition(target, alpha, features)
    return count_pred * aov_pred

def predict_direct_ridge(target: pd.Period, alpha: float) -> float:
    features = ["gmv_lag1", "gmv_lag2", "gmv_lag3", "time_index"]
    train_targets = [m for m in monthly.index if INITIAL_TRAIN_START <= m < target]
    X = [gm_feature_vector(m, features) for m in train_targets]
    y = [float(monthly.loc[m, "gmv"]) for m in train_targets]
    x_target = gm_feature_vector(target, features)
    if not X or not np.isfinite(x_target).all():
        return np.nan
    return max(0.0, fit_ridge_predict(X, y, x_target, alpha))

def predict_gmv_baseline(target: pd.Period, method: str) -> float:
    origin = target - 1
    if method == "naive_last":
        return float(monthly["gmv"].get(origin, np.nan))
    if method == "sma3":
        return float(np.mean([monthly["gmv"].get(origin - i, 0.0) for i in range(3)]))
    if method == "seasonal_naive12":
        return float(monthly["gmv"].get(target - 12, np.nan))
    if method == "linear_trend6":
        history = [monthly["gmv"].get(origin - i, np.nan) for i in range(5, -1, -1)]
        if not np.isfinite(history).all():
            return np.nan
        return max(0.0, float(np.polyval(np.polyfit(np.arange(6), history, 1), 6)))
    raise ValueError(method)

# %% [markdown]
# ## 4. GMV: chọn trên validation, chấm test một lần
#
# Candidate Ridge variants/alpha được xếp hạng chỉ trên Jul-Dec 2017. Baselines
# được giữ cố định; test Jan-Aug 2018 không tác động đến lựa chọn. Input ablation
# trên test là phân tích diễn giải hậu nghiệm, không dùng để chọn mô hình.

# %%
def gmv_prediction_rows(targets, stage: str, selected_alpha: float | None = None):
    rows = []
    for target in targets:
        record = {
            "stage": stage,
            "target_month": str(target),
            "actual_gmv": float(monthly["gmv"].get(target, np.nan)),
        }
        for baseline in ["naive_last", "sma3", "seasonal_naive12", "linear_trend6"]:
            record[baseline] = predict_gmv_baseline(target, baseline)
        if selected_alpha is None:
            for alpha in ALPHAS:
                record[f"decomp_ridge_alpha_{alpha:g}"] = predict_gmv_decomposition(target, alpha)
                record[f"direct_ridge_alpha_{alpha:g}"] = predict_direct_ridge(target, alpha)
        else:
            record["decomp_ridge"] = predict_gmv_decomposition(target, selected_alpha)
            record["direct_ridge"] = predict_direct_ridge(target, selected_alpha)
        rows.append(record)
    return pd.DataFrame(rows)

gmv_validation = gmv_prediction_rows(VAL_TARGETS, "validation")
gmv_test_candidates = gmv_prediction_rows(TEST_TARGETS, "test")

def metric_table(predictions: pd.DataFrame, actual_col: str, prediction_cols: list[str]) -> pd.DataFrame:
    output = []
    for col in prediction_cols:
        metrics = score_metrics(predictions[actual_col], predictions[col])
        output.append({"model": col, **metrics})
    return pd.DataFrame(output).sort_values(["MAE", "RMSE"]).reset_index(drop=True)

validation_cols = [
    "naive_last", "sma3", "seasonal_naive12", "linear_trend6",
    *[f"decomp_ridge_alpha_{alpha:g}" for alpha in ALPHAS],
    *[f"direct_ridge_alpha_{alpha:g}" for alpha in ALPHAS],
]
gmv_validation_scores = metric_table(gmv_validation, "actual_gmv", validation_cols)
display(gmv_validation_scores.round(3))

best_decomp_alpha = float(
    gmv_validation_scores.loc[
        gmv_validation_scores["model"].str.startswith("decomp_ridge_alpha_")
    ].iloc[0]["model"].replace("decomp_ridge_alpha_", "")
)
best_direct_alpha = float(
    gmv_validation_scores.loc[
        gmv_validation_scores["model"].str.startswith("direct_ridge_alpha_")
    ].iloc[0]["model"].replace("direct_ridge_alpha_", "")
)
print("Validation-selected decomposition Ridge alpha:", best_decomp_alpha)
print("Validation-selected direct Ridge alpha:", best_direct_alpha)

gmv_test_selected = gmv_prediction_rows(TEST_TARGETS, "test", best_decomp_alpha)
# Use the selected alpha separately for direct-Ridge baseline.
gmv_test_selected["direct_ridge"] = [
    predict_direct_ridge(target, best_direct_alpha) for target in TEST_TARGETS
]
gmv_test_columns = [
    "naive_last", "sma3", "seasonal_naive12", "linear_trend6",
    "decomp_ridge", "direct_ridge",
]
gmv_test_scores = metric_table(gmv_test_selected, "actual_gmv", gmv_test_columns)
print("GMV holdout scores (selected on validation first):")
display(gmv_test_scores.round(3))
display(gmv_test_selected.round(2))

# %% [markdown]
# ### GMV input ablation (test diagnostic, not model selection)
#
# Refit the fixed decomposition Ridge at each test origin while dropping one
# input group or lag. The comparison estimates predictive usefulness in this
# short holdout; it is not causal importance. Count/AOV contributions below are
# an exact arithmetic decomposition of forecast-vs-origin GMV change, not causes.

# %%
def predict_gmv_fixed_variant(target, alpha, feature_names):
    count_pred, aov_pred = fit_gmv_decomposition(target, alpha, feature_names)
    return count_pred * aov_pred, count_pred, aov_pred

ablation_specs = {
    "full": GMV_FULL_FEATURES,
    "without_time_index": GMV_NO_TIME,
    "without_lag1": [f for f in GMV_FULL_FEATURES if f not in {"count_lag1", "aov_lag1"}],
    "without_lag2": [f for f in GMV_FULL_FEATURES if f not in {"count_lag2", "aov_lag2"}],
    "without_lag3": [f for f in GMV_FULL_FEATURES if f not in {"count_lag3", "aov_lag3"}],
    "count_lags_only": ["count_lag1", "count_lag2", "count_lag3", "time_index"],
    "aov_lags_only": ["aov_lag1", "aov_lag2", "aov_lag3", "time_index"],
}
ablation_predictions = {}
for name, features in ablation_specs.items():
    ablation_predictions[name] = [
        predict_gmv_fixed_variant(target, best_decomp_alpha, features)[0]
        for target in TEST_TARGETS
    ]
gmv_ablation = pd.DataFrame(
    {
        "target_month": [str(m) for m in TEST_TARGETS],
        "actual_gmv": [float(monthly["gmv"].get(m, np.nan)) for m in TEST_TARGETS],
        **ablation_predictions,
    }
)
display(metric_table(gmv_ablation, "actual_gmv", list(ablation_specs)).round(3))

contribution_rows = []
for target in TEST_TARGETS:
    predicted_count, predicted_aov = fit_gmv_decomposition(target, best_decomp_alpha)
    origin = target - 1
    previous_count = float(monthly["valid_order_count"].get(origin, 0))
    previous_aov = float(monthly["aov_feature"].get(origin, np.nan))
    count_component = (predicted_count - previous_count) * (previous_aov + predicted_aov) / 2
    aov_component = (predicted_aov - previous_aov) * (previous_count + predicted_count) / 2
    forecast_gmv = predicted_count * predicted_aov
    origin_gmv = previous_count * previous_aov
    contribution_rows.append(
        {
            "target_month": str(target),
            "forecast_count": predicted_count,
            "forecast_aov": predicted_aov,
            "count_component_R$": count_component,
            "aov_component_R$": aov_component,
            "forecast_minus_origin_R$": forecast_gmv - origin_gmv,
            "components_sum_check": count_component + aov_component,
        }
    )
gmv_contributions = pd.DataFrame(contribution_rows)
display(gmv_contributions.round(2))

# %% [markdown]
# ## 5. Review: point-in-time series, candidate comparisons
#
# Mỗi feature được tính lại tại cutoff tương ứng; review gán theo purchase month.
# Candidate weighted-SMA gộp đơn đã review, còn MVP SMA-3 lấy trung bình ngang
# trọng số giữa các tháng. So sánh thêm origin-only, SMA-6, expanding mean,
# seasonal-naive-12 và Ridge challenger. Snapshot-final origin-only chỉ là
# leakage diagnostic, tuyệt đối không phải candidate hợp lệ.

# %%
def review_features_for_target(target: pd.Period, reviews: pd.DataFrame) -> dict:
    key = (id(reviews), target)
    if key in _REVIEW_FEATURE_CACHE:
        return _REVIEW_FEATURE_CACHE[key]
    origin = target - 1
    cutoff = month_end(origin)
    monthly_asof = review_monthly_asof(reviews, cutoff)
    window_months = [origin - i for i in range(3)]
    window = monthly_asof.reindex(window_months)
    scores = window["avg_review_score"].dropna()
    counts = window.loc[window["avg_review_score"].notna(), "reviewed_order_count"]
    pooled = (
        float(np.average(scores, weights=counts))
        if len(scores) and counts.sum() > 0 else np.nan
    )
    origin_row = monthly_asof.loc[origin] if origin in monthly_asof.index else None
    result = {
        "origin": origin,
        "cutoff": cutoff,
        "asof": monthly_asof,
        "origin_score": float(origin_row["avg_review_score"]) if origin_row is not None and pd.notna(origin_row["avg_review_score"]) else np.nan,
        "origin_reviewed_count": int(origin_row["reviewed_order_count"]) if origin_row is not None and pd.notna(origin_row["reviewed_order_count"]) else 0,
        "origin_order_count": int(origin_row["order_count"]) if origin_row is not None and pd.notna(origin_row["order_count"]) else int(orders_per_month.get(origin, 0)),
        "origin_coverage": float(origin_row["review_coverage"]) if origin_row is not None and pd.notna(origin_row["review_coverage"]) else 0.0,
        "sma3_equal": float(scores.mean()) if len(scores) else np.nan,
        "sma3_pooled": pooled,
        "sma6_equal": float(monthly_asof.reindex([origin-i for i in range(6)])["avg_review_score"].mean()),
        "expanding_mean": float(monthly_asof.loc[:origin, "avg_review_score"].mean()),
        "seasonal_naive12": float(monthly_asof.loc[origin-11, "avg_review_score"]) if origin-11 in monthly_asof.index and pd.notna(monthly_asof.loc[origin-11, "avg_review_score"]) else np.nan,
        "window_scores": {str(m): float(monthly_asof.loc[m, "avg_review_score"]) if m in monthly_asof.index and pd.notna(monthly_asof.loc[m, "avg_review_score"]) else np.nan for m in window_months},
        "window_coverages": {str(m): float(monthly_asof.loc[m, "review_coverage"]) if m in monthly_asof.index and pd.notna(monthly_asof.loc[m, "review_coverage"]) else 0.0 for m in window_months},
    }
    _REVIEW_FEATURE_CACHE[key] = result
    return result

def review_ridge_features(target: pd.Period, reviews: pd.DataFrame) -> np.ndarray:
    origin = target - 1
    hist = review_monthly_asof(reviews, month_end(origin))
    values = []
    for month in [origin, origin - 1, origin - 2]:
        values.append(float(hist.loc[month, "avg_review_score"]) if month in hist.index and pd.notna(hist.loc[month, "avg_review_score"]) else np.nan)
    origin_cov = float(hist.loc[origin, "review_coverage"]) if origin in hist.index and pd.notna(hist.loc[origin, "review_coverage"]) else 0.0
    cov3 = [float(hist.loc[origin-i, "review_coverage"]) if origin-i in hist.index and pd.notna(hist.loc[origin-i, "review_coverage"]) else 0.0 for i in range(3)]
    return np.asarray(values + [origin_cov, float(np.mean(cov3))], dtype=float)

def review_target_asof(target: pd.Period, cutoff: pd.Timestamp, reviews: pd.DataFrame) -> float:
    summary = review_monthly_asof(reviews, cutoff)
    value = summary.loc[target, "avg_review_score"] if target in summary.index else np.nan
    return float(value) if pd.notna(value) else np.nan

def review_target_final(target: pd.Period, keep: str) -> float:
    value = review_monthly_final[keep].loc[target, "avg_review_score"]
    return float(value) if pd.notna(value) else np.nan

def review_predictions(targets, stage: str, reviews: pd.DataFrame, keep: str, ridge_alpha=None) -> pd.DataFrame:
    rows = []
    for target in targets:
        features = review_features_for_target(target, reviews)
        row = {
            "stage": stage,
            "target_month": str(target),
            "actual_final": review_target_final(target, keep),
            "actual_target_month_end": review_target_asof(target, month_end(target), reviews),
            "origin_month": str(features["origin"]),
            "origin_asof": features["origin_score"],
            "origin_coverage": features["origin_coverage"],
            "target_month_end_coverage": float(
                review_monthly_asof(reviews, month_end(target)).loc[target, "review_coverage"]
            ),
            "final_actual_coverage": float(
                review_monthly_final[keep].loc[target, "review_coverage"]
            ),
            "origin_reviewed_orders": features["origin_reviewed_count"],
            "origin_orders": features["origin_order_count"],
            "naive_origin_asof": features["origin_score"],
            "sma3_equal": features["sma3_equal"],
            "sma3_pooled": features["sma3_pooled"],
            "sma6_equal": features["sma6_equal"],
            "expanding_mean": features["expanding_mean"],
            "seasonal_naive12": features["seasonal_naive12"],
            "naive_origin_final_leaky": review_target_final(features["origin"], keep),
            "sma3_input_scores": features["window_scores"],
            "sma3_input_coverages": features["window_coverages"],
        }
        if ridge_alpha is not None:
            row["ridge_asof"] = predict_review_ridge(target, reviews, ridge_alpha)
        rows.append(row)
    return pd.DataFrame(rows)

def predict_review_ridge(target: pd.Period, reviews: pd.DataFrame, alpha: float) -> float:
    x_target = review_ridge_features(target, reviews)
    if not np.isfinite(x_target).any():
        return np.nan
    train_X, train_y = [], []
    current_cutoff = month_end(target - 1)
    for train_target in pd.period_range(INITIAL_TRAIN_START, target - 1, freq="M"):
        x = review_ridge_features(train_target, reviews)
        y = review_target_asof(train_target, current_cutoff, reviews)
        if np.isfinite(y) and np.isfinite(x).any():
            train_X.append(x)
            train_y.append(y)
    if len(train_y) < 6:
        return np.nan
    model = make_pipeline(
        SimpleImputer(strategy="median", add_indicator=True),
        StandardScaler(),
        Ridge(alpha=alpha),
    )
    model.fit(np.asarray(train_X), np.asarray(train_y))
    return float(np.clip(model.predict(x_target.reshape(1, -1))[0], 1, 5))

# %% [markdown]
# ### Review validation: chọn SMA specification / Ridge alpha
#
# To keep the model selection honest, validation predictions are generated
# without using target labels in training. For Ridge, training labels are the
# past purchase-month review means available by that fold's cutoff, not future
# final-snapshot values.

# %%
REVIEW_CANDIDATES = [
    "naive_origin_asof", "sma3_equal", "sma3_pooled", "sma6_equal",
    "expanding_mean", "seasonal_naive12",
]
review_validation_by_keep = {}
for keep, reviews in review_variants.items():
    review_validation_by_keep[keep] = review_predictions(
        VAL_TARGETS, "validation", reviews, keep
    )
review_val = review_validation_by_keep["last"]
review_validation_scores = metric_table(review_val, "actual_final", REVIEW_CANDIDATES)
display(review_validation_scores.round(4))

review_ridge_validation = []
for alpha in ALPHAS:
    predictions = [
        predict_review_ridge(target, review_variants["last"], alpha)
        for target in VAL_TARGETS
    ]
    review_ridge_validation.append(
        {
            "model": f"ridge_asof_alpha_{alpha:g}",
            **score_metrics(review_val["actual_final"], predictions),
        }
    )
review_ridge_validation_scores = pd.DataFrame(review_ridge_validation).sort_values(["MAE", "RMSE"])
display(review_ridge_validation_scores.round(4))
best_review_ridge_alpha = float(
    review_ridge_validation_scores.iloc[0]["model"].replace("ridge_asof_alpha_", "")
)
print("Validation-selected review Ridge alpha:", best_review_ridge_alpha)

# %% [markdown]
# ### Review final holdout and duplicate-key sensitivity

# %%
review_test_by_keep = {}
for keep, reviews in review_variants.items():
    predictions = review_predictions(
        TEST_TARGETS, "test", reviews, keep, ridge_alpha=best_review_ridge_alpha
    )
    review_test_by_keep[keep] = predictions

review_test = review_test_by_keep["last"]
review_test_columns = [
    *REVIEW_CANDIDATES, "ridge_asof",
]
review_test_scores = metric_table(review_test, "actual_final", review_test_columns)
print("Review test scores against current/final snapshot actual:")
display(review_test_scores.round(4))
print("Per-target predictions, origin coverage, and month-end partial actual:")
display(
    review_test[
        [
            "target_month", "actual_final", "actual_target_month_end",
            "origin_asof", "origin_coverage", "naive_origin_asof",
            "sma3_equal", "sma3_pooled", "ridge_asof",
        ]
    ].round(4)
)

duplicate_sensitivity_rows = []
for keep, predictions in review_test_by_keep.items():
    duplicate_sensitivity_rows.append(
        {
            "tie_break": keep,
            **score_metrics(predictions["actual_final"], predictions["sma3_equal"]),
            "mean_SMA3_prediction": float(predictions["sma3_equal"].mean()),
        }
    )
duplicate_sensitivity = pd.DataFrame(duplicate_sensitivity_rows)
display(duplicate_sensitivity.round(4))

# %% [markdown]
# ### Review input diagnostics
#
# The origin coverage and input-month table describe how much review was
# observable. The SMA-3 monthly contributions are equal weights (1/k); coverage
# is not used as a weight. These are descriptive diagnostics, not causal claims.

# %%
review_test["target_month_period"] = pd.PeriodIndex(review_test["target_month"], freq="M")
review_test["sma3_error"] = review_test["sma3_equal"] - review_test["actual_final"]
review_test["origin_months_used"] = review_test["sma3_input_scores"].map(
    lambda values: sum(pd.notna(v) for v in values.values())
)
review_test["sma3_equal_month_weight"] = review_test["origin_months_used"].map(
    lambda n: 1 / n if n else np.nan
)
review_diagnostics = review_test[
    [
        "target_month", "origin_month", "sma3_input_scores",
        "sma3_input_coverages", "origin_months_used",
        "sma3_equal_month_weight", "origin_coverage", "sma3_error",
    ]
].copy()
display(review_diagnostics.to_string(index=False))

# %% [markdown]
# ## 6. Biểu đồ và xuất bảng kết quả

# %%
def save_fig(name: str):
    path = OUT / name
    plt.tight_layout()
    plt.savefig(path, dpi=160, bbox_inches="tight")
    print("Saved:", path)
    plt.close()
    if get_ipython() is not None:
        display_image(Image(filename=str(path)))

test_month_labels = gmv_test_selected["target_month"]
plt.figure(figsize=(11, 5))
plt.plot(test_month_labels, gmv_test_selected["actual_gmv"], marker="o", label="Actual GMV")
plt.plot(test_month_labels, gmv_test_selected["decomp_ridge"], marker="o", label="Ridge phân rã")
plt.plot(test_month_labels, gmv_test_selected["sma3"], marker="o", label="SMA-3")
plt.plot(test_month_labels, gmv_test_selected["naive_last"], marker="o", label="Naive tháng trước")
plt.xticks(rotation=35)
plt.ylabel("GMV (R$)")
plt.title("GMV test Jan-Aug 2018")
plt.legend()
save_fig("gmv_test_forecasts.png")

plt.figure(figsize=(11, 4))
for model in ["decomp_ridge", "sma3", "naive_last", "seasonal_naive12"]:
    errors = gmv_test_selected[model] - gmv_test_selected["actual_gmv"]
    plt.plot(test_month_labels, errors, marker="o", label=model)
plt.axhline(0, color="black", linewidth=1)
plt.xticks(rotation=35)
plt.ylabel("Forecast - actual (R$)")
plt.title("GMV test residuals")
plt.legend()
save_fig("gmv_test_errors.png")

review_labels = review_test["target_month"]
plt.figure(figsize=(11, 5))
plt.plot(review_labels, review_test["actual_final"], marker="o", label="Actual snapshot hiện tại")
plt.plot(review_labels, review_test["sma3_equal"], marker="o", label="SMA-3 as-of (MVP)")
plt.plot(review_labels, review_test["naive_origin_asof"], marker="o", label="Naive origin as-of")
plt.plot(review_labels, review_test["actual_target_month_end"], marker="x", linestyle="--", label="Actual as-of cuối target")
plt.xticks(rotation=35)
plt.ylabel("Điểm review trung bình")
plt.title("Review: dự báo và actual theo tháng mua")
plt.legend()
save_fig("review_test_forecasts.png")

plt.figure(figsize=(11, 4))
plt.bar(review_labels, review_test["origin_coverage"] * 100, color="#4C78A8")
plt.xticks(rotation=35)
plt.ylabel("Coverage origin (%)")
plt.title("Độ phủ review tại cutoff của origin")
save_fig("review_origin_coverage.png")

gmv_validation_scores.to_csv(OUT / "gmv_validation_scores.csv", index=False)
gmv_test_scores.to_csv(OUT / "gmv_test_scores.csv", index=False)
gmv_ablation.to_csv(OUT / "gmv_test_ablation_predictions.csv", index=False)
gmv_contributions.to_csv(OUT / "gmv_count_aov_decomposition.csv", index=False)
review_validation_scores.to_csv(OUT / "review_validation_scores.csv", index=False)
review_test_scores.to_csv(OUT / "review_test_scores.csv", index=False)
review_test.drop(columns=["sma3_input_scores", "sma3_input_coverages"]).to_csv(
    OUT / "review_test_predictions.csv", index=False
)
duplicate_sensitivity.to_csv(OUT / "review_duplicate_sensitivity.csv", index=False)
print("CSV outputs saved under", OUT)
