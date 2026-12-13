"""Small, dependency-free forecasting core for monthly Olist series."""

from __future__ import annotations

import calendar
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Iterable, Mapping, Sequence


INITIAL_TRAIN_START = date(2017, 1, 1)
VALIDATION_START = date(2017, 7, 1)
VALIDATION_END = date(2017, 12, 1)
MIN_TRAINING_MONTHS = 6
RIDGE_ALPHA = 1.0
GMV_MODEL_NAME = "gmv_ridge_count_aov"
REVIEW_MODEL_NAME = "review_sma3_asof"
MODEL_VERSION = "1.0"
FORECAST_COLUMNS = (
    "origin_month",
    "cutoff_date",
    "target_month",
    "metric",
    "forecast_value",
    "model_name",
    "model_version",
    "training_start",
    "training_end",
    "validation_mae",
    "validation_rmse",
    "validation_month_count",
    "generated_at",
    "explanation_text",
    "driver_1_name",
    "driver_1_value",
    "driver_1_contribution",
    "driver_2_name",
    "driver_2_value",
    "driver_2_contribution",
)


@dataclass(frozen=True)
class MonthlyObservation:
    month: date
    gmv: float
    valid_order_count: int
    order_count: int
    actual_review_score: float | None


def parse_month_end(value: str | date | datetime) -> date:
    """Parse the explicit forecast cutoff and require it to be a calendar month-end."""
    if isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    else:
        try:
            parsed = date.fromisoformat(value)
        except (TypeError, ValueError) as exc:
            raise ValueError("forecast_max_origin must be an ISO date in YYYY-MM-DD format") from exc

    if parsed.day != calendar.monthrange(parsed.year, parsed.month)[1]:
        raise ValueError("forecast_max_origin must be the last calendar day of a month")
    return parsed


def month_start(value: date) -> date:
    return date(value.year, value.month, 1)


def month_end(value: date) -> date:
    return date(value.year, value.month, calendar.monthrange(value.year, value.month)[1])


def add_months(value: date, offset: int) -> date:
    month_index = value.year * 12 + value.month - 1 + offset
    year, month_zero_based = divmod(month_index, 12)
    return date(year, month_zero_based + 1, 1)


def _finite(value: float | None) -> bool:
    return value is not None and math.isfinite(float(value))


def _solve(matrix: list[list[float]], vector: list[float]) -> list[float]:
    """Solve a small positive-definite system with pivoted Gaussian elimination."""
    size = len(vector)
    augmented = [row[:] + [vector[index]] for index, row in enumerate(matrix)]

    for column in range(size):
        pivot = max(range(column, size), key=lambda row: abs(augmented[row][column]))
        if abs(augmented[pivot][column]) < 1e-12:
            raise ArithmeticError("Ridge system is singular after regularization")
        augmented[column], augmented[pivot] = augmented[pivot], augmented[column]

        divisor = augmented[column][column]
        augmented[column] = [value / divisor for value in augmented[column]]
        for row in range(size):
            if row == column:
                continue
            factor = augmented[row][column]
            if factor:
                augmented[row] = [
                    value - factor * pivot_value
                    for value, pivot_value in zip(augmented[row], augmented[column])
                ]

    return [augmented[row][-1] for row in range(size)]


def ridge_predict(
    features: Sequence[Sequence[float]],
    targets: Sequence[float],
    input_features: Sequence[float],
    alpha: float = RIDGE_ALPHA,
) -> float:
    """Predict with StandardScaler + Ridge(intercept=True), matching the experiment setup."""
    if alpha <= 0 or not math.isfinite(alpha):
        raise ValueError("alpha must be a positive finite number")
    if not features or len(features) != len(targets):
        raise ValueError("features and targets must have the same non-zero row count")
    width = len(input_features)
    if width == 0 or any(len(row) != width for row in features):
        raise ValueError("training and prediction feature widths must match and be non-zero")
    if not all(math.isfinite(float(value)) for row in features for value in row):
        raise ValueError("training features must be finite")
    if not all(math.isfinite(float(value)) for value in targets) or not all(
        math.isfinite(float(value)) for value in input_features
    ):
        raise ValueError("targets and prediction features must be finite")

    row_count = len(features)
    means = [sum(row[column] for row in features) / row_count for column in range(width)]
    scales = []
    for column, mean in enumerate(means):
        variance = sum((row[column] - mean) ** 2 for row in features) / row_count
        scale = math.sqrt(variance)
        scales.append(scale if scale > 0 else 1.0)

    scaled = [
        [(row[column] - means[column]) / scales[column] for column in range(width)]
        for row in features
    ]
    target_mean = sum(targets) / row_count
    centered_targets = [target - target_mean for target in targets]

    gram = [[0.0] * width for _ in range(width)]
    right_hand = [0.0] * width
    for row, target in zip(scaled, centered_targets):
        for left in range(width):
            right_hand[left] += row[left] * target
            for right in range(width):
                gram[left][right] += row[left] * row[right]
    for index in range(width):
        gram[index][index] += alpha

    coefficients = _solve(gram, right_hand)
    scaled_input = [(input_features[index] - means[index]) / scales[index] for index in range(width)]
    return target_mean + sum(value * coefficient for value, coefficient in zip(scaled_input, coefficients))


def _monthly_features(target: date, monthly: Mapping[date, dict[str, float | int | None]]) -> list[float] | None:
    values: list[float] = []
    for lag in (1, 2, 3):
        previous = monthly.get(add_months(target, -lag))
        if previous is None:
            return None
        values.append(float(previous["valid_order_count"]))
    current = monthly.get(target)
    if current is None or current["time_index"] is None:
        return None
    values.append(float(current["time_index"]))
    for lag in (1, 2, 3):
        previous = monthly.get(add_months(target, -lag))
        if previous is None or not _finite(previous["aov_feature"]):
            return None
        values.append(float(previous["aov_feature"]))
    return values


def _predict_gmv(
    target_month: date,
    monthly: Mapping[date, dict[str, float | int | None]],
) -> tuple[float, float, date, date] | None:
    count_features: list[list[float]] = []
    count_targets: list[float] = []
    count_months: list[date] = []
    aov_features: list[list[float]] = []
    aov_targets: list[float] = []
    aov_months: list[date] = []

    for train_month in monthly:
        if not INITIAL_TRAIN_START <= train_month < target_month:
            continue
        features = _monthly_features(train_month, monthly)
        if features is None:
            continue
        current = monthly[train_month]
        count_features.append(features)
        count_targets.append(float(current["valid_order_count"]))
        count_months.append(train_month)
        if current["valid_order_count"] > 0 and _finite(current["aov"]):
            aov_features.append(features)
            aov_targets.append(float(current["aov"]))
            aov_months.append(train_month)

    if len(count_targets) < MIN_TRAINING_MONTHS or len(aov_targets) < MIN_TRAINING_MONTHS:
        return None

    input_features = _monthly_features(target_month, monthly)
    if input_features is None:
        return None

    count_prediction = max(0.0, ridge_predict(count_features, count_targets, input_features))
    aov_prediction = max(0.0, ridge_predict(aov_features, aov_targets, input_features))
    training_months = count_months + aov_months
    return count_prediction, aov_prediction, min(training_months), max(training_months)


def _metrics(
    targets: Iterable[date],
    predictions: Mapping[date, float],
    monthly: Mapping[date, dict[str, float | int | None]],
    actual_column: str,
) -> tuple[float | None, float | None, int | None]:
    errors = []
    for target in targets:
        actual = monthly.get(target, {}).get(actual_column)
        prediction = predictions.get(target)
        if _finite(actual) and _finite(prediction):
            errors.append(float(prediction) - float(actual))
    if not errors:
        return None, None, None
    return (
        sum(abs(error) for error in errors) / len(errors),
        math.sqrt(sum(error * error for error in errors) / len(errors)),
        len(errors),
    )


def _review_prediction(
    origin: date,
    review_asof: Mapping[tuple[date, date], float],
) -> tuple[float, int] | None:
    scores = [
        review_asof[(origin, purchase_month)]
        for purchase_month in (add_months(origin, -2), add_months(origin, -1), origin)
        if (origin, purchase_month) in review_asof
        and _finite(review_asof[(origin, purchase_month)])
    ]
    if not scores:
        return None
    return sum(scores) / len(scores), len(scores)


def _as_date(value: date | datetime) -> date:
    return value.date() if isinstance(value, datetime) else value


def build_forecast_records(
    observations: Iterable[MonthlyObservation],
    review_asof: Mapping[tuple[date, date], float],
    forecast_max_origin: str | date | datetime,
    generated_at: datetime | None = None,
) -> list[dict[str, object]]:
    """Build the monthly_forecast rows without Spark, for use by the Spark adapter and tests."""
    cutoff = parse_month_end(forecast_max_origin)
    max_origin = month_start(cutoff)
    observed: dict[date, MonthlyObservation] = {}
    for item in observations:
        key = _as_date(item.month)
        if key.day != 1:
            raise ValueError(f"Monthly observation must use month-start dates: {key}")
        if key in observed:
            raise ValueError(f"Duplicate monthly observation: {key}")
        if key <= max_origin:
            observed[key] = item
    if not observed:
        raise ValueError("No monthly observations are available through forecast_max_origin")
    if max(observed) < max_origin:
        raise ValueError(
            f"No Gold observation reaches forecast origin {max_origin.isoformat()}; "
            "check the explicit forecast_max_origin"
        )

    first_month = min(observed)
    months = []
    cursor = first_month
    while cursor <= max_origin:
        months.append(cursor)
        cursor = add_months(cursor, 1)

    monthly: dict[date, dict[str, float | int | None]] = {}
    last_aov: float | None = None
    for index, month in enumerate(months):
        item = observed.get(month)
        gmv = float(item.gmv) if item else 0.0
        valid_count = int(item.valid_order_count) if item else 0
        order_count = int(item.order_count) if item else 0
        if not math.isfinite(gmv) or gmv < 0 or valid_count < 0 or order_count < 0:
            raise ValueError(f"Monthly values must be finite and non-negative for {month.isoformat()}")
        if valid_count > order_count:
            raise ValueError(f"Valid order count exceeds total orders for {month.isoformat()}")
        actual_review_score = item.actual_review_score if item else None
        if actual_review_score is not None and (
            not math.isfinite(float(actual_review_score)) or not 1.0 <= float(actual_review_score) <= 5.0
        ):
            raise ValueError(f"Review score must be null or within [1, 5] for {month.isoformat()}")
        aov = gmv / valid_count if valid_count > 0 else None
        if aov is not None and math.isfinite(aov):
            last_aov = aov
        monthly[month] = {
            "gmv": gmv,
            "valid_order_count": valid_count,
            "order_count": order_count,
            "aov": aov,
            "aov_feature": last_aov,
            "time_index": index,
            "actual_review_score": actual_review_score,
        }

    forecast_target = add_months(max_origin, 1)
    monthly[forecast_target] = {
        "gmv": None,
        "valid_order_count": 0,
        "order_count": 0,
        "aov": None,
        "aov_feature": last_aov,
        "time_index": len(months),
        "actual_review_score": None,
    }

    for (origin, purchase_month), score in review_asof.items():
        if not 1.0 <= float(score) <= 5.0:
            raise ValueError(
                f"As-of review score for {purchase_month} at {origin} must be within [1, 5]"
            )

    gmv_predictions: dict[date, float] = {}
    for target_month in months:
        if not VALIDATION_START <= target_month <= VALIDATION_END:
            continue
        components = _predict_gmv(target_month, monthly)
        if components is not None:
            gmv_predictions[target_month] = components[0] * components[1]

    review_predictions: dict[date, float] = {}
    for target_month in months:
        if not VALIDATION_START <= target_month <= VALIDATION_END:
            continue
        origin = add_months(target_month, -1)
        prediction = _review_prediction(origin, review_asof)
        if prediction is not None:
            review_predictions[target_month] = prediction[0]

    generated_utc = generated_at or datetime.now(timezone.utc)
    if generated_utc.tzinfo is None:
        generated_utc = generated_utc.replace(tzinfo=timezone.utc)
    generated_utc = generated_utc.astimezone(timezone.utc).replace(tzinfo=None)

    records: list[dict[str, object]] = []
    for origin in months:
        if origin < add_months(INITIAL_TRAIN_START, MIN_TRAINING_MONTHS - 1):
            continue
        gmv_components = _predict_gmv(add_months(origin, 1), monthly)
        if gmv_components is None:
            continue
        review_component = _review_prediction(origin, review_asof)
        if review_component is None:
            continue

        forecast_count, forecast_aov = gmv_components[:2]
        training_start, training_end = gmv_components[2], gmv_components[3]
        forecast_gmv = forecast_count * forecast_aov
        validation_targets = [
            target for target in months
            if VALIDATION_START <= target <= min(origin, VALIDATION_END)
        ]
        gmv_mae, gmv_rmse, gmv_n = _metrics(
            validation_targets, gmv_predictions, monthly, "gmv"
        )
        review_mae, review_rmse, review_n = _metrics(
            validation_targets, review_predictions, monthly, "actual_review_score"
        )
        next_month = add_months(origin, 1)
        count_text = f"{forecast_count:.2f}"
        aov_text = f"{forecast_aov:.2f}"
        review_score, review_month_count = review_component

        records.extend(
            [
                {
                    "origin_month": origin,
                    "cutoff_date": month_end(origin),
                    "target_month": next_month,
                    "metric": "gmv",
                    "forecast_value": forecast_gmv,
                    "model_name": GMV_MODEL_NAME,
                    "model_version": MODEL_VERSION,
                    "training_start": training_start,
                    "training_end": training_end,
                    "validation_mae": gmv_mae,
                    "validation_rmse": gmv_rmse,
                    "validation_month_count": gmv_n,
                    "generated_at": generated_utc,
                    "explanation_text": f"Ridge: {count_text} đơn hợp lệ × AOV R$ {aov_text}.",
                    "driver_1_name": None,
                    "driver_1_value": None,
                    "driver_1_contribution": None,
                    "driver_2_name": None,
                    "driver_2_value": None,
                    "driver_2_contribution": None,
                },
                {
                    "origin_month": origin,
                    "cutoff_date": month_end(origin),
                    "target_month": next_month,
                    "metric": "avg_review_score",
                    "forecast_value": review_score,
                    "model_name": REVIEW_MODEL_NAME,
                    "model_version": MODEL_VERSION,
                    "training_start": None,
                    "training_end": None,
                    "validation_mae": review_mae,
                    "validation_rmse": review_rmse,
                    "validation_month_count": review_n,
                    "generated_at": generated_utc,
                    "explanation_text": (
                        f"SMA-3 as-of: trung bình ngang trọng số của {review_month_count}/3 "
                        f"tháng có điểm, kết thúc ở {origin:%Y-%m}."
                    ),
                    "driver_1_name": None,
                    "driver_1_value": None,
                    "driver_1_contribution": None,
                    "driver_2_name": None,
                    "driver_2_value": None,
                    "driver_2_contribution": None,
                },
            ]
        )

    if not records:
        raise RuntimeError(
            "No forecast origins satisfy the minimum GMV history and review-score coverage requirements"
        )

    records.sort(key=lambda row: (row["origin_month"], row["metric"]))
    return records
