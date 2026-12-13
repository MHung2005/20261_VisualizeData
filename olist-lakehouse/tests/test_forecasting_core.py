from __future__ import annotations

import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from layers.forecasting.core import (  # noqa: E402
    FORECAST_COLUMNS,
    MonthlyObservation,
    add_months,
    build_forecast_records,
    month_end,
    parse_month_end,
    ridge_predict,
)


def make_monthly_inputs():
    observations = []
    review_asof = {}
    month = date(2016, 9, 1)
    last_month = date(2018, 8, 1)
    index = 0
    months = []
    while month <= last_month:
        count = 900 + index * 35
        aov = 120.0 + index * 0.8
        observations.append(
            MonthlyObservation(
                month=month,
                gmv=count * aov,
                valid_order_count=count,
                order_count=count + 10,
                actual_review_score=4.0 + (index % 5) * 0.1,
            )
        )
        months.append(month)
        index += 1
        month = add_months(month, 1)

    for origin in months:
        for purchase_month in months:
            if purchase_month <= origin and (origin, purchase_month) not in review_asof:
                review_asof[(origin, purchase_month)] = 3.8 + (purchase_month.month % 5) * 0.2
    return observations, review_asof


class ForecastCoreTests(unittest.TestCase):
    def test_ridge_constant_target_and_standardized_features(self):
        features = [[0.0, 100.0], [1.0, 200.0], [2.0, 300.0], [3.0, 400.0]]
        self.assertAlmostEqual(ridge_predict(features, [4.5] * 4, [8.0, 900.0]), 4.5, places=10)

    def test_forecast_contract_and_review_sma3(self):
        observations, review_asof = make_monthly_inputs()
        generated_at = datetime(2026, 12, 3, tzinfo=timezone.utc)
        records = build_forecast_records(
            observations,
            review_asof,
            "2018-08-31",
            generated_at=generated_at,
        )
        by_origin = {}
        for record in records:
            self.assertEqual(tuple(record), FORECAST_COLUMNS)
            by_origin.setdefault(record["origin_month"], []).append(record)

        self.assertTrue(by_origin)
        for origin, rows in by_origin.items():
            self.assertEqual(len(rows), 2)
            rows_by_metric = {row["metric"]: row for row in rows}
            self.assertEqual(set(rows_by_metric), {"gmv", "avg_review_score"})
            self.assertEqual(rows_by_metric["gmv"]["cutoff_date"], month_end(origin))
            self.assertEqual(rows_by_metric["gmv"]["target_month"], add_months(origin, 1))
            self.assertEqual(rows_by_metric["avg_review_score"]["target_month"], add_months(origin, 1))
            self.assertGreaterEqual(rows_by_metric["gmv"]["forecast_value"], 0.0)
            self.assertTrue(1.0 <= rows_by_metric["avg_review_score"]["forecast_value"] <= 5.0)

        self.assertEqual(min(by_origin), date(2017, 6, 1))
        june_rows = {row["metric"]: row for row in by_origin[date(2017, 6, 1)]}
        self.assertIsNone(june_rows["gmv"]["validation_month_count"])
        august_rows = {row["metric"]: row for row in by_origin[date(2018, 8, 1)]}
        self.assertEqual(august_rows["gmv"]["validation_month_count"], 6)
        self.assertEqual(august_rows["avg_review_score"]["validation_month_count"], 6)
        self.assertEqual(august_rows["gmv"]["training_start"], date(2017, 1, 1))
        self.assertEqual(august_rows["gmv"]["training_end"], date(2018, 8, 1))
        self.assertLess(august_rows["avg_review_score"]["validation_mae"], 1.0)
        review_row = next(
            row for row in by_origin[date(2018, 5, 1)] if row["metric"] == "avg_review_score"
        )
        expected = sum(
            review_asof[(date(2018, 5, 1), month)]
            for month in (date(2018, 3, 1), date(2018, 4, 1), date(2018, 5, 1))
        ) / 3
        self.assertAlmostEqual(review_row["forecast_value"], expected)

        sparse_reviews = dict(review_asof)
        sparse_reviews.pop((date(2018, 5, 1), date(2018, 4, 1)))
        sparse_reviews.pop((date(2018, 5, 1), date(2018, 5, 1)))
        sparse_records = build_forecast_records(
            observations,
            sparse_reviews,
            "2018-08-31",
            generated_at=generated_at,
        )
        sparse_review = next(
            row for row in sparse_records
            if row["origin_month"] == date(2018, 5, 1) and row["metric"] == "avg_review_score"
        )
        self.assertEqual(sparse_review["forecast_value"], review_asof[(date(2018, 5, 1), date(2018, 3, 1))])
        self.assertIn("1/3", sparse_review["explanation_text"])

        for month in (date(2018, 4, 1), date(2018, 5, 1), date(2018, 6, 1)):
            sparse_reviews.pop((date(2018, 6, 1), month), None)
        no_window_score = build_forecast_records(
            observations,
            sparse_reviews,
            "2018-08-31",
            generated_at=generated_at,
        )
        self.assertNotIn(date(2018, 6, 1), {row["origin_month"] for row in no_window_score})

    def test_past_origin_is_independent_of_later_months(self):
        observations, review_asof = make_monthly_inputs()
        generated_at = datetime(2026, 12, 3, tzinfo=timezone.utc)
        original = build_forecast_records(
            observations, review_asof, "2018-08-31", generated_at=generated_at
        )
        changed_observations = [
            MonthlyObservation(
                item.month,
                item.gmv * 10 if item.month > date(2018, 5, 1) else item.gmv,
                item.valid_order_count * 2 if item.month > date(2018, 5, 1) else item.valid_order_count,
                item.order_count * 2 if item.month > date(2018, 5, 1) else item.order_count,
                item.actual_review_score,
            )
            for item in observations
        ]
        changed_reviews = {
            key: value - 0.5 if key[0] > date(2018, 5, 1) else value
            for key, value in review_asof.items()
        }
        changed = build_forecast_records(
            changed_observations, changed_reviews, "2018-08-31", generated_at=generated_at
        )
        origin = date(2018, 5, 1)
        original_rows = [row for row in original if row["origin_month"] == origin]
        changed_rows = [row for row in changed if row["origin_month"] == origin]
        self.assertEqual(original_rows, changed_rows)

    def test_max_origin_requires_month_end(self):
        with self.assertRaises(ValueError):
            parse_month_end("2018-08-30")
        self.assertEqual(parse_month_end("2018-08-31"), date(2018, 8, 31))


if __name__ == "__main__":
    unittest.main()
