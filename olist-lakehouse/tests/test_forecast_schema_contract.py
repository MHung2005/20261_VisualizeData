from __future__ import annotations

import ast
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def sql_columns(path: Path, pattern: str) -> list[str]:
    text = path.read_text(encoding="utf-8")
    match = re.search(pattern, text, re.S)
    if match is None:
        raise AssertionError(f"Forecast table DDL not found in {path}")
    return [
        line.strip().split()[0]
        for line in match.group(1).splitlines()
        if line.strip()
    ]


class ForecastSchemaContractTests(unittest.TestCase):
    def test_column_order_matches_across_core_spark_iceberg_and_clickhouse(self):
        core_tree = ast.parse((ROOT / "layers" / "forecasting" / "core.py").read_text(encoding="utf-8"))
        core_assignment = next(
            node for node in core_tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "FORECAST_COLUMNS"
                    for target in node.targets)
        )
        core_columns = ast.literal_eval(core_assignment.value)

        forecast_source = (ROOT / "layers" / "forecasting" / "forecast.py").read_text(encoding="utf-8")
        schema_match = re.search(
            r"FORECAST_SCHEMA\s*=\s*StructType\(\s*\[(.*?)\n\s*\]\s*\)",
            forecast_source,
            re.S,
        )
        if schema_match is None:
            self.fail("Forecast Spark schema not found")
        spark_columns = re.findall(r'StructField\("([a-z0-9_]+)"', schema_match.group(1))
        iceberg_columns = sql_columns(
            ROOT / "layers" / "gold" / "market" / "create_gold_tables.sql",
            r"CREATE TABLE IF NOT EXISTS iceberg\.gold\.monthly_forecast\s*\((.*?)\) USING iceberg",
        )
        clickhouse_columns = sql_columns(
            ROOT / "layers" / "clickhouse" / "forecast" / "init_forecast.sql",
            r"CREATE OR REPLACE TABLE olist_gold\.monthly_forecast__new\s*\((.*?)\) ENGINE",
        )

        self.assertEqual(list(core_columns), spark_columns)
        self.assertEqual(spark_columns, iceberg_columns)
        self.assertEqual(iceberg_columns, clickhouse_columns)

    def test_forecast_reads_only_tables_the_ddl_creates(self):
        forecast_source = (ROOT / "layers" / "forecasting" / "forecast.py").read_text(encoding="utf-8")
        read_tables = set(re.findall(r'spark\.table\("(iceberg\.[a-z_]+\.[a-z_]+)"\)', forecast_source))
        ddl = "".join(path.read_text(encoding="utf-8") for path in (ROOT / "layers").rglob("create_*_tables.sql"))
        created = set(re.findall(r"CREATE TABLE IF NOT EXISTS (iceberg\.[a-z_]+\.[a-z_]+)", ddl))

        self.assertTrue(read_tables)
        self.assertEqual(set(), read_tables - created)

    def test_scheduled_clickhouse_branches_never_load_forecast(self):
        # The hourly DAG loads market and seller; the forecast is a manual stage, so its Parquet may not exist.
        for path in (ROOT / "layers" / "clickhouse").glob("*/*.sql"):
            if path.parent.name != "forecast":
                self.assertNotIn("monthly_forecast", path.read_text(encoding="utf-8"), path)


if __name__ == "__main__":
    unittest.main()
