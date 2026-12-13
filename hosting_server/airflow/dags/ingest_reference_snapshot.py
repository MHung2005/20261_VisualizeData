"""Daily full snapshot of reference tables -> MinIO Landing Zone (landing/ref_<table>/snapshot_date=YYYY-MM-DD/).

``snapshot_date`` is the VIRTUAL day (DATE(sim_state.virtual_ts)), not the Airflow logical date; before the first
bootstrap (no sim_state) it falls back to ``ds``. Lockstep mode triggers this DAG once per virtual day.
"""
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

from sqlalchemy import text

from landing import land, snapshot_prefix
from oltp import engine

# OLTP table -> Landing dataset name
REF = {
    "products": "ref_products",
    "sellers": "ref_sellers",
    "geolocation": "ref_geolocation",
    "product_category_name_translation": "ref_category_translation",
}
CHUNK = 200_000


@dag(
    dag_id="ingest_reference_snapshot",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["ingestion", "landing", "reference"],
)
def ingest_reference_snapshot():
    @task
    def snapshot_date(**ctx):
        with engine().connect() as c:
            day = c.execute(text("SELECT DATE(virtual_ts) FROM sim_state WHERE id = 1")).scalar()
        return day.isoformat() if day else ctx["ds"]

    @task
    def snapshot(table: str, snap: str):
        return land(
            table,
            f"SELECT * FROM {table}",
            snapshot_prefix(REF[table], snap),
            meta={"_source_table": table, "_snapshot_date": snap},
            chunksize=CHUNK,
        )

    snapshot.partial(snap=snapshot_date()).expand(table=list(REF))


ingest_reference_snapshot()
