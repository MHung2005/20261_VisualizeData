"""Incremental ingestion OLTP -> MinIO Landing Zone (virtual-time windows).

Window (wm_from, wm_to] over ``sim_updated_at`` (the VIRTUAL time of the event that last changed a row), where
wm_to = floor to 15 virtual minutes of ``sim_state.virtual_ts``. The simulator commits rows and sim_state in one
transaction, so every row with sim_updated_at <= wm_to is final and visible: no wall-clock lag margin is needed.
Real-time scheduling (*/15) only decides how often we look; WHAT a window contains depends on the simulator, which in
``run.py live --lockstep`` stops at each 15-virtual-minute mark and triggers this DAG (so every slice is its own batch).
The watermark is committed only after every table and the manifest were written, so a failed run is
simply re-read from the same window. Object keys derive from the window START (wm_from): it only moves
forward when a window is committed, so a retry of the same window overwrites its own files, while two
different runs (scheduled vs manual, same data_interval) can never overwrite each other's data.
"""
from datetime import timedelta

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from sqlalchemy import text

from landing import EPOCH, compute_window, incremental_prefix, land, manifest_key, stamp, watermark_var
from landing import TRANSACTION_TABLES as TABLES
from oltp import engine
from s3_utils import put_json

LANDING_READY = Dataset("s3://olist-lake/landing/")
CHUNK = 100_000


@dag(
    dag_id="ingest_oltp_to_landing",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=1)},
    tags=["ingestion", "landing"],
)
def ingest_oltp_to_landing():
    @task
    def get_window():
        with engine().connect() as c:
            virtual_ts = c.execute(text("SELECT virtual_ts FROM sim_state WHERE id = 1")).scalar()
        if virtual_ts is None:
            raise AirflowSkipException("no sim_state yet: run the simulator bootstrap first")
        window = compute_window(virtual_ts, {t: Variable.get(watermark_var(t), EPOCH) for t in TABLES})
        if window is None:
            raise AirflowSkipException(f"no new closed 15-virtual-minute slice (virtual_ts={virtual_ts})")
        return window

    @task
    def extract_load(table: str, window: dict):
        w = window[table]
        prefix = incremental_prefix(table, ingest_date=w["to"][:10].replace("-", ""), batch_id=stamp(w["from"]))
        result = land(
            table,
            f"SELECT * FROM {table} WHERE sim_updated_at > :a AND sim_updated_at <= :b ORDER BY sim_updated_at",
            prefix,
            meta={"_source_table": table, "_batch_id": stamp(w["from"]), "_op": "upsert"},
            chunksize=CHUNK,
            params={"a": w["from"], "b": w["to"]},
        )
        return {**result, "from": w["from"], "to": w["to"]}

    @task
    def write_manifest(results: list, window: dict):
        batch_id = stamp(window[TABLES[0]]["to"])
        manifest = {"batch_id": batch_id, "tables": list(results),
                    "total_rows": sum(r["rows"] for r in results)}
        put_json(manifest, manifest_key(batch_id))
        return manifest["total_rows"]

    @task(outlets=[LANDING_READY])
    def commit_watermark(window: dict, total_rows: int):
        for t, w in window.items():
            Variable.set(watermark_var(t), w["to"])
        return total_rows

    window = get_window()
    results = extract_load.partial(window=window).expand(table=TABLES)
    commit_watermark(window, write_manifest(results, window))


ingest_oltp_to_landing()
