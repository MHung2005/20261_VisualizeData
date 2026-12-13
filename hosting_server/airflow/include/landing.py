"""Landing zone layout contract (read by olist-lakehouse layers/bronze/load_bronze.py) and shared landing loop.

    landing/<table>/ingest_date=YYYYMMDD/batch_id=<wm_from stamp>/part-NNNNN.parquet   incremental (every row version)
    landing/ref_<table>/snapshot_date=YYYY-MM-DD/part-NNNNN.parquet                    daily full snapshot
    landing/_manifests/batch_id=<wm_to stamp>/manifest.json                            one per incremental run

All of ``ingest_date``, ``batch_id``, ``snapshot_date`` and the watermark are in VIRTUAL (simulated) time: the window is
(wm_from, wm_to] over the OLTP column ``sim_updated_at`` and wm_to = floor_slice(sim_state.virtual_ts). Wall-clock
``updated_at`` stays in the Parquet files (Silver dedups on it).

Every row gets ``_ingested_at`` (UTC) plus the string metadata columns passed to ``land``.
"""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
from sqlalchemy import text

from oltp import engine
from s3_utils import arrow_schema, delete_keys, list_keys, put_parquet

BUCKET_PREFIX = "landing"
# Incremental (watermark) tables, shared by ingest_oltp_to_landing and reconcile_landing
TRANSACTION_TABLES = ["customers", "orders", "order_items", "order_payments", "order_reviews"]


SLICE_MINUTES = 15
# Virtual-time timestamps are passed around as fixed-width strings: they sort and compare lexicographically.
TS_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
EPOCH = "1970-01-01 00:00:00.000000"


def watermark_var(table: str) -> str:
    """Airflow Variable holding the committed watermark (virtual ``sim_updated_at`` already landed) of ``table``.

    Named ``wm_sim__*`` on purpose: the former ``wm__*`` Variables hold wall-clock times (2026), which read as virtual
    time would block ingestion until the simulator reaches 2026.
    """
    return f"wm_sim__{table}"


def floor_slice(ts: datetime, minutes: int = SLICE_MINUTES) -> datetime:
    """Largest slice boundary <= ts (mirrors source/clock.py:floor_slice, separate image)."""
    base = ts.replace(second=0, microsecond=0)
    return base - timedelta(minutes=base.minute % minutes)


def compute_window(virtual_ts: datetime, committed: dict[str, str]) -> dict[str, dict] | None:
    """Per-table window (from, to] or None when no new closed slice exists.

    ``to`` is the last CLOSED slice boundary: every event with ts <= virtual_ts is committed (the simulator commits rows
    and sim_state together), so rows with sim_updated_at <= to can no longer change or appear. ``from`` is the table's
    committed watermark, EPOCH on the first run: that run is ONE batch EPOCH -> cap (never 15-minute slices: after a
    bootstrap that would be tens of thousands of empty windows).
    """
    to = floor_slice(virtual_ts).strftime(TS_FORMAT)
    window = {t: {"from": committed.get(t, EPOCH), "to": to} for t in TRANSACTION_TABLES}
    return window if any(w["from"] < to for w in window.values()) else None


def stamp(ts: str) -> str:
    """'2026-10-10 09:58:07.519000' -> '20261010T095807519000' (sortable, filesystem safe)."""
    return ts.replace("-", "").replace(":", "").replace(" ", "T").replace(".", "")


def incremental_prefix(table: str, ingest_date: str, batch_id: str) -> str:
    return f"{BUCKET_PREFIX}/{table}/ingest_date={ingest_date}/batch_id={batch_id}"


def snapshot_prefix(ref_table: str, snapshot_date: str) -> str:
    return f"{BUCKET_PREFIX}/{ref_table}/snapshot_date={snapshot_date}"


def manifest_key(batch_id: str) -> str:
    return f"{BUCKET_PREFIX}/_manifests/batch_id={batch_id}/manifest.json"


def land(table: str, sql: str, prefix: str, meta: dict, chunksize: int, params: dict | None = None) -> dict:
    """Stream ``sql`` (over OLTP ``table``) to ``<prefix>/part-NNNNN.parquet`` in chunks.

    The Parquet schema is fixed: OLTP columns of ``table`` + ``_ingested_at`` + ``meta`` keys (strings, in order).
    Part numbers are deterministic, so a retry of the same query overwrites its own files. After all parts are
    written, objects left in ``prefix`` by an earlier attempt that produced more parts are deleted (otherwise they
    would be read as extra rows). New parts are written first, so a reader never sees the folder empty.
    """
    eng = engine()
    schema = arrow_schema(eng, table, [pa.field("_ingested_at", pa.timestamp("us"))]
                          + [pa.field(k, pa.string()) for k in meta])
    rows = part = 0
    written = set()
    # money columns are read as float64 (coerce_float) to keep the Parquet schema stable across chunks
    with eng.connect().execution_options(stream_results=True) as conn:
        for chunk in pd.read_sql(text(sql), conn, params=params, chunksize=chunksize):
            chunk = chunk.assign(_ingested_at=datetime.now(timezone.utc).replace(tzinfo=None), **meta)
            key = f"{prefix}/part-{part:05d}.parquet"
            put_parquet(chunk, key, schema)
            written.add(key)
            rows += len(chunk)
            part += 1
    stale = [k for k in list_keys(f"{prefix}/") if k not in written]
    delete_keys(stale)
    return {"table": table, "rows": rows, "parts": part, "stale_parts_removed": len(stale)}
