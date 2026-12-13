"""Offline checks for the virtual-time ingestion change (no Docker, no MySQL, no Airflow, no MinIO).

    cd hosting_server && DATA_DIR=./Data EVENTS_PATH=/tmp/events.parquet python source/build_events.py   # once
    DATA_DIR=./Data EVENTS_PATH=/tmp/events.parquet python tests/test_virtual_time.py

Needs pandas, pyarrow, sqlalchemy, pymysql. The end-to-end run (lockstep + Airflow + MinIO) is NOT covered here:
use airflow/include/verify_landing_versions.py for that.
"""
import os
import sys
import types
from datetime import datetime
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "source"), str(ROOT / "airflow" / "include")]
for name in ("oltp", "s3_utils"):  # landing.py imports these; they need Airflow / boto3, not used by the pure functions
    sys.modules[name] = types.SimpleNamespace(engine=None, arrow_schema=None, delete_keys=None, list_keys=None,
                                              put_parquet=None)

import landing  # noqa: E402
import clock  # noqa: E402
import run  # noqa: E402
from airflow_api import AirflowClient  # noqa: E402,F401  (import check)

D = datetime
failures = []


def check(name, cond):
    print("PASS" if cond else "FAIL", name)
    if not cond:
        failures.append(name)


# --- slices: simulator side and Airflow side must agree -------------------------------------------------------------
for ts in (D(2017, 6, 1, 0, 0), D(2017, 6, 1, 0, 14, 59, 999000), D(2017, 6, 1, 0, 15), D(2017, 6, 1, 23, 59, 59),
           D(2018, 10, 17, 17, 30, 1)):
    check(f"floor_slice agrees {ts}", clock.floor_slice(ts) == landing.floor_slice(ts))
check("is_boundary", clock.is_boundary(D(2017, 6, 1, 0, 15)) and not clock.is_boundary(D(2017, 6, 1, 0, 16)))
check("next_boundary strictly greater", clock.next_boundary(D(2017, 6, 1, 0, 15)) == D(2017, 6, 1, 0, 30))
check("ceil_slice", clock.ceil_slice(D(2017, 6, 1, 0, 1)) == D(2017, 6, 1, 0, 15))

# --- compute_window -------------------------------------------------------------------------------------------------
w = landing.compute_window(D(2017, 6, 1, 0, 14, 59), {})
check("first run = ONE batch EPOCH -> cap", w["orders"]["from"] == landing.EPOCH and w["orders"]["to"].startswith("2017-06-01 00:00:00"))
w = landing.compute_window(D(2017, 6, 1, 0, 30), {t: "2017-06-01 00:15:00.000000" for t in landing.TRANSACTION_TABLES})
check("lockstep step = exactly one slice", (w["orders"]["from"][11:16], w["orders"]["to"][11:16]) == ("00:15", "00:30"))
w = landing.compute_window(D(2017, 6, 1, 0, 40), {t: "2017-06-01 00:30:00.000000" for t in landing.TRANSACTION_TABLES})
check("open slice is not read (virtual_ts 00:40 -> cap 00:30 -> nothing new)", w is None)
check("old wall-clock wm__ name is not reused", landing.watermark_var("orders") == "wm_sim__orders")

# --- chunk_end never splits equal timestamps ------------------------------------------------------------------------
ts = pd.Series(pd.to_datetime(["2017-01-01 00:00:00"] * 3 + ["2017-01-01 00:00:01"] * 4 + ["2017-01-01 00:00:02"]))
run.CHUNK = 2
ends, i = [], 0
while i < len(ts):
    i = run.chunk_end(ts, i, len(ts))
    ends.append(i)
check(f"chunk_end keeps tie groups together {ends}", ends == [3, 7, 8])

# --- Replayer writes the virtual time of each event ----------------------------------------------------------------
if not (Path(os.environ.get("EVENTS_PATH", "/nonexistent")).exists() and Path(os.environ.get("DATA_DIR", "/nonexistent")).exists()):
    print("SKIP replayer test (set DATA_DIR and EVENTS_PATH, see docstring)")
else:
    from replay import Replayer

    class Cur:
        def __init__(self):
            self.calls = []

        def executemany(self, sql, data):
            self.calls.append((sql, list(data)))

    rp, events = run.load()
    o = rp.orders
    delivered = o[o.order_status == "delivered"].index
    oid = next(i for i in delivered if o.loc[i, "order_approved_at"] - o.loc[i, "order_purchase_timestamp"] >= pd.Timedelta("20min"))
    ev = events[events.order_id == oid].sort_values("ts")
    cur = Cur()
    rp.apply(cur, ev)
    ins = {c[0].split()[3]: c[1] for c in cur.calls if c[0].startswith("INSERT")}  # INSERT IGNORE INTO <table>
    purchase_ts = ev[ev.kind == "PURCHASE"].ts.iloc[0]
    for t in ("customers", "orders", "order_items", "order_payments"):
        sql = next(c[0] for c in cur.calls if f"INTO {t} " in c[0])
        check(f"{t}: INSERT carries sim_created_at, sim_updated_at", sql.count("sim_created_at") and sql.count("sim_updated_at"))
        rows = next(c[1] for c in cur.calls if f"INTO {t} " in c[0])
        check(f"{t}: both sim columns = purchase event ts", all(r[-2] == purchase_ts and r[-1] == purchase_ts for r in rows))
    ups = [c for c in cur.calls if c[0].startswith("UPDATE orders")]
    check("every UPDATE guards sim_updated_at with GREATEST", all("GREATEST(COALESCE(sim_updated_at" in c[0] for c in ups))
    appr = next(c for c in ups if "order_approved_at" in c[0])[1][0]
    approved_ts = ev[ev.kind == "APPROVED"].ts.iloc[0]
    check("APPROVED update passes the APPROVED event ts (>=20 virtual min after purchase)",
          appr[1] == approved_ts and appr[2] == approved_ts and (approved_ts - purchase_ts) >= pd.Timedelta("20min"))
    slices = {clock.floor_slice(t.to_pydatetime()) for t in ev.ts}
    check(f"order {oid[:8]} spans {len(slices)} distinct 15-min slices (=> >=2 Landing versions under lockstep)", len(slices) >= 2)

print("ALL PASS" if not failures else f"FAILED: {failures}")
sys.exit(1 if failures else 0)
