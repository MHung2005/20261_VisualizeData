"""Acceptance check (run AFTER a lockstep run): orders with events >= 15 virtual minutes apart must have several
versions in Landing. verify_source.py and reconcile_landing cover the other two PASS conditions.

    docker compose exec airflow-scheduler python /opt/airflow/include/verify_landing_versions.py --since 2017-06-01

``--since`` = virtual date where lockstep started (orders purchased before it were replayed by bootstrap, which
collapses their history into one version). Expected versions of an order = number of distinct 15-virtual-minute slices
(ending at or before the watermark) containing one of its purchase/approved/carrier/delivered timestamps; Landing must
hold at least that many distinct ``sim_updated_at`` values for the order. At least one order must be checked.
"""
import argparse
import sys

import pandas as pd
from sqlalchemy import text

from landing import floor_slice
from oltp import engine
from reconcile import landing_versions

DATES = ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
         "order_delivered_customer_date"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="virtual date (YYYY-MM-DD) where lockstep started")
    a = ap.parse_args()
    with engine().connect() as c:
        cap = floor_slice(c.execute(text("SELECT virtual_ts FROM sim_state WHERE id = 1")).scalar())
        orders = pd.read_sql(text(f"SELECT order_id, {', '.join(DATES)} FROM orders "
                                  "WHERE order_purchase_timestamp >= :s AND sim_updated_at <= :cap"),
                             c, params={"s": a.since, "cap": cap})
    landed, _ = landing_versions("orders")
    got = landed.groupby("order_id").sim_updated_at.nunique()
    checked = bad = multi = 0
    for row in orders.itertuples(index=False):
        slices = {floor_slice(getattr(row, d).to_pydatetime()) for d in DATES if pd.notna(getattr(row, d))}
        expected = len([s for s in slices if s <= cap])
        have = int(got.get(row.order_id, 0))
        checked += 1
        multi += expected >= 2
        if have < expected:
            bad += 1
            if bad <= 10:
                print(f"FAIL {row.order_id}: expected >= {expected} Landing versions, found {have}")
    print(f"checked={checked} with_multiple_expected_versions={multi} failed={bad}")
    ok = checked > 0 and multi > 0 and bad == 0
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
