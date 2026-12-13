"""Simulator CLI.
  python run.py bootstrap --until 2017-06-01     replay all events up to a date as fast as possible
  python run.py live --speed 1440                continue from sim_state in real time (1 min = 1 day)
  python run.py live --lockstep [--stop-at 2017-06-15] [--reconcile-hours 24]
                                                 virtual-time lockstep: stop at every 15-virtual-minute mark, run the
                                                 Airflow DAG via REST, wait for success, then continue (no real-time pacing)
  python run.py pause | resume | status
"""
import argparse
import time
from contextlib import closing
from datetime import datetime
from typing import NamedTuple

import pandas as pd

import db
from airflow_api import AirflowClient, AirflowError
from clock import SLICE_MINUTES, VirtualClock, ceil_slice, is_boundary, next_boundary
from olist_data import EVENTS_PATH, TRANSACTION_TABLES
from replay import Replayer

CHUNK = 5000
EPOCH = datetime(1970, 1, 1)


INGEST_DAG = "ingest_oltp_to_landing"
REF_DAG = "ingest_reference_snapshot"
RECONCILE_DAG = "reconcile_landing"


class SimState(NamedTuple):
    virtual_ts: datetime
    speed: float
    status: str
    pending_run_id: str | None = None  # lockstep: DAG run the simulator is waiting for
    pending_ts: datetime | None = None


def get_state(conn):
    """Current sim_state row (None before the first bootstrap). Commits so the next read sees fresh data."""
    with conn.cursor() as cur:
        cur.execute("SELECT virtual_ts, speed, status, pending_run_id, pending_ts FROM sim_state WHERE id = 1")
        row = cur.fetchone()
    conn.commit()
    return SimState(*row) if row else None


def save_state(cur, ts, speed, status=None):
    """Upsert sim_state; status=None keeps the current status ('running' on first insert)."""
    cur.execute(
        "INSERT INTO sim_state (id, virtual_ts, speed, status) VALUES (1, %s, %s, COALESCE(%s,'running'))"
        " ON DUPLICATE KEY UPDATE virtual_ts = VALUES(virtual_ts), speed = VALUES(speed),"
        " status = COALESCE(%s, status)", (ts, speed, status, status))


def chunk_end(ts, i, hi):
    """End (exclusive) of the chunk starting at ``i``: at most CHUNK events, never splitting events with equal ts.

    sim_state.virtual_ts is saved with each chunk and the Landing window is capped at it, so after a commit EVERY event
    with ts <= virtual_ts must already be applied (also fixes the old crash-resume skip of events sharing the last ts).
    """
    end = min(i + CHUNK, hi)
    if end < hi:
        end = int(ts.searchsorted(ts.iloc[end - 1], side="right"))
    return end


def replay_until(conn, rp, events, start_ts, until, speed, status=None):
    """Apply events with start_ts < ts <= until in chunks; each chunk is one transaction incl. sim_state."""
    lo = events.ts.searchsorted(pd.Timestamp(start_ts), side="right")
    hi = events.ts.searchsorted(pd.Timestamp(until), side="right")
    with conn.cursor() as cur:
        i = lo
        while i < hi:
            end = chunk_end(events.ts, i, hi)
            chunk = events.iloc[i:end]
            rp.apply(cur, chunk)
            last = until if end >= hi else chunk.ts.iloc[-1].to_pydatetime()
            save_state(cur, last, speed, status)
            conn.commit()
            i = end
        if lo >= hi:  # nothing to apply, still move the virtual clock
            save_state(cur, until, speed, status)
            conn.commit()
    return max(hi - lo, 0)


def load():
    return Replayer(), pd.read_parquet(EVENTS_PATH)


def cmd_bootstrap(a):
    rp, events = load()
    with closing(db.connect()) as conn:
        st = get_state(conn)
        until = datetime.fromisoformat(a.until)
        t0 = time.time()
        n = replay_until(conn, rp, events, st.virtual_ts if st else EPOCH, until, a.speed, status="paused")
    print(f"bootstrap: applied {n:,} events up to {until} in {time.time() - t0:.1f}s (state=paused)")


def cmd_live(a):
    rp, events = load()
    if a.lockstep:
        try:
            return cmd_live_lockstep(a, rp, events)
        except AirflowError as exc:
            raise SystemExit(f"lockstep stopped: {exc}")
    last_event = events.ts.iloc[-1]
    with closing(db.connect()) as conn:
        st = get_state(conn)
        if not st:
            raise SystemExit("no sim_state: run `bootstrap` first")
        with conn.cursor() as cur:
            save_state(cur, st.virtual_ts, a.speed, "running")
        conn.commit()
        clock, paused, last_print, applied = VirtualClock(st.virtual_ts, a.speed), False, 0, 0
        print(f"live from {st.virtual_ts} at speed x{a.speed}")
        while True:
            st = get_state(conn)
            if st.status == "paused":
                paused = True
                time.sleep(1)
                continue
            if paused:  # re-anchor on resume so paused wall time is not replayed
                clock, paused = VirtualClock(st.virtual_ts, a.speed), False
            v_now = clock.now()
            applied += replay_until(conn, rp, events, st.virtual_ts, v_now, a.speed)
            if time.time() - last_print > 10:
                print(f"virtual={v_now:%Y-%m-%d %H:%M} applied_total={applied:,}", flush=True)
                last_print = time.time()
            if v_now > last_event:
                print("all events replayed; exiting")
                return
            time.sleep(1)


def run_stamp(ts):
    return f"{ts:%Y%m%dT%H%M%S}"


def set_pending(conn, run_id, ts):
    with conn.cursor() as cur:
        cur.execute("UPDATE sim_state SET pending_run_id = %s, pending_ts = %s WHERE id = 1", (run_id, ts))
    conn.commit()


def sync_boundary(conn, af, ts, a, state):
    """Lockstep barrier at virtual time ``ts`` (a slice boundary): ingest it, then let the simulator continue.

    The wait is persisted in sim_state.pending_* BEFORE the trigger, and run ids are deterministic per boundary, so a
    crash or restart re-polls the same run instead of skipping the boundary or ingesting it twice.
    ``state`` holds in-process memory: ``ref_day`` (last virtual day whose reference snapshot was taken).
    """
    run_id = f"lockstep__{run_stamp(ts)}"
    set_pending(conn, run_id, ts)
    af.run(INGEST_DAG, run_id, a.poll_seconds, a.wait_timeout)
    if state.get("ref_day") != ts.date():  # reference tables: one snapshot per virtual day, dated by virtual day
        af.run(REF_DAG, f"lockstep__ref__{ts:%Y%m%d}", a.poll_seconds, a.wait_timeout)
        state["ref_day"] = ts.date()
    if a.reconcile_hours and ts.minute == 0 and ts.hour % a.reconcile_hours == 0:
        af.run(RECONCILE_DAG, f"lockstep__reconcile__{run_stamp(ts)}", a.poll_seconds, a.wait_timeout)
    set_pending(conn, None, None)


def cmd_live_lockstep(a, rp, events):
    af = AirflowClient(a.airflow_url)
    for dag in (INGEST_DAG, REF_DAG) + ((RECONCILE_DAG,) if a.reconcile_hours else ()):
        af.check_dag(dag)
    stop_at = datetime.fromisoformat(a.stop_at) if a.stop_at else ceil_slice(events.ts.iloc[-1].to_pydatetime())
    state = {}
    with closing(db.connect()) as conn:
        st = get_state(conn)
        if not st:
            raise SystemExit("no sim_state: run `bootstrap` first")
        with conn.cursor() as cur:
            save_state(cur, st.virtual_ts, a.speed, "running")
        conn.commit()
        print(f"lockstep from {st.virtual_ts} to {stop_at}, slice={SLICE_MINUTES} virtual min", flush=True)
        synced, applied = None, 0
        while True:
            st = get_state(conn)
            if st.status == "paused":
                time.sleep(1)
                continue
            if st.pending_run_id:  # interrupted wait: resume exactly that run
                print(f"waiting for pending run {st.pending_run_id}", flush=True)
                sync_boundary(conn, af, st.pending_ts, a, state)
                synced = st.pending_ts
                continue
            if is_boundary(st.virtual_ts, SLICE_MINUTES) and synced != st.virtual_ts and st.virtual_ts <= stop_at:
                sync_boundary(conn, af, st.virtual_ts, a, state)
                synced = st.virtual_ts
                print(f"virtual={st.virtual_ts:%Y-%m-%d %H:%M} ingested, applied_total={applied:,}", flush=True)
                continue
            if st.virtual_ts >= stop_at:
                print(f"lockstep done at {st.virtual_ts} (applied {applied:,} events)")
                return
            target = min(next_boundary(st.virtual_ts, SLICE_MINUTES), stop_at)
            applied += replay_until(conn, rp, events, st.virtual_ts, target, a.speed)


def cmd_set_status(status):
    def run(a):
        with closing(db.connect()) as conn, conn.cursor() as cur:
            cur.execute("UPDATE sim_state SET status = %s WHERE id = 1", (status,))
            conn.commit()
        print("sim_state.status =", status)
    return run


def cmd_status(a):
    with closing(db.connect()) as conn:
        print(get_state(conn))
        with conn.cursor() as cur:
            for t in TRANSACTION_TABLES:
                cur.execute(f"SELECT COUNT(*) FROM {t}")
                print(f"  {t}: {cur.fetchone()[0]:,}")


def main():
    p = argparse.ArgumentParser()
    sp = p.add_subparsers(dest="cmd", required=True)
    b = sp.add_parser("bootstrap")
    b.add_argument("--until", required=True)
    b.add_argument("--speed", type=float, default=1440)
    b.set_defaults(fn=cmd_bootstrap)
    live = sp.add_parser("live")
    live.add_argument("--speed", type=float, default=1440)
    live.add_argument("--lockstep", action="store_true",
                      help="stop at every 15-virtual-minute mark and wait for the Airflow ingest DAG (ignores real time)")
    live.add_argument("--stop-at", help="lockstep: stop at this virtual time (ISO), e.g. 2017-06-15 for a 2-week demo")
    live.add_argument("--airflow-url", help="default: $AIRFLOW_URL or http://localhost:8080")
    live.add_argument("--reconcile-hours", type=int, default=0,
                      help="lockstep: also run reconcile_landing every N virtual hours (0 = off)")
    live.add_argument("--poll-seconds", type=float, default=2.0)
    live.add_argument("--wait-timeout", type=float, default=3600.0, help="lockstep: max seconds to wait for one DAG run")
    live.set_defaults(fn=cmd_live)
    sp.add_parser("pause").set_defaults(fn=cmd_set_status("paused"))
    sp.add_parser("resume").set_defaults(fn=cmd_set_status("running"))
    sp.add_parser("status").set_defaults(fn=cmd_status)
    a = p.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
