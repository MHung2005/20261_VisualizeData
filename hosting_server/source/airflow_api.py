"""Minimal Airflow stable-REST-API client (stdlib only) used by the simulator's lockstep mode.

Needs ``AIRFLOW__API__AUTH_BACKENDS`` to include ``airflow.api.auth.backend.basic_auth`` (set in docker-compose.yml).
Run ids are chosen by the caller and deterministic, so triggering the same boundary twice (e.g. after a simulator
restart) finds the existing run (HTTP 409) instead of starting a second one.
"""
import base64
import json
import os
import time
import urllib.error
import urllib.request

TERMINAL_OK = "success"
TERMINAL_BAD = "failed"


class AirflowError(RuntimeError):
    pass


class AirflowClient:
    def __init__(self, url=None, user=None, password=None, timeout=30):
        self.url = (url or os.environ.get("AIRFLOW_URL", "http://localhost:8080")).rstrip("/")
        user = user or os.environ.get("AIRFLOW_ADMIN_USER", "admin")
        password = password or os.environ.get("AIRFLOW_ADMIN_PASSWORD", "admin")
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
        self.timeout = timeout

    def _call(self, method, path, body=None):
        req = urllib.request.Request(
            f"{self.url}/api/v1{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": self.auth, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, {"detail": e.read().decode(errors="replace")[:300]}
        except urllib.error.URLError as e:
            raise AirflowError(f"cannot reach Airflow at {self.url}: {e.reason}") from e

    def check_dag(self, dag_id):
        code, body = self._call("GET", f"/dags/{dag_id}")
        if code == 401:
            raise AirflowError("Airflow rejected the credentials (AIRFLOW_ADMIN_USER/AIRFLOW_ADMIN_PASSWORD) or the "
                               "basic_auth API backend is not enabled")
        if code == 404:
            raise AirflowError(f"DAG {dag_id} not found (not parsed yet?)")
        if code != 200:
            raise AirflowError(f"GET dag {dag_id}: HTTP {code} {body}")
        if body.get("is_paused"):
            raise AirflowError(f"DAG {dag_id} is paused: unpause it in the Airflow UI, otherwise the run never starts")

    def trigger(self, dag_id, run_id):
        """Create run ``run_id``; an already existing run with that id is reused (idempotent)."""
        code, body = self._call("POST", f"/dags/{dag_id}/dagRuns", {"dag_run_id": run_id, "conf": {}})
        if code not in (200, 409):
            raise AirflowError(f"trigger {dag_id}/{run_id}: HTTP {code} {body}")
        return code == 409

    def state(self, dag_id, run_id):
        code, body = self._call("GET", f"/dags/{dag_id}/dagRuns/{run_id}")
        if code == 404:
            return None
        if code != 200:
            raise AirflowError(f"state {dag_id}/{run_id}: HTTP {code} {body}")
        return body["state"]

    def wait(self, dag_id, run_id, poll=2.0, timeout=3600.0):
        """Block until the run succeeds; raise AirflowError if it fails, vanishes or exceeds ``timeout`` seconds."""
        t0 = time.time()
        while True:
            st = self.state(dag_id, run_id)
            if st == TERMINAL_OK:
                return
            if st == TERMINAL_BAD:
                raise AirflowError(f"{dag_id} run {run_id} FAILED; fix the cause and clear the run in the Airflow UI "
                                   f"(Browse > DAG Runs > Clear), then restart the simulator: it resumes this run")
            if st is None:
                raise AirflowError(f"{dag_id} run {run_id} does not exist (deleted?); restart to re-trigger")
            if time.time() - t0 > timeout:
                raise AirflowError(f"{dag_id} run {run_id} still '{st}' after {timeout:.0f}s")
            time.sleep(poll)

    def run(self, dag_id, run_id, poll=2.0, timeout=3600.0):
        self.trigger(dag_id, run_id)
        self.wait(dag_id, run_id, poll, timeout)
