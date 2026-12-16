"""Airflow 2.11. Register a JSONL candidate manifest before triggering this DAG."""

import hashlib
import os
from datetime import timedelta

import httpx
import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context
from airflow.sensors.base import PokeReturnValue


def request(path, payload=None):
    headers = {}
    if os.getenv("AAP_ACCESS_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["AAP_ACCESS_TOKEN"]
    with httpx.Client(
        base_url=os.getenv("AAP_URL", "http://127.0.0.1:8090") + "/api", headers=headers, timeout=90
    ) as c:
        res = c.get(path) if payload is None else c.post(path, json=payload)
        res.raise_for_status()
        return res.json()


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15)},
)
def aap_candidates():
    @task
    def submit():
        params = get_current_context()["dag_run"].conf
        partition = params["partition"]
        dataset = params["dataset"]
        recipe = params["recipe"]
        key = "air-" + hashlib.sha256(f"{dataset}/{partition}/{recipe}".encode()).hexdigest()[:24]
        payload = {
            "batch_id": key,
            "submission_key": key,
            "dataset": dataset,
            "budget": params["budget"],
            "recipe": recipe,
            "clips": params.get("clips", []),
            "policy": params.get("policy", "manual"),
        }
        if request("/preflight", payload)["issues"]:
            raise AirflowFailException("Candidate preflight failed")
        return request("/batches", payload)["id"]

    @task.sensor(mode="reschedule", poke_interval=30, timeout=86400)
    def published(batch):
        status = request(f"/batches/{batch}")
        if status["state"] in ("failed", "canceled", "terminated", "timed_out") or (
            status["state"] == "completed" and any(status["counts"].get(k) for k in ["invalid", "failed"])
        ):
            raise AirflowFailException("Resolve failed members before downstream training")
        receipt = status["published"]
        ready = bool(
            receipt
            and not status["stale"]
            and status["state"] == "completed"
            and receipt == status["delivery"]
            and receipt["ready"]
            and not receipt["missing"]
        )
        return PokeReturnValue(is_done=ready, xcom_value=receipt if ready else None)

    @task
    def downstream(receipt):
        # Pass this small immutable reference to spark_consume.py in the existing Spark environment.
        return {key: receipt[key] for key in ("batch_id", "revision", "snapshot_id", "table", "digest")}

    downstream(published(submit()))


workflow = aap_candidates()
