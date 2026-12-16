"""Read an explicitly published AAP revision with Spark 3.5 and Iceberg. Run via spark-submit."""

import argparse
import json
import os

import httpx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def consume(spark, receipt, candidates):
    if not receipt["ready"] or receipt["missing"]:
        raise ValueError("Incomplete delivery")
    audit = (
        spark.read.format("iceberg")
        .option("snapshot-id", str(receipt["snapshot_id"]))
        .load(receipt["metadata"])
        .where(
            (F.col("batch_id") == receipt["batch_id"])
            & (F.col("recipe_version") == receipt["recipe_version"])
        )
    )
    n = audit.agg(F.count("*"), F.countDistinct("task_id")).first()
    if n[0] != receipt["rows"] or n[1] != receipt["rows"]:
        raise ValueError("Snapshot membership mismatch")
    released = audit.where("status='accepted'").withColumn(
        "weather", F.get_json_object("annotation", "$.scene.weather")
    )
    keys = ["clip_id", "dataset", "snapshot", "source_bag"]
    for key in keys[1:]:
        field = "bag_id" if key == "source_bag" else key
        released = released.withColumn(key, F.get_json_object("source", "$." + field))
    selected = candidates.withColumnRenamed("bag_id", "source_bag").dropDuplicates()
    joined = released.join(selected, keys, "inner")
    counts = joined.agg(F.count("*"), F.countDistinct("task_id")).first()
    if counts[0] != receipt["counts"]["accepted"] or counts[1] != counts[0]:
        raise ValueError("Candidate join lost or duplicated rows")
    return joined


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("batch")
    p.add_argument("candidates")
    p.add_argument("--url", default="http://127.0.0.1:8090")
    p.add_argument("--revision", type=int, required=True)
    args = p.parse_args()
    headers = {}
    if os.getenv("AAP_ACCESS_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["AAP_ACCESS_TOKEN"]
    with httpx.Client(base_url=args.url + "/api", headers=headers, timeout=60) as c:
        data = c.get(f"/batches/{args.batch}/results", params={"training": "true", "revision": args.revision})
        data.raise_for_status()
        receipt = data.json()["receipt"]
        spark = SparkSession.builder.appName("AAP snapshot consumer").getOrCreate()
        try:
            rows = consume(spark, receipt, spark.read.json(args.candidates))
            # For pilot-sized deliveries, verify every released key and annotation against the API.
            expected = {r["task_id"]: (r["revision"], r["annotation"]) for r in data.json()["rows"]}
            for row in rows.select("task_id", "revision", "annotation").toLocalIterator():
                if expected.pop(row.task_id, None) != (row.revision, json.loads(row.annotation)):
                    raise ValueError("Published annotation differs from snapshot")
            if expected:
                raise ValueError("Snapshot omits published annotations")
            rows.select("task_id", "clip_id", "weather").orderBy("clip_id").show(20, False)
        finally:
            spark.stop()
        c.post(
            f"/batches/{args.batch}/actions/ack",
            json={
                "revision": receipt["revision"],
                "note": "spark-consumer",
                "operation_id": f"spark-{receipt['revision']}",
            },
        ).raise_for_status()
