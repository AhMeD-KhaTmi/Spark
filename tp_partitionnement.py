"""Optional TP step 15: inspect Spark partitions on a single machine."""

import argparse
import json
import os
import socket
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


DATA = Path(__file__).resolve().parent / "data" / "agents.json"
TOTAL_ROWS = 10_000
FRANCE_ROWS = 94


def start_spark(threads, app_name):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master(f"local[{threads}]")
        .appName(app_name)
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def france_count(frame):
    return frame.where(F.col("country_name") == "France").count()


def partition_counts(frame):
    size = frame.rdd.getNumPartitions()
    groups = frame.select(F.spark_partition_id().alias("partition")).groupBy("partition").count()
    counts = {row.partition: row["count"] for row in groups.collect()}
    return [counts.get(index, 0) for index in range(size)]


def verify_layout(original, frame, name, expected_partitions):
    counts = partition_counts(frame)
    if len(counts) != expected_partitions or sum(counts) != TOTAL_ROWS:
        raise RuntimeError(f"{name}: unexpected partition or row counts: {counts}")
    differences = original.exceptAll(frame).unionByName(frame.exceptAll(original))
    if differences.take(1):
        raise RuntimeError(f"{name}: repartitioning changed the multiset of rows")
    france = france_count(frame)
    if france != FRANCE_ROWS:
        raise RuntimeError(f"{name}: expected France={FRANCE_ROWS}, got {france}")
    print(f"{name:<24} {counts} | France={france}", flush=True)
    return {"partitions": counts, "france": france, "identical_rows": True}


def partial_result(index, rows):
    total = france = 0
    for row in rows:
        total += 1
        france += row.country_name == "France"
    yield index, total, france, socket.gethostname(), os.getpid()


def demonstrate(spark, threads):
    sc = spark.sparkContext
    agents = spark.read.json(str(DATA))
    input_counts = partition_counts(agents)
    if sum(input_counts) != TOTAL_ROWS:
        raise RuntimeError(f"Expected {TOTAL_ROWS} input rows, got {sum(input_counts)}")
    print(f"PySpark {spark.version} | {sc.master} | {sum(input_counts)} rows", flush=True)
    print(f"Original partitions: {len(input_counts)} | rows per partition: {input_counts}", flush=True)
    layouts = {}
    for size in (2, 4, 8, 16):
        name = f"repartition({size})"
        layouts[name] = verify_layout(agents, agents.repartition(size), name, size)
    by_country = agents.repartition(4, "country_name")
    layouts["hash(country_name, 4)"] = verify_layout(agents, by_country, "hash(country_name, 4)", 4)
    split_keys = (
        by_country.select("country_name", F.spark_partition_id().alias("partition"))
        .groupBy("country_name").agg(F.countDistinct("partition").alias("locations"))
        .where(F.col("locations") > 1).take(1)
    )
    if split_keys:
        raise RuntimeError("A country was found in multiple hash partitions")

    four = agents.repartition(4)
    layouts["coalesce(2) after 4"] = verify_layout(agents, four.coalesce(2), "coalesce(2) after 4", 2)
    if agents.rdd.getNumPartitions() != len(input_counts):
        raise RuntimeError("The input DataFrame should keep its original partition count")

    print("\nPartial counts with mapPartitionsWithIndex()", flush=True)
    sc.setJobGroup("partition-partials", "TP 15: count France in four partitions")
    try:
        partials = sorted(four.rdd.mapPartitionsWithIndex(partial_result).collect())
        job_ids = sorted(sc.statusTracker().getJobIdsForGroup("partition-partials"))
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)
    hosts = {part[3] for part in partials}
    print("Partition   Total   France   Host                 Python worker PID")
    for index, total, france, host, pid in partials:
        print(f"{index:>9} {total:>7} {france:>8}   {host:<20} {pid}")
    agents.createOrReplaceTempView("agents")
    rdd_count = sum(part[2] for part in partials)
    df_count = france_count(agents)
    sql_count = spark.sql("SELECT COUNT(*) FROM agents WHERE country_name = 'France'").first()[0]
    if sum(part[1] for part in partials) != TOTAL_ROWS or not rdd_count == df_count == sql_count == FRANCE_ROWS:
        raise RuntimeError("The partial, DataFrame and SQL counts do not agree")
    print(f"Global France: {rdd_count} (RDD) = {df_count} (DataFrame) = {sql_count} (SQL)")
    print(f"Observed hosts: {len(hosts)} | Python worker PIDs: {len({part[4] for part in partials})}")
    print(f"Spark Web UI: {sc.uiWebUrl} | Partition demonstration jobs: {job_ids}", flush=True)
    return {
        "spark": spark.version,
        "master": f"local[{threads}]",
        "input_counts": input_counts,
        "layouts": layouts,
        "partials": [
            {"partition": index, "total": total, "france": france, "pid": pid}
            for index, total, france, host, pid in partials
        ],
        "host_count": len(hosts),
        "france": rdd_count,
        "job_ids": job_ids,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--output", type=Path, help="write verified partition results as JSON")
    parser.add_argument("--ui", action="store_true", help="keep the Web UI available until Enter")
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("--threads must be at least 1")
    spark = start_spark(args.threads, "Spark TP - Partitionnement local")
    try:
        result = demonstrate(spark, args.threads)
        if args.output:
            args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        if args.ui:
            input("Press Enter to stop Spark after exploring the Web UI.\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
