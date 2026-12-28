"""Measure repeated DataFrame counts and demonstrate their Spark Web UI."""

import argparse
import json
import os
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DATA = Path(__file__).resolve().parent / "data" / "agents.json"
EXPECTED_ROWS = 10_000
EXPECTED_FRANCE_ROWS = 94
PAIRS = 8


def checked_count(frame, expected):
    start = perf_counter_ns()
    rows = frame.count()
    elapsed_ms = (perf_counter_ns() - start) / 1_000_000
    if rows != expected:
        raise RuntimeError(f"Expected {expected:,} rows, got {rows:,}")
    return elapsed_ms


def run_benchmark(spark, agents):
    france = agents.where(F.col("country_name") == "France")
    partitions = agents.rdd.getNumPartitions()

    # Warm up both query paths before recording any observations.
    for _ in range(2):
        checked_count(france, EXPECTED_FRANCE_ROWS)
    agents.persist()
    checked_count(agents, EXPECTED_ROWS)
    for _ in range(2):
        checked_count(france, EXPECTED_FRANCE_ROWS)
    agents.unpersist(blocking=True)

    trials = []
    for index in range(PAIRS):
        order = ("without_cache", "with_cache")
        if index % 2:
            order = order[::-1]
        trial = {"pair": index + 1, "order": order}
        for condition in order:
            if condition == "with_cache":
                agents.persist()
                try:
                    trial["cache_fill_ms"] = checked_count(agents, EXPECTED_ROWS)
                    trial[condition] = checked_count(france, EXPECTED_FRANCE_ROWS)
                finally:
                    agents.unpersist(blocking=True)
            else:
                trial[condition] = checked_count(france, EXPECTED_FRANCE_ROWS)
        trials.append(trial)
        print(f"Completed pair {index + 1}/{PAIRS}", flush=True)

    return {
        "utc": datetime.now(timezone.utc).isoformat(),
        "spark": spark.version,
        "python": platform.python_version(),
        "os": platform.system(),
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "input_partitions": partitions,
        "dataset_rows": EXPECTED_ROWS,
        "france_rows": EXPECTED_FRANCE_ROWS,
        "trials": trials,
        "median_ms": {
            key: median(trial[key] for trial in trials)
            for key in ("without_cache", "with_cache", "cache_fill_ms")
        },
    }


def show_web_ui(spark, agents):
    sc = spark.sparkContext
    sc.setJobGroup("france", "TP: count France from the JSON file")
    france = agents.where(F.col("country_name") == "France")
    checked_count(france, EXPECTED_FRANCE_ROWS)

    sc.setJobGroup("materialize", "TP: materialize agents in Spark storage")
    agents.persist()
    checked_count(agents, EXPECTED_ROWS)
    print(f"Spark Web UI: {sc.uiWebUrl}", flush=True)
    print(f"France: {EXPECTED_FRANCE_ROWS} | Input partitions: {agents.rdd.getNumPartitions()}", flush=True)
    print(f"France job IDs: {sc.statusTracker().getJobIdsForGroup('france')}", flush=True)
    print(f"Storage level: {agents.storageLevel}", flush=True)
    try:
        input("Press Enter to stop Spark after exploring the UI.\n")
    finally:
        agents.unpersist(blocking=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ui", action="store_true", help="run the interactive Web UI demonstration")
    parser.add_argument("--output", type=Path, help="save benchmark observations as JSON")
    args = parser.parse_args()
    if args.ui and args.output:
        parser.error("--output is only valid when measuring the benchmark")

    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("Spark TP - France count" if args.ui else "Spark TP - Cache benchmark")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        # Schema inference and Spark startup happen outside the timed trials.
        agents = spark.read.json(str(DATA))
        if args.ui:
            show_web_ui(spark, agents)
        else:
            result = run_benchmark(spark, agents)
            output = json.dumps(result, indent=2) + "\n"
            if args.output:
                args.output.write_text(output, encoding="utf-8")
            print(output, end="")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
