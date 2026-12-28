"""Optional TP step 16: benchmark six local thread and partition configurations."""

import argparse
import csv
import hashlib
import json
import platform
import statistics
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from tp_partitionnement import DATA, FRANCE_ROWS, TOTAL_ROWS, france_count, start_spark


CONFIGS = ((1, 1), (4, 1), (4, 2), (4, 4), (4, 8), (4, 16))
TRIALS = 8
WARMUPS = 2
METRICS = ("prepare_ms", "end_to_end_ms", "materialized_ms")


def ms_since(start):
    return (perf_counter_ns() - start) / 1_000_000


def checked_france(frame):
    count = france_count(frame)
    if count != FRANCE_ROWS:
        raise RuntimeError(f"France count: {count}, expected {FRANCE_ROWS}")
    return count


def run_trial(agents, partitions):
    # One-partition cases intentionally retain the original scan partition.
    # Persist in every case so preparation does equivalent work and fully
    # materializes the layout before either identical count is run.
    start = perf_counter_ns()
    layout = (agents if partitions == 1 else agents.repartition(partitions)).persist()
    try:
        if layout.count() != TOTAL_ROWS:
            raise RuntimeError("Materialization did not read all input rows")
        prepared = ms_since(start)
        count = checked_france(layout)
        end_to_end = ms_since(start)
        query_start = perf_counter_ns()
        checked_france(layout)
        materialized = ms_since(query_start)
        actual = layout.rdd.getNumPartitions()
        if actual != partitions:
            raise RuntimeError(f"Expected {partitions} actual partitions, got {actual}")
        return {
            "actual_partitions": actual,
            "france": count,
            "prepare_ms": prepared,
            "end_to_end_ms": end_to_end,
            "materialized_ms": materialized,
        }
    finally:
        layout.unpersist(blocking=True)


def describe(values):
    return {
        "min": min(values),
        "max": max(values),
        "mean": statistics.mean(values),
        "median": statistics.median(values),
        "stdev": statistics.stdev(values),
    }


def run_configuration(threads, partitions):
    spark = start_spark(threads, f"Spark TP Benchmark {threads} threads {partitions} partitions")
    try:
        agents = spark.read.json(str(DATA))
        source_partitions = agents.rdd.getNumPartitions()
        if source_partitions != 1:
            raise RuntimeError(f"This benchmark expects one input partition, got {source_partitions}")
        for _ in range(WARMUPS):
            run_trial(agents, partitions)
        trials = [{"trial": i, **run_trial(agents, partitions)} for i in range(1, TRIALS + 1)]
        result = {
            "threads": threads,
            "partitions": partitions,
            "spark": spark.version,
            "master": spark.sparkContext.master,
            "input_partitions": source_partitions,
            "trials": trials,
            "summary": {metric: describe([trial[metric] for trial in trials]) for metric in METRICS},
        }
        medians = " | ".join(f"{name}={result['summary'][name]['median']:.1f}" for name in METRICS)
        print(f"{result['master']}, partitions={partitions} | {medians} | France=94", flush=True)
        return result
    finally:
        spark.stop()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def run_suite(output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as directory:
        results = []
        for index, (threads, partitions) in enumerate(CONFIGS, start=1):
            partial = Path(directory) / f"experiment-{index}.json"
            print(f"Experiment {index}/{len(CONFIGS)}: local[{threads}], partitions={partitions}", flush=True)
            subprocess.run(
                [sys.executable, __file__, "--configuration", str(threads), str(partitions),
                 "--worker-output", str(partial)],
                check=True,
            )
            results.append(json.loads(partial.read_text(encoding="utf-8")))
    report = {
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "dataset_rows": TOTAL_ROWS,
        "dataset_sha256": hashlib.sha256(DATA.read_bytes()).hexdigest(),
        "warmups_per_configuration": WARMUPS,
        "trials_per_configuration": TRIALS,
        "results": results,
    }
    write_json(output_dir / "benchmark_partitionnement.json", report)
    with (output_dir / "benchmark_partitionnement.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            "threads", "partitions", "trial", "actual_partitions", "france", *METRICS,
        ])
        writer.writeheader()
        for result in results:
            for trial in result["trials"]:
                writer.writerow({"threads": result["threads"], "partitions": result["partitions"], **trial})
    with (output_dir / "benchmark_partitionnement_summary.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            "threads", "partitions", "metric", "min", "max", "mean", "median", "stdev",
        ])
        writer.writeheader()
        for result in results:
            for metric, stats in result["summary"].items():
                writer.writerow({"threads": result["threads"], "partitions": result["partitions"],
                                 "metric": metric, **stats})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("partition_benchmark_results"))
    parser.add_argument("--configuration", nargs=2, type=int, help=argparse.SUPPRESS)
    parser.add_argument("--worker-output", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.configuration:
        configuration = tuple(args.configuration)
        if configuration not in CONFIGS or not args.worker_output:
            parser.error("invalid internal benchmark configuration or missing --worker-output")
        write_json(args.worker_output, run_configuration(*configuration))
    else:
        run_suite(args.output_dir)


if __name__ == "__main__":
    main()
