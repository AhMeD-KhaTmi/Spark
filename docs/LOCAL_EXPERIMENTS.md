# Cache benchmark and Spark Web UI

Slides 16 and 17 of the [illustrated presentation](../Spark_Presentation_Illustree.html) show two separate runs on Windows with PySpark 4.3.0, Python 3.12.10, Java 17, and `local[*]`. The original JSON file contains 10,000 records and had one input partition in these runs.

## Reproduce the runs

From the repository root, after the [README setup](../README.md#run-the-project-on-windows), run one of these commands in PowerShell.

```powershell
& .\.venv\Scripts\python.exe .\benchmark_spark.py --output .\benchmark_results.json
& .\.venv\Scripts\python.exe .\benchmark_spark.py --ui
```

The benchmark prints the timings. The optional output path lets you save your own result without overwriting the published measurements. The Web UI command prints its address and waits for Enter. Keep that terminal open while using Jobs, Storage and Executors in the browser.

## Benchmark results

| Operation | Median | Observed range |
| --- | ---: | ---: |
| Count France with no Spark persistence | 72.0 ms | 58.3–107.6 ms |
| Count France with all input partitions already cached | 54.6 ms | 51.6–75.8 ms |
| Fill cache with `persist()` and a count of all 10,000 records | 99.8 ms | 86.8–129.6 ms |

Eight pairs were measured after warming up both query paths. The order alternated between pairs. Each cached trial followed a fresh fill and was cleaned up with blocking `unpersist()`. Every timed France count returned 94. The script measures wall clock time around `count()`; Spark startup and schema inference are outside the measurement. The fill metric times the action that materializes the cache. The operating system file cache was left alone.

The cached count had a lower median in this run. The trial ranges overlap, and filling the cache carries a separate cost. These measurements describe a single query on a single machine. API selection, thread count, dataset size and cluster performance were outside the experiment.

[Raw measurements per trial](assets/experiments/benchmark_results.json) · [Benchmark and UI script](../benchmark_spark.py)

## Web UI evidence

These are screenshots of the running Spark Web UI in Edge. This separate demo was captured on 28 December 2026. Its per-job durations differ from the wall clock benchmark above.

| Capture | What to point out in the defense |
| --- | --- |
| [Jobs and DAG](assets/experiments/spark_ui_job.png) | Job 2 belongs to the France query. The DAG shows the dependency across its stages. Stage 3 reports one successful task. The upstream stage appears skipped for this final job, after a prior job in the same query. |
| [Storage](assets/experiments/spark_ui_storage.png) | After the full count, Spark reports one of one partitions cached, 276.6 KiB in memory, and 0 B on disk for this cached dataset. |
| [Executors](assets/experiments/spark_ui_executors.png) | The executor list shows the local driver with 12 cores available. Task totals summarize the demo application, including work beyond the final France job. |
