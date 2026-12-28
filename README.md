# Apache Spark Project — Spark SQL and DataFrames

This course project uses PySpark to inspect a JSON Lines dataset, load it into a DataFrame, and compare DataFrame, Spark SQL, and RDD operations. The practical work covers schema inference, filters, counts, `first()`, `show()`, `limit()`, and persistence.

## Presentation

[Download the final French presentation](Spark_Presentation_Finale.html) and open the HTML file in a browser. The main talk has 20 slides, with five per presenter. It follows the original 14-step TP, then shows the results, cache benchmark, and Spark Web UI evidence. A 24-slide appendix holds the detailed commands, query examples, and the optional partitioning experiments. Images are embedded. Use the arrow keys for the talk, O for the grouped overview, and N for speaker notes.

## Dataset and results

The [course dataset](https://s3-eu-west-1.amazonaws.com/course.oc-static.com/courses/4297166/agents.json) contains **10,000 JSON records**, one per line. The five fields are `id`, `country_name`, `sex`, `latitude`, and `longitude`. The scripts expect the dataset at `data/agents.json`.

| Check | Observed result |
| --- | --- |
| Records with `country_name == "China"` | 1,812 |
| Records with `country_name == "France"` | 94 with the DataFrame API, RDD API, and Spark SQL |
| French records with negative latitude | 41 with chained filters and with a single combined filter |
| First French record returned in the recorded run | `France 5130782577` |
| Rows displayed | 20 with `show()`, 10 with `limit(10).show()` |
| Persistence | `is_cached: True`, followed by a count of 10,000 rows |

The project ran on one Windows machine in Spark's `local[*]` mode. Cache behavior was checked through the storage state and row count. A separate local benchmark measured the France count with and without Spark caching.

## Run the project on Windows

The verified environment was **Python 3.12.10**, **Java 17.0.21.1**, and **PySpark 4.3.0**. The assignment's example uses Spark 2.3.1. The results above came from PySpark 4.3.0.

From the project folder, with Python 3.12 and a JDK 17 installed, use PowerShell. If needed, set `JAVA_HOME` to the JDK installation directory before running the commands.

```powershell
java -version
py -3.12 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install pyspark==4.3.0
& .\.venv\Scripts\python.exe .\tp_spark_sql.py
& .\.venv\Scripts\python.exe .\sql_syntax_demo.py
```

Both scripts read `data/agents.json` and use the active Python interpreter for Spark's Python workers.

To try the interactive commands from `pyspark_shell_session.txt`, start PySpark from the data directory:

```powershell
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
Push-Location .\data
try {
    & ..\.venv\Scripts\pyspark.cmd
} finally {
    Pop-Location
}
```

## Screenshots and execution evidence

The final presentation adds five [direct PowerShell captures](docs/assets/powershell/README.md) from a live PySpark run. The earlier evidence remains below.

![Windows Terminal showing a successful Spark practical run, cache status and matching France counts](docs/assets/evidence/tp_execution_terminal.png)

| Capture | What it shows |
| --- | --- |
| [Installation](docs/assets/evidence/installation_terminal.png) | Python, Java and Spark versions from fresh version checks. |
| [Dataset](docs/assets/evidence/dataset_terminal.png) | File size, line count and the first and last ten records. |
| [PySpark shell](docs/assets/evidence/shell_terminal.png) | Archived interactive transcript showing the SparkSession and a smoke test. |
| [TP execution](docs/assets/evidence/tp_execution_terminal.png) | Fresh run with exit code 0, recorded counts, and cache status. |
| [`show()`](docs/assets/evidence/show_terminal.png) and [`limit(10).show()`](docs/assets/evidence/limit_terminal.png) | Saved TP output showing 20 and 10 rows respectively. |
| [SQL demo](docs/assets/evidence/sql_terminal.png) | Saved SQL output including the France count and physical plan. |

The images are Windows Terminal captures. The shell, display tables, and SQL images show saved output. See the [evidence index](docs/EXECUTION_RESULTS.md), [TP rerun log](docs/assets/evidence/tp_fresh_run_output.txt), [SQL rerun log](docs/assets/evidence/sql_fresh_run_output.txt), and [capture provenance](docs/assets/evidence/CAPTURE_PROVENANCE.md).

## Cache benchmark and Spark Web UI

The France count returned 94 in every trial. Its median was **72.0 ms without Spark caching** and **54.6 ms with the cache already populated**. Filling the cache took **99.8 ms** on median. These are measurements of one local query.

[Method, commands and results](docs/LOCAL_EXPERIMENTS.md) · [Raw measurements](docs/assets/experiments/benchmark_results.json) · [Job and DAG](docs/assets/experiments/spark_ui_job.png) · [Storage](docs/assets/experiments/spark_ui_storage.png) · [Executors](docs/assets/experiments/spark_ui_executors.png)

## Optional TP 15–16: local partitioning

The original JSON scan produced one partition. With `local[4]`, four round-robin partitions each held 2,500 rows. Hashing by country put 5,318 rows in the largest partition. Every layout preserved all 10,000 rows and still gave 94 France records.

The benchmark covers six configurations, with eight measured trials each. The [partitioning guide](docs/PARTITIONING.md) explains the methods, Windows and Linux commands, recorded results and limitations. See the [real PowerShell capture](docs/assets/partitioning/partition_terminal.png), [Spark Web UI stage](docs/assets/partitioning/partition_ui_stage.png), and [timing chart](docs/assets/partitioning/benchmark_partitionnement.svg).

```powershell
& .\.venv\Scripts\python.exe .\tp_partitionnement.py --threads 4 --ui
& .\.venv\Scripts\python.exe .\benchmark_partitionnement.py
```

## Project and defense notes

- [Assignment requirements and environment](docs/PROJECT_CONTEXT.md)
- [All 14 TP questions with code and results](docs/TP_QUESTIONS_AND_SOLUTIONS.md)
- [Spark concepts and what the TP demonstrates](docs/TECHNICAL_CONCEPTS.md)
- [HTML prototype review](docs/PROTOTYPE_REVIEW.md) and [suggested slide plan](docs/RECOMMENDED_SLIDE_PLAN.md)
- [Defense questions and answers](docs/DEFENSE_QUESTIONS.md)

## Project files

| File | Purpose |
| --- | --- |
| [`rapport_projet2_spark.md`](rapport_projet2_spark.md) | French report covering installation, query syntax, and all 14 practical steps. |
| [`tp_spark_sql.py`](tp_spark_sql.py), [`tp_spark_sql_output.txt`](tp_spark_sql_output.txt) | Practical steps 4–14 and their recorded output. |
| [`sql_syntax_demo.py`](sql_syntax_demo.py), [`sql_syntax_demo_output.txt`](sql_syntax_demo_output.txt) | DataFrame and Spark SQL examples, including a physical query plan. |
| [`data_inspection.txt`](data_inspection.txt), [`pyspark_shell_session.txt`](pyspark_shell_session.txt) | Dataset inspection and interactive shell evidence for steps 1–3. |
| [`tp_partitionnement.py`](tp_partitionnement.py), [`benchmark_partitionnement.py`](benchmark_partitionnement.py) | Optional steps 15–16 with measured local partitioning experiments. |
| [`install_log.txt`](install_log.txt) | Verified versions and setup diagnostics. |
| [`Spark_Presentation_Finale.html`](Spark_Presentation_Finale.html) | French presentation with a 20-slide main talk and a 24-slide technical appendix. |
| [`Spark_Presentation_Illustree.html`](Spark_Presentation_Illustree.html) | Earlier illustrated presentation. |
| [`presentation_spark.html`](presentation_spark.html), [`assets/`](assets/) | Earlier presentation prototype and its images. |
