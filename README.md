# Apache Spark Project — Spark SQL and DataFrames

This course project uses PySpark to inspect a JSON Lines dataset, load it into a DataFrame, and compare DataFrame, Spark SQL, and RDD operations. The practical work covers schema inference, filters, counts, `first()`, `show()`, `limit()`, and persistence.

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

The project ran on one Windows machine in Spark's `local[*]` mode. Cache behavior was checked through the storage state and row count. No performance benchmark was recorded.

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

## Project files

| File | Purpose |
| --- | --- |
| [`rapport_projet2_spark.md`](rapport_projet2_spark.md) | French report covering installation, query syntax, and all 14 practical steps. |
| [`tp_spark_sql.py`](tp_spark_sql.py), [`tp_spark_sql_output.txt`](tp_spark_sql_output.txt) | Practical steps 4–14 and their recorded output. |
| [`sql_syntax_demo.py`](sql_syntax_demo.py), [`sql_syntax_demo_output.txt`](sql_syntax_demo_output.txt) | DataFrame and Spark SQL examples, including a physical query plan. |
| [`data_inspection.txt`](data_inspection.txt), [`pyspark_shell_session.txt`](pyspark_shell_session.txt) | Dataset inspection and interactive shell evidence for steps 1–3. |
| [`install_log.txt`](install_log.txt) | Verified versions and setup diagnostics. |
| [`presentation_spark.html`](presentation_spark.html), [`assets/`](assets/) | French presentation prototype and its images. Open the HTML in a browser and use the arrow keys to navigate. |
