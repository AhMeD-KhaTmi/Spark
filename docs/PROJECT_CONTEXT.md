# Project context for the presentation author

## Scope and source of truth

These notes describe the completed practical project and the HTML presentation prototype. The requirements below come from the original assignment, PROJET 2.docx. The scripts and original run logs are in the repository root. The additional captures and rerun logs are indexed in [execution results](EXECUTION_RESULTS.md).

Fresh TP and SQL runs, dataset inspection, and version checks supplied terminal evidence. Some captures display saved output. The [HTML prototype](../presentation_spark.html) uses the illustrations in [the repository assets folder](../assets/).

## Professor's requirements

The Word document opens with four requirements, quoted exactly:

1. « Faire une présentation du spark NOSQL ».
2. « Donner le syntaxe d’interrogation d’une base de données spark ».
3. « Installer spark ».
4. « Réaliser Cetp en expliquant les détails pas par pas ».

It then gives a Spark SQL and DataFrames practical exercise with **14 numbered questions**. The report addresses them in order. The phrase “Spark NoSQL” is technically imprecise: Spark is a distributed processing engine, while a NoSQL database stores data. The presentation should explain the relationship without calling Spark a database. The assignment also asks for the “last ten lines using `head`”; the project shows both the first ten (`head` equivalent) and the last ten (`tail` equivalent) and explains the contradiction.

## Technologies and verified versions

| Component | Verified value | Evidence |
|---|---|---|
| Operating system | Microsoft Windows NT 10.0.26300.0 | [`install_log.txt`](../install_log.txt) |
| Python | 3.12.10 | installation log and shell banner |
| Java | Eclipse Temurin OpenJDK 17.0.21.1 | `java -version` in installation log |
| Apache Spark / PySpark | 4.3.0 | `spark-submit --version`, PySpark import and shell banner |
| Scala bundled with Spark | 2.13.18 | `spark-submit --version` output |
| Py4J | 0.10.9.9 | checked from the project's Python environment during handover |
| Processing mode | `local[*]` | [`tp_spark_sql.py`](../tp_spark_sql.py) and shell banner |

The assignment's example command points to **Spark 2.3.1** built for Hadoop 2.7. That exact version was not used. The student environment has Python 3.12 and Java 17; the documented working route installed PySpark 4.3.0. This deviation must stay visible in the final presentation. There is no evidence of a Spark 2.3.1 execution.

## Project location and structure

The live project is `D:\ADATA\projet2-spark`. Its Python virtual environment is one directory above at `D:\ADATA\.venv`. Important files:

```text
D:\ADATA\
├── .venv\                              Python environment with PySpark
└── projet2-spark\
    ├── README.md
    ├── rapport_projet2_spark.md         detailed French report
    ├── presentation_spark.html          current nine-slide prototype
    ├── assets\                          three generated illustrations
    ├── data\agents.json                original downloaded dataset
    ├── tp_spark_sql.py
    ├── tp_spark_sql_output.txt
    ├── sql_syntax_demo.py
    ├── sql_syntax_demo_output.txt
    ├── pyspark_shell_session.txt
    ├── install_log.txt
    └── data_inspection.txt
```

Other project files include `build_report.py`, `shell_steps.py`, a preview image and `pyspark_shell_stderr.txt` documenting an unsuccessful attempt to feed commands to a noninteractive shell. The repository README gives instructions for creating a Python environment.

## Installation and environment configuration

The user installed Python 3.12 and Eclipse Temurin Java 17 with `winget`; those successful installer messages were provided in the conversation. PySpark 4.3.0 was installed with `D:\ADATA\.venv\Scripts\python.exe -m pip install pyspark==4.3.0`. `JAVA_HOME` points to `C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot\`. The successful `spark-submit.cmd --version` check set:

```powershell
$env:PYSPARK_PYTHON = 'D:\ADATA\.venv\Scripts\python.exe'
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_HOME = 'D:\ADATA\.venv\Lib\site-packages\pyspark'
```

The standalone TP script itself sets `PYSPARK_PYTHON` to `sys.executable` before creating the `SparkSession`. This fixed a Windows Python worker failure in the original script. A fresh shell may need its `PATH` refreshed from the machine and user environment variables. The warning about missing `winutils.exe` and native Hadoop libraries did not stop this local exercise. See [`install_log.txt`](../install_log.txt) and [EXECUTION_RESULTS.md](EXECUTION_RESULTS.md).

## Dataset

- Original URL: `https://s3-eu-west-1.amazonaws.com/course.oc-static.com/courses/4297166/agents.json`.
- Copied source file: [`../data/agents.json`](../data/agents.json).
- Size: **1,171,439 bytes**; **10,000 lines**; SHA-256 `34FACA4F5FEEAEBA885C52EC23A16EABEE4F2379F53E1DA2F1892427DCE801D2`.
- Format: **JSON Lines**, one object per line. This is why `spark.read.json(...)` works without `multiLine=True`.
- Inferred columns: `country_name` string, `id` long/bigint, `latitude` double, `longitude` double, `sex` string.
- Observed example: first row has `country_name='China'`, `id=227417393`, `latitude=33.15219798270325`, `longitude=100.85840672174572`, `sex='Male'`.

The document calls the example a world population dataset, but the actual file consists of **agent records** with country labels, coordinates and sex. It does not establish a population sampling method or support real demographic conclusions. Do not map its counts to real national populations or treat coordinates as verified real locations.

## Presentation brief in one sentence

Explain what Spark does, how this specific local PySpark environment loads and queries the original JSON Lines file, and what the recorded TP results show; keep architectural and performance claims separate from what the TP actually measured.
