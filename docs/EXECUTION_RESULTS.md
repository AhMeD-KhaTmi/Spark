# Execution results and evidence inventory

All results below are taken from archived source files. The copied logs are the authoritative full outputs; this page selects values relevant to a presentation. The original TP did not time queries. The later [local experiments](LOCAL_EXPERIMENTS.md) record the cache benchmark and Web UI evidence.

## Evidence index

| Evidence | What it contains |
|---|---|
| [`install_log.txt`](../install_log.txt) | OS, Java, Python and PySpark versions; failed and successful `spark-submit --version` checks. |
| [`data_inspection.txt`](../data_inspection.txt) | File size, 10,000-line count, first bytes, first ten and last ten JSON lines. |
| [`pyspark_shell_session.txt`](../pyspark_shell_session.txt) | Real interactive PySpark 4.3.0 banner, `spark`/`sc` availability, steps 3–14 and a smoke test. Terminal control codes were stripped when this transcript was archived. |
| [`tp_spark_sql_output.txt`](../tp_spark_sql_output.txt) | Real standalone TP output for steps 4–14, including the full 20-row `show()` table and 10-row `limit(10).show()` table. |
| [`sql_syntax_demo_output.txt`](../sql_syntax_demo_output.txt) | Real SQL/DataFrame syntax demonstration and a physical `explain()` plan. |
| [`pyspark_shell_stderr.txt`](../pyspark_shell_stderr.txt) | Error from the first, noninteractive shell piping attempt. |
| [`tp_execution_terminal.png`](assets/evidence/tp_execution_terminal.png) | **Real Windows Terminal screenshot** captured during a fresh run of the unchanged TP script; shows the command, exit code and verbatim selected result lines. |
| [`installation_terminal.png`](assets/evidence/installation_terminal.png) | **Real Windows Terminal screenshot** of fresh `python --version`, `java -version` and `spark-submit.cmd --version` commands, with Spark exit code 0. |
| [`dataset_terminal.png`](assets/evidence/dataset_terminal.png) | **Real Windows Terminal screenshot** of direct file inspection: bytes, line count, first ten and last ten JSON records. |
| [`shell_terminal.png`](assets/evidence/shell_terminal.png) | Real terminal screenshot **displaying the archived interactive PySpark transcript**, including SparkSession and `spark.range(5).show()`; the image itself labels it as a saved transcript. |
| [`show_terminal.png`](assets/evidence/show_terminal.png) | Real terminal screenshot **displaying a verbatim excerpt of the fresh TP log**: the 20-row `show()` result. |
| [`limit_terminal.png`](assets/evidence/limit_terminal.png) | Real terminal screenshot **displaying a verbatim excerpt of the fresh TP log**: the 10-row `limit(10).show()` result. |
| [`sql_terminal.png`](assets/evidence/sql_terminal.png) | Real terminal screenshot **displaying a verbatim excerpt of the saved fresh SQL run**: first SQL result table, France API/SQL equality, and physical-plan filter. |
| [`tp_fresh_run_output.txt`](assets/evidence/tp_fresh_run_output.txt) | Full raw output from the fresh run shown in the terminal screenshot. |
| [`sql_fresh_run_output.txt`](assets/evidence/sql_fresh_run_output.txt) | Full raw output from a separate fresh run of the unchanged SQL demonstration. |
| [`assets/prototype_screenshots/`](assets/prototype_screenshots/) | Captures of the **current HTML prototype**, not of TP execution. |

The **original project and supplied attachment had no TP execution screenshot**. The handover now contains seven real Windows Terminal captures. `tp_execution_terminal.png`, `installation_terminal.png` and `dataset_terminal.png` show fresh runs or direct commands. The shell, `show()`, `limit(10)` and SQL captures show **saved authentic output displayed in a terminal** and are labeled that way. They are not screenshots taken at the moment of the original Spark action. The matching raw logs give full context. The [later Web UI captures](LOCAL_EXPERIMENTS.md#web-ui-evidence) show the separate demonstration run. The prototype slide captures must not be relabeled as execution evidence.

## Installation verification: recorded output

From `install_log.txt`:

```text
OS: Microsoft Windows NT 10.0.26300.0
Python: Python 3.12.10
Java: openjdk version "17.0.21.1" 2026-11-17
PySpark: 4.3.0
```

After configuration, `spark-submit.cmd --version` printed `version 4.3.0` and `Using Scala version 2.13.18, OpenJDK 64-Bit Server VM, 17.0.21.1`, and the log records `spark-submit exit code: 0`. The interactive shell printed:

```text
Spark context available as 'sc' (master = local[*], app id = local-1797460878776).
SparkSession available as 'spark'.
<class 'pyspark.sql.session.SparkSession'>
```

The shell smoke test `spark.range(5).show()` displayed IDs 0, 1, 2, 3 and 4. Do not treat the app ID as a stable value for later runs.

## Dataset verification

The original URL returned a downloadable JSON file. The copied dataset is **1,171,439 bytes** and **10,000 lines**; SHA-256: `34FACA4F5FEEAEBA885C52EC23A16EABEE4F2379F53E1DA2F1892427DCE801D2`. The first two lines are separate valid JSON objects, so the file is JSON Lines. `data_inspection.txt` contains all twenty `head`/`tail` lines. The source's first record is China, ID 227417393; its final record is India, ID 1506725528.

## Key TP results

| Operation | Actual recorded result | Source |
|---|---|---|
| `spark.read.json(...)`; `printSchema()` | `DataFrame[country_name: string, id: bigint, latitude: double, longitude: double, sex: string]` | TP output, step 4 |
| Country spelling check | `China present: True`; `Chine present: False` | TP output, before step 6 |
| `chinese_agents.count()` | **1,812** | TP output, step 6 |
| `french_agents.first()` | `Row(country_name='France', id=5130782577, latitude=-0.21142875508479517, longitude=-0.003950214433749498, sex='Female')` | TP output, step 7 |
| `chinese_agents.first()` | `Row(country_name='China', id=227417393, latitude=33.15219798270325, longitude=100.85840672174572, sex='Male')` | TP output, step 8 |
| `print(agent.country_name, agent.id)` | `France 5130782577` | TP output, step 9 |
| Two separate `.filter()` calls | **41** | TP output, step 10 |
| One filter with `(condition) & (condition)` | **41** | TP output, step 10 |
| `french_agents.show()` | 20 printed rows; log says `only showing top 20 rows` | TP output, step 11 |
| `french_agents.limit(10).show()` | 10 printed rows | TP output, step 12 |
| `agents.persist()` and `agents.count()` | `is_cached: True`; `storageLevel: Disk Memory Deserialized 1x Replicated`; `count apres persist: 10000` | TP output, step 13 |
| RDD France count | `RDD France: 94` | TP output, step 14 |
| DataFrame France count | `DataFrame France: 94` | TP output, step 14 |

The expected assignment values **`France 5130782577`** and **41** match the actual original-file run. The full step-by-step outputs, including tables, are reproduced in [TP_QUESTIONS_AND_SOLUTIONS.md](TP_QUESTIONS_AND_SOLUTIONS.md).

## Additional SQL demonstration results

The separate syntax demonstration reported `ET: 41`, `OU: 1906`, `NON: 8188`, `ISIN: 1906`, `LIKE: 95`, `BETWEEN: 244`, `Pays distincts: 168`, and `SQL vs API France: 94 94`. These values belong to **this teaching file and these exact filter expressions**. They are not national population statistics. Its `explain()` output contains `FileScan json` and `PushedFilters: [IsNotNull(country_name), EqualTo(country_name,France)]`. The log also shows the example country-to-continent join, which used a tiny hand-built lookup for France and China; it did not join an external geographic database.

## Problems encountered and resolution

1. **Python and Java commands not initially found after installation.** The user ran `winget` successfully, but the existing PowerShell process had an old `PATH`; `python` resolved to the Windows Store alias and `java` was not found. Refreshing `PATH` from the machine and user variables and setting `JAVA_HOME` made both executable. The installed Python and Java executables were independently verified by their absolute paths.
2. **RDD Python worker failure in an earlier script.** The user-provided log shows `Python was not found`, then `Python worker failed to connect back` at `.rdd.filter(...).count()`. The final `tp_spark_sql.py` sets `os.environ['PYSPARK_PYTHON'] = sys.executable` before starting Spark. The later TP log shows both RDD and DataFrame France counts as 94. See the [final script](../tp_spark_sql.py) and the [recorded run](../tp_spark_sql_output.txt).
3. **First `spark-submit --version` verification failed.** It reported `Failed to find Spark jars directory` with the Python alias problem. After setting `SPARK_HOME` to the PySpark package path and `PYSPARK_PYTHON` to the virtual-environment executable, `spark-submit --version` exited 0. Both attempts are preserved in `install_log.txt`.
4. **First piped shell attempt failed.** Feeding commands into a noninteractive Python process did not run the PySpark startup script, so `spark` was undefined (`NameError`). A real interactive `pyspark.cmd` session was then captured successfully; its transcript has the required banner.
5. **Windows Hadoop warnings.** Spark printed missing `winutils.exe`/native Hadoop warnings. The local JSON TP and SQL demonstration still completed. Do not say the warnings were removed or that all Windows/Hadoop functions were validated.

## Performance evidence

See the [local experiments](LOCAL_EXPERIMENTS.md#benchmark-results) for the raw timings and method. The benchmark compares the same local count with and without Spark persistence. The original TP records the correctness of the RDD, DataFrame, and SQL results.
