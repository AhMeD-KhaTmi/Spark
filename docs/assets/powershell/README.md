# PowerShell captures for the final presentation

On 28 December 2026, a Python script ran the documented TP operations on the original JSON dataset using PySpark 4.3.0 in Windows PowerShell. The script printed the matching expressions above their actual outputs. The expressions marked with `>>>` were echoed by the script for readability.

Each PNG captures the visible portion of the Windows Terminal tab directly during that run. The original installation screenshots and the archived interactive PySpark transcript come from earlier evidence and are labeled separately in the [evidence index](../../EXECUTION_RESULTS.md).

| Screenshot | Output from the live run |
| --- | --- |
| [JSON and counts](powershell_load.png) | Inferred schema, 10,000 total records, 1,812 China records, 94 France records, and 41 France records with negative latitude. |
| [show()](powershell_show.png) | The full default display of 20 France rows. |
| [limit(10).show()](powershell_limit.png) | The ten rows returned for display after applying the limit. |
| [Cache and RDD](powershell_cache.png) | The cache status, the count of all 10,000 records, and 94 France records in both the RDD and the DataFrame. |
| [Spark SQL](powershell_sql.png) | The five largest country counts in the file and the France total of 94. |

The [final presentation](../../../Spark_Presentation_Finale.html) embeds all five captures. The [benchmark and Spark Web UI](../../LOCAL_EXPERIMENTS.md) come from separate runs, also documented in the repository.
