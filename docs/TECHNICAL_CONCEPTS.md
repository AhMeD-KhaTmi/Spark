# Technical concepts and evidence boundary

This document distinguishes **observed in this TP** from **background theory**. The source code and logs are copied under [`assets/evidence/`](assets/evidence/). The conceptual diagram [`assets/local_spark_architecture.svg`](assets/local_spark_architecture.svg) is a handover aid, not a screenshot or measured execution trace.

| Concept | What it means | Evidence from this TP | What was not tested |
|---|---|---|---|
| Apache Spark | Distributed data processing engine that plans tasks over data partitions. | Spark 4.3.0 banner, `SparkSession`, DataFrame jobs and RDD count ran in `local[*]`. | A multi-machine cluster, fault recovery, scale-out throughput. |
| Architecture | Driver coordinates a plan and tasks; cluster mode can use executors on worker machines. | The script constructs a local session with `.master('local[*]')`; the shell banner confirms `master = local[*]`. | YARN, Kubernetes, Standalone cluster manager and remote executors were not deployed. |
| `SparkSession` | Main entry point for reading data and running SQL in modern Spark. | Shell prints `SparkSession available as 'spark'`; `print(type(spark))` prints `<class 'pyspark.sql.session.SparkSession'>`. | Multiple concurrent sessions or session isolation. |
| Driver | Process that builds query plans, starts jobs and receives results. | The Python script/shell acts as the driver-side application; `count()`, `first()` and `show()` return results to it. | Driver memory stress or failure recovery. |
| Executors and tasks | Components that execute work over partitions; in a cluster they may run on separate machines. | Spark task stage messages appear in logs while the job runs locally. The RDD lambda required a Python worker. | Separate remote executor hosts, executor scaling or resource allocation measurements. |
| Distributed processing | Work is represented as partitioned tasks. | Spark uses `local[*]`, and stage messages appear; the API is capable of distributed execution. | The file was only 10,000 lines and processed on one PC. Do not say this TP proved cluster speedup. |
| Spark SQL | Structured data engine exposed through DataFrame expressions and SQL strings. | `spark.read.json`, a temporary view, `spark.sql(...)`, aggregations and `explain()` ran. SQL and DataFrame counting France both return 94. | Persistent SQL tables, JDBC connections, optimizer benchmarks. |
| DataFrame | Distributed collection of named, typed columns. | `agents` has `country_name` string, `id` long, `latitude`/`longitude` double and `sex` string; `filter` returns another DataFrame. | Schema evolution, joins over large real datasets, data quality validation. |
| RDD | Lower-level distributed collection. It can hold structured `Row` objects but does not use the same schema-aware DataFrame optimizer for a Python lambda. | `agents.rdd.filter(lambda row: row.country_name == 'France').count()` returns 94. | Comparative RDD/DataFrame runtime or memory use. |
| Transformation | Operation that returns a new logical collection. | `filter`, `limit`, `select`, `withColumn` and `groupBy` appear in scripts. | No custom lineage visualization was captured. |
| Action | Operation that requests a result and triggers execution. | `count`, `first`, `show`, `take` and limited `collect` appear in run logs. | Large `collect()` behaviour; the demo deliberately limits it to two rows. |
| Lazy evaluation | Spark delays executing transformations until an action needs results. | The script constructs `french_agents` before calling `first()`/`show()`/`count()`. This is consistent with Spark's execution model. | The TP did not instrument a job timeline to prove the exact start time of each transformation. |
| Caching and persistence | `persist()` marks a DataFrame for reuse, storing computed partitions after an action; `unpersist()` releases it. | Log shows `is_cached: True`, storage level `Disk Memory Deserialized 1x Replicated`, and `count apres persist: 10000`; source calls `unpersist()`. | The [separate local experiment](LOCAL_EXPERIMENTS.md) records cached partitions, storage size, and count duration. The original TP checks cache state and the row count. |

## Concrete data flow in this project

```text
data/agents.json (JSON Lines)
        ↓ spark.read.json
agents DataFrame with inferred schema
        ├── filter(country_name == 'France') → first/show/count
        ├── filter(country_name == 'China')  → count = 1812
        ├── persist() → count() materializes cached data
        ├── createOrReplaceTempView('agents') → spark.sql(...)
        └── .rdd → Python lambda filter → count = 94
```

`spark.read.json` infers the schema from the file. Spark SQL DataFrames are immutable: `filter` returns a new DataFrame and leaves `agents` available. `french_agents.first()` returns a `Row`, whose columns can be accessed as `agent.country_name`, `agent['id']` or through `agent.asDict()`. With `&`, each column comparison needs parentheses; Python's ordinary `and` cannot combine Spark `Column` expressions.

## Spark SQL and Catalyst: what can be claimed

The SQL demonstration calls `df.filter(df.country_name == 'France').explain()`. Its recorded physical plan contains a `FileScan json` and `PushedFilters: [IsNotNull(country_name), EqualTo(country_name,France)]`. This is **direct plan evidence** that Spark planned a filtered JSON read in that run. It does not establish how much time was saved. The presentation may say that DataFrames and SQL share Spark SQL's planner; it should not state a measured optimization or speedup for this TP.

## NoSQL qualification

The input is a JSON Lines file, not a MongoDB/Cassandra/Redis database. No NoSQL connector was installed or exercised. It is accurate to say Spark can process semi-structured data and can integrate with NoSQL stores using compatible connectors. It is inaccurate to say this TP queried a NoSQL database. Likewise, the `country_name` counts are counts of rows in this teaching file, **not real population statistics**.

## Practical boundaries for a defense

The images in the current prototype are illustrative. The generated node/network image does not show actual Spark process topology, and the world-map image does not validate the coordinates in the dataset. A factual architecture diagram should explicitly label `local[*]` and distinguish conceptual cluster architecture from this single-computer run. There are no measured execution times, throughput, memory figures, or speed comparisons in the supplied evidence.
