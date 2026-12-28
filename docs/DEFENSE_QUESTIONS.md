# Possible professor questions and evidence-based answers

These are preparation notes for an oral defense. Answers distinguish the **general concept** from what this TP demonstrated.

1. **Is Spark a NoSQL database?** No. Spark is a distributed processing engine. This TP read a JSON Lines file; it did not connect to a NoSQL database.
2. **What does Spark SQL add?** It lets Spark process structured data through DataFrame expressions or SQL. Here, the project read JSON into a DataFrame and queried a temporary view.
3. **Why use a DataFrame rather than an RDD?** The DataFrame has named, typed columns and a schema-aware Spark SQL plan. The RDD API is lower level. Both produced 94 for the France count; the TP did not time them.
4. **Can an RDD hold structured data?** Yes. Here `agents.rdd` contains `Row` objects. The distinction is the API and optimization context, not an absolute ban on structured objects in RDDs.
5. **What is `SparkSession`?** The main entry point for DataFrame and SQL operations. The shell displayed `SparkSession available as 'spark'`, and `type(spark)` showed `pyspark.sql.session.SparkSession`.
6. **What are the driver and executors?** The driver builds and coordinates jobs. Executors perform tasks, especially as separate processes on a cluster. This exercise used `local[*]` on one Windows machine, so remote executor behaviour was not tested.
7. **What does `local[*]` mean?** Run locally using available CPU cores. It is useful for learning and testing but is not evidence of multi-machine scaling.
8. **What is a transformation?** An operation such as `filter` or `limit` that returns a new logical DataFrame. In the TP, `french_agents = agents.filter(...)` did not itself print a count.
9. **What is an action?** An operation that asks Spark for a result and triggers work, such as `count`, `first` or `show`. The TP used each of these.
10. **What is lazy evaluation?** Spark postpones executing transformations until an action needs their result. The script constructs filtered DataFrames before calling `first`, `show` or `count`.
11. **Why does `spark.read.json` work without `multiLine=True`?** The source is JSON Lines: each line is a complete JSON object. `data_inspection.txt` shows successive objects on separate lines.
12. **Why does the schema show `bigint` in one place and `long` in another?** They are Spark representations of the same 64-bit integer type for the `id` column.
13. **Why is the country filter `China`, not `Chine`?** The script checked the actual file. Its log says `China present: True` and `Chine present: False`.
14. **Why did `head` not show the last ten records?** `head` shows the first records. The assignment wording is contradictory, so the project captured both `head` and `tail` equivalents with PowerShell.
15. **Why did you choose the French filter for step 7?** The question does not name a filter; `french_agents` is the only filtered DataFrame defined immediately before it. Step 8 separately asks for China.
16. **Where did `agent` come from in step 9?** The handout omitted its definition. The script sets `agent = french_agents.first()` before accessing `agent.country_name` and `agent.id`.
17. **Why are parentheses required with `&`?** Spark's comparisons produce `Column` expressions; parentheses group each comparison before bitwise `&` combines them. Python `and` tries to coerce a `Column` to a plain Boolean.
18. **What did both two-condition methods return?** Each returned **41** agents whose `country_name` is France and `latitude < 0`. This matches the handout's expected result.
19. **Why does `show()` display only 20 rows?** That is its default display count. There are 94 French rows in the file; `limit(10).show()` displays ten rows by design.
20. **What does `persist()` do here?** It marks `agents` for caching; the later `count()` materializes it. The log shows `is_cached: True` and `Disk Memory Deserialized 1x Replicated`. The script later calls `unpersist()`.
21. **Did caching make the project faster?** In the [separate local benchmark](LOCAL_EXPERIMENTS.md#benchmark-results), the median fell from 72.0 ms to 54.6 ms with the cache filled. Filling it took 99.8 ms on median. The result applies to this repeated query.
22. **What does the RDD result prove?** The RDD and DataFrame filters both counted **94** French records. It checks result agreement, not relative performance.
23. **What is a temporary SQL view?** A session-scoped name for a DataFrame. The demo used `createOrReplaceTempView('agents')` and then `spark.sql(...)`; it did not create a permanent database table.
24. **Why was Spark 4.3.0 used instead of the handout's 2.3.1 path?** The working Windows setup had Python 3.12 and Java 17, while the handout command refers to an older Spark distribution. The deviation is documented; all required API operations were executed on PySpark 4.3.0.
25. **What were the Windows errors?** The initial shell had a stale `PATH`, so `python` resolved to a Windows Store alias and `java` was not found. A later RDD Python worker failed until the script set `PYSPARK_PYTHON` to its virtual-environment executable. The final logs show successful completion.
26. **What did `explain()` show?** The demo's physical plan included `FileScan json` and a pushed France filter. This describes Spark's plan for that query, not a benchmark.
27. **Are the 1,812 Chinese agents a national population statistic?** No. It is a row count in the provided teaching file. The file gives agent records but no population sampling method.
28. **Why are there French rows with negative latitude?** That is what the supplied file and filter produce. The TP does not verify the geography of those coordinates, so do not infer a real-world distribution from the value 41.

**Useful source documents during defense:** [question-by-question solutions](TP_QUESTIONS_AND_SOLUTIONS.md), [recorded results](EXECUTION_RESULTS.md) and [raw logs](assets/evidence/).
