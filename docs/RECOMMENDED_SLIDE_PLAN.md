# Recommended academic presentation plan

This is a **plan for the next AI**, not a redesign or replacement of the existing prototype. Suggested length: **15–16 slides**, approximately 12–16 minutes plus questions. French is the natural presentation language because the assignment and project report are in French. Keep the exact requirement mapping visible and reserve details that do not fit for speaker notes or an appendix. Every displayed number should cite a copied log file in small source text.

## Narrative

Start with what Spark is and what was actually run. Establish the local environment and JSON Lines dataset before showing commands. Walk through the TP in the same order as the professor's 1–14 questions, grouping related questions for oral clarity. End with results and limits. Use the detailed report and logs for the full outputs; do not turn every terminal line into slide text.

| Slide | Suggested title | Main content and TP mapping | Visual or evidence |
|---:|---|---|---|
| 1 | Projet 2 : Spark SQL et DataFrames | Topic, original file, purpose. Name, class and date only if the student supplies them. | Existing cover image may be reused as decoration. |
| 2 | Ce que demande le projet | Four professor requirements: presentation, query syntax, installation, step-by-step TP. Explain the 14-question structure. | Small requirement roadmap, no decorative image needed. |
| 3 | Spark et les données NoSQL | Spark processes data; NoSQL systems store data. This TP reads JSON Lines; no NoSQL connector or database was used. | Simple **storage / file → Spark → results** diagram. Use a factual vector, not a decorative cluster image as proof. |
| 4 | Architecture de Spark | Driver, SparkSession, tasks, executor concept and `local[*]`; distinguish generic clusters from this one-PC execution. | Adapt [`assets/local_spark_architecture.svg`](assets/local_spark_architecture.svg). Mark it “schéma conceptuel”. |
| 5 | DataFrame, RDD et exécution différée | Named schema versus lower-level RDD; transformations and actions; lazy evaluation. | Two-column comparison plus `filter → count` example from the TP. |
| 6 | Environnement et installation | Windows, Python 3.12.10, Java 17.0.21.1, PySpark 4.3.0, `local[*]`. Explain the 2.3.1 handout deviation and `PYSPARK_PYTHON` fix. | Compact verified-version table and, if useful, the [real version-check screenshot](assets/evidence/installation_terminal.png). Source: `install_log.txt` and shell banner. |
| 7 | Fichier agents.json et inspection | TP 1–2: source URL, JSON Lines, 10,000 rows, 1,171,439 bytes, five fields. `head` versus `tail` contradiction. | [Direct file-inspection capture](assets/evidence/dataset_terminal.png) or one genuine JSON line and a tiny first/last comparison. World illustration may be used only as atmosphere. |
| 8 | Démarrage et lecture du JSON | TP 3–4: shell banner, `SparkSession`, `spark.read.json` and inferred schema. | [Displayed archived shell transcript](assets/evidence/shell_terminal.png) for the SparkSession; an editable code/schema excerpt from the TP log for step 4. Label the screenshot as a displayed transcript. |
| 9 | Filtres, comptage et première ligne | TP 5–9: France filter, `China` spelling check, `count=1812`, French/Chinese `first`, `Row` access and `France 5130782577`. | Code/output pairs with arrows; keep code selectable. |
| 10 | Deux conditions donnent 41 | TP 10: chained filters versus parenthesized `&`; both 41. Explain why Python `and` is wrong for Spark columns. | Side-by-side equivalent code lines with a single result. |
| 11 | Affichage et limite | TP 11–12: `show()` displays 20 by default; `limit(10).show()` displays ten. Distinguish `limit` transformation from `show` action. | [20-row `show()` capture](assets/evidence/show_terminal.png) and [10-row `limit` capture](assets/evidence/limit_terminal.png), both clearly labeled as displayed fresh-run log excerpts. |
| 12 | Mise en cache avec persist | TP 13: `persist()`, `is_cached: True`, recorded storage level, `count()` materialization and `unpersist()`. | State transition diagram; cite the [separate benchmark](LOCAL_EXPERIMENTS.md) for timing. |
| 13 | Du DataFrame au RDD | TP 14: `agents.rdd.filter(...).count()` and DataFrame count both 94. Explain Python worker and loss of DataFrame-specific optimization for the lambda. | Compact API comparison, result 94 / 94. |
| 14 | Syntaxe Spark SQL | `createOrReplaceTempView`; `SELECT`, `WHERE`, `GROUP BY`, `ORDER BY`, `LIMIT`; one real France query. API and SQL both return 94. | Editable SQL block and [displayed SQL result capture](assets/evidence/sql_terminal.png). Full source: `sql_fresh_run_output.txt`. |
| 15 | Résultats, avantages et limites | Results 10,000 / 1,812 / 41 / 94 / 5130782577. Advantages as **general properties** (structured API, shared SQL planner, caching option); limits: one computer, no NoSQL connector, no timings. | Evidence table with “observed” and “not measured” labels. |
| 16 | Conclusion | Answer the professor's objectives: what Spark is, query syntax, installation, TP completed. The exact 2.3.1 setup was not used. | Three concise takeaways; questions prompt. |

## Slide evidence rules

- Use values from [`tp_spark_sql_output.txt`](../tp_spark_sql_output.txt), [`sql_syntax_demo_output.txt`](../sql_syntax_demo_output.txt), [`install_log.txt`](../install_log.txt) and [`data_inspection.txt`](../data_inspection.txt). The numerical results table in [EXECUTION_RESULTS.md](EXECUTION_RESULTS.md) is an index, not a substitute for those logs.
- [`assets/evidence/tp_execution_terminal.png`](assets/evidence/tp_execution_terminal.png) is a real screenshot of a fresh TP run's terminal, showing selected verbatim results and exit code 0. Its matching full log is [`assets/evidence/tp_fresh_run_output.txt`](assets/evidence/tp_fresh_run_output.txt). It does not show every TP step.
- [`assets/evidence/installation_terminal.png`](assets/evidence/installation_terminal.png) is a real terminal screenshot of new version-check commands; it shows Python 3.12.10, Java 17.0.21.1 and Spark 4.3.0 with exit code 0.
- [`assets/evidence/dataset_terminal.png`](assets/evidence/dataset_terminal.png) shows direct file inspection. The [shell](assets/evidence/shell_terminal.png), [`show()`](assets/evidence/show_terminal.png), [`limit()`](assets/evidence/limit_terminal.png) and [SQL](assets/evidence/sql_terminal.png) screenshots display saved authentic output in Windows Terminal. Label them as transcript or log excerpts, not live Spark actions.
- The nine images in `assets/prototype_screenshots/` show the **old prototype**. They may help design review but are not screenshots of Spark execution.
- The three generated PNGs in [the project assets folder](../assets/) are decorative illustrations. Do not depict the world map as a data visualization or the network image as an observed cluster topology.
- The illustrated presentation adds two slides backed by the [local benchmark and Web UI captures](LOCAL_EXPERIMENTS.md). Keep their scope to the France query and the observed local execution.
- The original TP questions should remain easy to trace. If slide count must be shorter, group related steps but show a small “TP 5–9” label and keep a backup slide or speaker note with the exact question-to-output map.

## Preservation and improvement priorities

Keep the prototype's correct NoSQL clarification, real values and readable code. Use fewer repeated background images; use the local architecture diagram for explanation and the generated illustrations for opening or section transitions. Present the actual dataset as agent records, not as a population statistic. Cite the PySpark 4.3.0 deviation prominently rather than hiding it in a footnote.
