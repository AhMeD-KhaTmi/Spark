# Review of the existing HTML presentation prototype

**Source reviewed:** [`../presentation_spark.html`](../presentation_spark.html), the existing project prototype. It is a self-contained nine-slide HTML presentation **except for three local PNG dependencies** in `../assets/`. All nine current slides were captured from the copied HTML in Microsoft Edge at 1280 × 720; the captures are in [`assets/prototype_screenshots/`](assets/prototype_screenshots/). They document the prototype's appearance, not the TP run. The [original cover preview](../presentation_preview.png) is also available.

## Current slide sequence

| Slide | Current title or role | Content worth preserving | Review and opportunity | Capture |
|---:|---|---|---|---|
| 1 | Spark SQL et DataFrames | Clear topic, original dataset and PySpark context. | Does not name the student, course or date; add only if provided. Cover image is decorative, not a topology diagram. | [01](assets/prototype_screenshots/slide_01.png) |
| 2 | Spark traite des données NoSQL | Distinguishes Spark processing from NoSQL storage; corrects the assignment's terminology. | Clarify that this TP reads a JSON file, **not** MongoDB/Cassandra/Redis. A simple “storage → Spark → result” diagram would explain the relationship better than two text boxes. | [02](assets/prototype_screenshots/slide_02.png) |
| 3 | Le driver organise le calcul | Driver, executor, task and `local[*]` vocabulary. | The generated node image is illustrative, not an accurate process diagram. Separate generic cluster architecture from the observed one-PC `local[*]` setup. The supplied [conceptual diagram](assets/local_spark_architecture.svg) can be adapted. | [03](assets/prototype_screenshots/slide_03.png) |
| 4 | RDD et DataFrame | Useful conceptual comparison and transformation/action distinction. | Could show the **actual** `agents` schema and the fact that the RDD contains `Row` objects. Avoid implying an RDD cannot contain structured values. | [04](assets/prototype_screenshots/slide_04.png) |
| 5 | Le fichier agents.json | Real 10,000-row count, five column names, correct `spark.read.json` syntax. | Add column types and one real JSON example. The world map is decorative; it does not verify that coordinates are geographically correct or counts reflect real populations. | [05](assets/prototype_screenshots/slide_05.png) |
| 6 | Filtrer et compter | Accurate France/China filter example and actual China count 1,812. | One slide cannot represent all TP actions. Add `first`, `Row` access, the two-condition comparison and `show`/`limit` in a compact worked sequence. | [06](assets/prototype_screenshots/slide_06.png) |
| 7 | Interroger les mêmes données en SQL | Correct temporary-view pattern and aggregate SQL syntax. | It does not show the real result table or the API/SQL equivalence. The repeated architecture image competes with the code. | [07](assets/prototype_screenshots/slide_07.png) |
| 8 | Les valeurs du sujet sont retrouvées | Clearly displays observed 1,812, 41, 94 and 5130782577. | Only **41** and **5130782577** were explicit expected values in the assignment. Label the other values as observed results. Consider a compact evidence table with operation and log source. | [08](assets/prototype_screenshots/slide_08.png) |
| 9 | Installation et exécution vérifiées | Correct versions, original-file use and `head`/`tail` caveat. | Too much is compressed into a closing slide. Show environment setup earlier, then close with findings and limits. No performance measurement was made. | [09](assets/prototype_screenshots/slide_09.png) |

## Overall strengths

- The prototype is already a working browser presentation with keyboard navigation and responsive CSS.
- It preserves the important technical correction: Spark is a processing engine, not a NoSQL database.
- It uses the actual dataset name, key observed counts and correct Spark 4.3.0 environment.
- The title, code and metrics remain selectable HTML text. The images are locally packaged, so the presentation does not depend on a remote image service.

## Content gaps for an academic defense

1. **Professor's four requirements are not visibly mapped.** The deck touches all four, but the installation is confined to a version bullet and TP steps 1–14 are condensed into a few examples. A final deck should make its structure easy to grade against the Word assignment.
2. **Installation and troubleshooting need their own slide.** Show Python 3.12.10, Java 17.0.21.1, PySpark 4.3.0, the key `PYSPARK_PYTHON` fix and the version deviation from Spark 2.3.1. Avoid listing every warning on a slide; retain the details in notes or the report.
3. **Data format is missing.** Explain JSON Lines and show one genuine record and inferred types. Do not call the file a measured world population sample.
4. **TP operations are underrepresented.** `first`, `Row` attribute access, chained filters versus `&`, `show`, `limit`, `persist` and `.rdd` have actual outputs but no distinct explanation in the current nine slides.
5. **Evidence is not cited on slides.** Counts should be tied to run logs; no terminal screenshot exists. A recreated text panel may quote a log if labeled as a quote or excerpt, not as a screenshot.
6. **No limitations slide.** State that only `local[*]` was tested, no NoSQL connector was used, and no speedup or cache performance was measured.

## Visual and technical guidance for the next AI

The three generated images (`distributed-compute.png`, `spark-architecture.png`, `world-data.png`) can be reused as atmosphere, but each is **illustration**, not execution evidence. The world image has no verified relationship to the dataset's country labels or coordinates. For architecture, use a labeled vector diagram. For the practical steps, prefer a clean pipeline or small code/output pairs over full terminal dumps. Keep code text editable and legible at presentation size. The current visual motifs are repeated across most slides; a final deck can use the imagery more selectively. Preserve the clear contrast between DataFrame, SQL and RDD and the prominent real result values.

This review deliberately does **not** edit or redesign the prototype. A candidate slide sequence is in [RECOMMENDED_SLIDE_PLAN.md](RECOMMENDED_SLIDE_PLAN.md).
