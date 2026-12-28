# Provenance of the execution screenshot

- Captured on **2026-12-17**, local timezone Africa/Tunis, from an actual visible Windows Terminal window on the user's Windows desktop.
- The window ran `D:\ADATA\.venv\Scripts\python.exe D:\ADATA\projet2-spark\tp_spark_sql.py` using the **unchanged** project script.
- The helper `capture_tp_evidence.ps1` saved the complete stdout/stderr to [`tp_fresh_run_output.txt`](tp_fresh_run_output.txt), then printed selected **verbatim lines** from that file into the same terminal. The screenshot shows the command, `Exit code: 0`, selected outputs, and the raw-log location.
- The image [`tp_execution_terminal.png`](tp_execution_terminal.png) was captured directly from the visible Windows Terminal window using `System.Drawing.Graphics.CopyFromScreen` and the window's screen rectangle. No text was painted onto the image and it was not generated from a log by an image model.
- The screenshot contains selected result lines, **not every TP step**. For full details use the raw log. This fresh run is separate from the original project's earlier archived run, although both use the same unchanged script and dataset.
- Screenshot SHA-256: `FD9D563428B07C9ED53ACAF41BC84F72E699367F89657E4F1D895076E464DB21`.
- Fresh-run log SHA-256: `FE088AF6B68696C013FE594E6A6E96A40C18C8EC93C8D7F057EDE09F0B0CCFED`.

## Installation verification screenshot

- [`installation_terminal.png`](installation_terminal.png) is another direct `CopyFromScreen` capture of a visible Windows Terminal window. `show_evidence_page.ps1` ran the actual `python --version`, `java -version` and `spark-submit.cmd --version` commands in that window after setting the documented Java and PySpark environment variables. `capture_window.ps1` captured the window rectangle. The image shows `spark-submit exit code: 0`.
- This screenshot verifies installed versions, **not** the results of all 14 TP steps.
- SHA-256: `064CD9691595C76EE146AF67DABF604DB78129D9D35C07AB0F564259F49FE288`.

## Additional evidence screenshots

All five images below were captured on **2026-12-17** from visible Windows Terminal windows with the same direct `CopyFromScreen` method. `capture_window.ps1` checks that its named terminal is the foreground window before capture. The PNGs were visually inspected; no text was added to the images after capture.

| Image | What was actually on screen | SHA-256 |
|---|---|---|
| [`dataset_terminal.png`](dataset_terminal.png) | Direct PowerShell inspection of the original `data\agents.json`: byte size, line count, first ten and last ten lines. | `D766926EB556D44E84624E19313BB61AF1C0A448DFA0629572DD5090C45DA2E9` |
| [`shell_terminal.png`](shell_terminal.png) | First relevant lines of the **archived real interactive PySpark session**, displayed from [`pyspark_shell_session.txt`](../../../pyspark_shell_session.txt). The terminal explicitly says this is a displayed transcript, not a new shell run. | `4A719791255F3715CA0057F0603DB42B5ED3BC557092B0CCBE03D7D3AA0B84CC` |
| [`show_terminal.png`](show_terminal.png) | Verbatim step 11 `show()` table from [`tp_fresh_run_output.txt`](tp_fresh_run_output.txt), displayed after the fresh run. This is a log excerpt. | `ED423D30D810E7A23C1D6DF5D0A65E3BF90FC4B0CCC9A3ADE5F3E20FB6795A03` |
| [`limit_terminal.png`](limit_terminal.png) | Verbatim step 12 `limit(10).show()` table from the same fresh TP log, displayed after the run. This is a log excerpt. | `B7D9662C09C2BFB1AC99615300BF3E0D8AAF151147427CA8B4AFF2FD06DFA99D` |
| [`sql_terminal.png`](sql_terminal.png) | Verbatim first Spark SQL result table and France API/SQL comparison from a separate fresh run, displayed from [`sql_fresh_run_output.txt`](sql_fresh_run_output.txt). The terminal explicitly labels this saved output. | `8F66B7CC51EBD589D275096C745C71295F150A361C6D160D570DE8CD3782178D` |

The separate SQL demo was run with the unchanged `sql_syntax_demo.py`; its raw log SHA-256 is `5AA410616BD622FBFC872005E47613CC9C325A84FD8943C6DDD7CD844517CC0F`. The first SQL capture showed Spark progress lines in the table area, so the final SQL image displays the exact table subsection from that raw log. This makes the table legible without changing its values.

These screenshots provide a concise presentation evidence set. They do not establish execution timing, cluster topology or a cache speedup; no such measurement was made.
