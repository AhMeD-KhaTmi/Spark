# TP questions and executed solutions

The **original question** lines below come from the original assignment, PROJET 2.docx. The **command, actual result and explanation** blocks are copied from the archived French project report, which was generated from the real logs. `../tp_spark_sql_output.txt`, `../pyspark_shell_session.txt` and `../data_inspection.txt` contain the complete unabridged evidence. The standalone TP script covers steps 4–14; steps 1–2 used PowerShell and step 3 used the interactive PySpark shell.

**Screenshot status:** the original project had no TP terminal screenshots. The handover now includes genuine Windows Terminal captures of file inspection, version checks and a fresh rerun of the unchanged TP script. It also includes terminal captures that explicitly display excerpts from the archived interactive shell transcript and the fresh TP log. Those excerpt screenshots are evidence of the recorded output, not screenshots taken during each original Spark action. See [EXECUTION_RESULTS.md](EXECUTION_RESULTS.md) and [capture provenance](assets/evidence/CAPTURE_PROVENANCE.md) for the complete index. The PNGs in `assets/prototype_screenshots/` show the **existing presentation**, not TP execution.

**Assignment ambiguities:** step 2 asks for last lines with `head`, which is impossible as written; both first and last lines were shown. Step 7 does not identify the filtered DataFrame, so the implementation uses `french_agents`. Step 9 uses `agent` without defining it; the implementation sets `agent = french_agents.first()`. Steps 11–12 misspell `french_agents` as `frensh_agents`.

### Étape 1 — Télécharger les données

**Question originale :** « Commencez par télécharger les données. » URL : https://s3-eu-west-1.amazonaws.com/course.oc-static.com/courses/4297166/agents.json

**Objectif :** Obtenir le fichier original du sujet et contrôler sa taille et son format.

**Commande :**

```powershell
Invoke-WebRequest 'https://s3-eu-west-1.amazonaws.com/course.oc-static.com/courses/4297166/agents.json' -OutFile 'D:/ADATA/agents.json'
Copy-Item 'D:/ADATA/agents.json' 'D:/ADATA/projet2-spark/data/agents.json'
(Get-Item 'data/agents.json').Length
(Get-Content 'data/agents.json' | Measure-Object -Line).Lines
```

**Résultat obtenu :**

```text
Taille octets: 1171439
Nombre de lignes: 10000
Premiers caractères :
{"id":227417393,"longitude":100.85840672174572,"latitude":33.15219798270325,"country_name":"China","sex":"Male"}
{"id":6821129477,"longitude":-72.43795260265814,"latitude":19.325567983697297,"country_name":"Haiti","sex":"Female"}
{"id":2078667700,"longitude":80.85636526088884,"latitude":23.645271492
```

**Explication :** Le fichier téléchargé est l'original. Les premiers caractères montrent un objet JSON suivi d'un autre à la ligne suivante : c'est du JSON Lines, que `spark.read.json` lit directement sans option `multiLine`.

**Interprétation du résultat :** Le fichier demandé a été obtenu. Les 10 000 lignes sont des objets JSON autonomes ; aucune donnée synthétique n'a été substituée.

**Capture d'exécution :** [inspection directe du fichier JSON](assets/evidence/dataset_terminal.png), avec taille, nombre de lignes, début et fin du fichier.

### Étape 2 — Comparer head et tail

**Question originale :** « Afficher les 10 dernières lignes du dataset en utilisant “head” ».

**Objectif :** Afficher les dix premières et les dix dernières lignes du fichier.

**Commande :**

```powershell
Get-Content 'data/agents.json' -TotalCount 10   # équivalent Windows de head -n 10
Get-Content 'data/agents.json' -Tail 10         # équivalent Windows de tail -n 10
```

**Résultat obtenu :**

```text
HEAD 10:
{"id":227417393,"longitude":100.85840672174572,"latitude":33.15219798270325,"country_name":"China","sex":"Male"}
{"id":6821129477,"longitude":-72.43795260265814,"latitude":19.325567983697297,"country_name":"Haiti","sex":"Female"}
{"id":2078667700,"longitude":80.85636526088884,"latitude":23.645271492037235,"country_name":"India","sex":"Female"}
{"id":477556555,"longitude":93.33604038078953,"latitude":33.45864668881662,"country_name":"China","sex":"Female"}
{"id":1379059984,"longitude":80.7728698035823,"latitude":28.816938290678692,"country_name":"India","sex":"Female"}
{"id":2278934249,"longitude":80.14372690674512,"latitude":24.223974351280358,"country_name":"India","sex":"Male"}
{"id":4380736204,"longitude":122.75874146810197,"latitude":12.409991630883784,"country_name":"Philippines","sex":"Female"}
{"id":1375733494,"longitude":77.90320433636231,"latitude":22.385712662257426,"country_name":"India","sex":"Female"}
{"id":3693807307,"longitude":7.562942449523648,"latitude":9.967458870426357,"country_name":"Nigeria","sex":"Female"}
{"id":6552202234,"longitude":-3.949079041016242,"latitude":16.882575147323337,"country_name":"Mali","sex":"Female"}
TAIL 10:
{"id":6053402542,"longitude":112.46418409158913,"latitude":2.4824992225948472,"country_name":"Malaysia","sex":"Male"}
{"id":2915934996,"longitude":119.92851578545731,"latitude":-3.9880680812116527,"country_name":"Indonesia","sex":"Female"}
{"id":2325190750,"longitude":78.1781559273308,"latitude":19.157273497632488,"country_name":"India","sex":"Female"}
{"id":1294499975,"longitude":111.8091517237181,"latitude":41.389225992722515,"country_name":"China","sex":"Female"}
{"id":1426658710,"longitude":73.62115064019089,"latitude":22.265220789594878,"country_name":"India","sex":"Male"}
{"id":4510940262,"longitude":105.92508129644793,"latitude":17.259745932781236,"country_name":"Vietnam","sex":"Female"}
{"id":4805300627,"longitude":8.91670172442864,"latitude":51.14879736506003,"country_name":"Germany","sex":"Female"}
{"id":603596498,"longitude":114.44427710714564,"latitude":40.19629677271584,"country_name":"China","sex":"Male"}
{"id":7058964901,"longitude":-84.13741158490154,"latitude":10.061552834330232,"country_name":"Costa Rica","sex":"Female"}
{"id":1506725528,"longitude":79.02501563551237,"latitude":13.363840699197313,"country_name":"India","sex":"Female"}
```

**Explication :** `head` affiche le début, `tail` la fin. La formulation « dix dernières avec head » dans l'énoncé est contradictoire ; les deux commandes ont donc été exécutées. Un DataFrame Spark n'a pas d'ordre des lignes garanti sans tri.

**Interprétation du résultat :** Les deux commandes Windows montrent bien deux extrémités différentes du fichier. Le libellé « dernières ... head » est contradictoire ; `head` donne le début, `tail` la fin. La position dans un DataFrame n'est pas un ordre stable sans tri.

**Capture d'exécution :** [inspection directe du fichier JSON](assets/evidence/dataset_terminal.png), avec taille, nombre de lignes, début et fin du fichier.

### Étape 3 — Démarrer le shell PySpark

**Question originale :** « On va faire des expériences avec Spark SQL dans un Spark Shell : $ ./code/spark-2.3.1-bin-hadoop2.7/bin/pyspark ». Observer « SparkSession available as 'spark' ».

**Objectif :** Vérifier l'entrée interactive et l'objet SparkSession.

**Commande :**

```python
D:\ADATA\.venv\Scripts\pyspark.cmd
print(type(spark))
spark.range(5).show()
```

**Résultat obtenu :**

```text
SparkSession available as 'spark'.
=== ETAPE 3 ===
'); print(type(spark)); spark.range(5).show()
=== ETAPE 3 ===
<class 'pyspark.sql.session.SparkSession'>
+---+
| id|
+---+
|  0|
|  1|
|  2|
|  3|
|  4|
+---+

>>> print('
```

**Explication :** Le shell fournit `spark` comme `pyspark.sql.session.SparkSession`, point d'entrée des DataFrames et de SQL. `sc` est aussi disponible pour les RDD. Le test a créé un DataFrame de cinq entiers.

**Interprétation du résultat :** Le shell fournit une `SparkSession` et un `SparkContext` (`sc`). Le test `spark.range(5).show()` prouve que le moteur local répond. La commande utilisée est celle de PySpark 4.3.0, pas le chemin historique Spark 2.3.1.

**Capture d'exécution :** [transcription du vrai shell interactif affichée dans Windows Terminal](assets/evidence/shell_terminal.png). Il s'agit d'une transcription archivée, signalée dans l'image, et non d'un nouveau lancement du shell.

### Étape 4 — Lire le JSON

**Question originale :** « Pour lire les données à partir du fichier json, on utilise spark.read.json » ; exécuter `agents = spark.read.json("agents.json")`, puis afficher `agents`.

**Objectif :** Créer un DataFrame et examiner son schéma.

**Commande :**

```python
agents = spark.read.json('agents.json')
print(agents)
agents.printSchema()
```

**Résultat obtenu :**

```text
DataFrame[country_name: string, id: bigint, latitude: double, longitude: double, sex: string]
root
 |-- country_name: string (nullable = true)
 |-- id: long (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- sex: string (nullable = true)
```

**Explication :** Spark infère le schéma en parcourant les données. Les colonnes sont affichées par ordre alphabétique. La représentation obtenue correspond à celle du sujet, avec `id: bigint` ; `printSchema` affiche le type équivalent `long`.

**Interprétation du résultat :** Le schéma obtenu correspond au schéma annoncé dans le sujet : `id` apparaît comme `bigint` dans la représentation courte et `long` dans `printSchema()`.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

### Étape 5 — Filtrer les agents français

**Question originale :** « L'opération filter renvoie un objet de type DataFrame » ; filtrer les agents français avec `french_agents = agents.filter(agents.country_name == "France")`.

**Objectif :** Créer un sous ensemble France.

**Commande :**

```python
french_agents = agents.filter(agents.country_name == 'France')
print(french_agents)
```

**Résultat obtenu :**

```text
DataFrame[country_name: string, id: bigint, latitude: double, longitude: double, sex: string]
```

**Explication :** `filter` produit un nouveau DataFrame immuable. La transformation est paresseuse : aucun calcul complet n'est lancé par sa seule définition.

**Interprétation du résultat :** La création de `french_agents` réussit et conserve le schéma. Aucun nombre n'est calculé par la seule transformation `filter`.

**Capture d'exécution :** aucune capture spécifique de cette étape. Voir les logs texte originaux dans `assets/evidence/`.

### Étape 6 — Compter les agents chinois

**Question originale :** « Donnez le nombre des agents chinois dans notre base de données en utilisant count ».

**Objectif :** Mesurer les lignes où le pays vaut China.

**Commande :**

```python
chinese_agents = agents.filter(agents.country_name == 'China')
print(chinese_agents.count())
```

**Résultat obtenu :**

```text
1812
```

**Explication :** Le nom `China` a été vérifié dans les données (`China present: True`, `Chine present: False`). `count()` est une action ; elle déclenche un job. Le résultat est 1 812.

**Interprétation du résultat :** Le compteur réel est 1 812 pour `China`. Le fichier contient `China` et non `Chine` ; le log liste aussi les pays distincts.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

### Étape 7 — Premier élément filtré

**Question originale :** « Afficher le premier élément des données filtrés on utilise first ».

**Objectif :** Voir le premier agent français.

**Commande :**

```python
print(french_agents.first())
```

**Résultat obtenu :**

```text
Row(country_name='France', id=5130782577, latitude=-0.21142875508479517, longitude=-0.003950214433749498, sex='Female')
```

**Explication :** Le sujet ne précise pas quel filtre utiliser ici. Nous prenons `french_agents`, le seul DataFrame filtré défini avant cette étape. `first()` est une action qui renvoie un `Row`.

**Interprétation du résultat :** Le premier `Row` de `french_agents` porte l'identifiant 5130782577. Le sujet ne précise pas le DataFrame filtré à cette étape ; France est l'hypothèse documentée.

**Capture d'exécution :** aucune capture spécifique de cette étape. Voir les logs texte originaux dans `assets/evidence/`.

### Étape 8 — Premier agent chinois

**Question originale :** « Affichez le premier agent chinois dans notre jeu de données. »

**Objectif :** Voir le premier `Row` chinois.

**Commande :**

```python
print(chinese_agents.first())
```

**Résultat obtenu :**

```text
Row(country_name='China', id=227417393, latitude=33.15219798270325, longitude=100.85840672174572, sex='Male')
```

**Explication :** Le filtre utilise le libellé `China` présent dans le fichier. `first()` lit la première ligne du résultat courant ; l'ordre n'est pas garanti sans `orderBy`.

**Interprétation du résultat :** Le premier `Row` chinois affiché porte l'identifiant 227417393 dans cette exécution. `first()` sans tri ne constitue pas une garantie d'ordre universelle.

**Capture d'exécution :** aucune capture spécifique de cette étape. Voir les logs texte originaux dans `assets/evidence/`.

### Étape 9 — Accéder aux attributs d'un Row

**Question originale :** « Les objets retournés par le DataFrame sont de type Row » ; `print(agent.country_name, agent.id)` avec résultat donné `France 5130782577`.

**Objectif :** Afficher pays et identifiant de l'agent français.

**Commande :**

```python
agent = french_agents.first()
print(agent.country_name, agent.id)
print(agent['id'], agent.asDict())
```

**Résultat obtenu :**

```text
France 5130782577
id via index: 5130782577
dictionnaire: {'country_name': 'France', 'id': 5130782577, 'latitude': -0.21142875508479517, 'longitude': -0.003950214433749498, 'sex': 'Female'}
```

**Explication :** L'énoncé emploie `agent` sans le définir. Nous supposons qu'il désigne le premier agent français. Un `Row` permet l'accès par attribut, par clé et la conversion en dictionnaire. L'identifiant obtenu, 5130782577, correspond au sujet.

**Interprétation du résultat :** Le résultat `France 5130782577` coïncide avec le sujet. La variable `agent`, omise dans l'énoncé, a été définie avec `french_agents.first()`.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

### Étape 10 — Combiner deux conditions

**Question originale :** « Pour afficher un résultat selon deux conditions » : filtres chaînés ou condition combinée avec `&`. Le sujet donne `41` pour les deux.

**Objectif :** Comparer deux écritures du filtre France et latitude négative.

**Commande :**

```python
print(agents.filter(agents.country_name == 'France').filter(agents.latitude < 0).count())
print(agents.filter((agents.country_name == 'France') & (agents.latitude < 0)).count())
```

**Résultat obtenu :**

```text
41
41
```

**Explication :** Les deux méthodes donnent 41, comme le sujet. `&` combine les colonnes booléennes ; chaque condition doit être entre parenthèses. Le mot clé Python `and` essaierait d'évaluer une colonne comme un booléen ordinaire et échouerait.

**Interprétation du résultat :** Les deux méthodes retournent 41, ce qui valide leur équivalence sur le fichier original. Les parenthèses autour des deux comparaisons sont nécessaires avec `&`.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

### Étape 11 — Afficher les agents français

**Question originale :** « Pour visualiser le contenu du DataFrame on utilise l'opération show, affichez le contenu du frensh_agents. »

**Objectif :** Visualiser le DataFrame filtré.

**Commande :**

```python
french_agents.show()
```

**Résultat obtenu :**

```text
+------------+----------+--------------------+--------------------+------+
|country_name|        id|            latitude|           longitude|   sex|
+------------+----------+--------------------+--------------------+------+
|      France|5130782577|-0.21142875508479517|-0.00395021443374...|Female|
|      France|5125653041|  1.5099359591520582| -1.7155442515387973|Female|
|      France|5092935162| 0.06978158062530335|  -1.529365900793559|Female|
|      France|5108968681|-0.15326107452236482|  2.1243709186708934|Female|
|      France|5078973934|-0.06137848013048675| -1.4476884573473048|Female|
|      France|5132969816|  1.1828646583062592| -0.6655754887318799|Female|
|      France|5079112248|  -0.217260169262005| 0.25087488920444284|Female|
|      France|5108994896| 0.49047553633530405| 0.12140982654262467|Female|
|      France|5130956195| -0.4702673586856353|  0.9266846158973026|  Male|
|      France|5135909518|  1.0264852068813861| -0.2140207779096717|  Male|
|      France|5126986401| -0.3000128566536097| 0.38070406466183515|  Male|
|      France|5118238997|  0.9474034213864879|  1.1594401098214056|  Male|
|      France|5078427269|  1.2383110079391852| -0.8057894807391559|Female|
|      France|5103360620|  0.8804203939951878| -1.9584312089442544|Female|
|      France|5087376103| 0.36735236174643593|-0.08389139935919032|  Male|
|      France|5127306923|  0.3357881974469305| 0.07190625070884477|  Male|
|      France|5105659966| 0.25437723190280187| -0.2670049016944363|Female|
|      France|5080236246| -0.9793883947051585| 0.09417020992108467|Female|
|      France|5098071394|-0.00716727104203...|  -0.564196422329451|Female|
|      France|5135065608|  1.2161218788026498|  0.5966144433039097|Female|
+------------+----------+--------------------+--------------------+------+
only showing top 20 rows
```

**Explication :** `show()` affiche 20 lignes par défaut et tronque les longues valeurs à 20 caractères. L'orthographe `frensh_agents` dans l'énoncé est corrigée en `french_agents`. `show()` évite de transférer les 94 lignes au driver comme le ferait `collect()`.

**Interprétation du résultat :** `show()` affiche 20 lignes par défaut, et non les 94 agents français. Les valeurs longues sont tronquées visuellement ; cela ne change pas les données.

**Capture d'exécution :** [table `show()` affichée depuis le log du nouveau lancement](assets/evidence/show_terminal.png). Ce n'est pas une commande Spark exécutée en direct dans cette fenêtre.

### Étape 12 — Limiter à dix lignes

**Question originale :** « Affichez juste 10 sorties du contenu du frensh_agents (limit(10)). »

**Objectif :** Afficher dix lignes françaises.

**Commande :**

```python
french_agents.limit(10).show()
```

**Résultat obtenu :**

```text
+------------+----------+--------------------+--------------------+------+
|country_name|        id|            latitude|           longitude|   sex|
+------------+----------+--------------------+--------------------+------+
|      France|5130782577|-0.21142875508479517|-0.00395021443374...|Female|
|      France|5125653041|  1.5099359591520582| -1.7155442515387973|Female|
|      France|5092935162| 0.06978158062530335|  -1.529365900793559|Female|
|      France|5108968681|-0.15326107452236482|  2.1243709186708934|Female|
|      France|5078973934|-0.06137848013048675| -1.4476884573473048|Female|
|      France|5132969816|  1.1828646583062592| -0.6655754887318799|Female|
|      France|5079112248|  -0.217260169262005| 0.25087488920444284|Female|
|      France|5108994896| 0.49047553633530405| 0.12140982654262467|Female|
|      France|5130956195| -0.4702673586856353|  0.9266846158973026|  Male|
|      France|5135909518|  1.0264852068813861| -0.2140207779096717|  Male|
+------------+----------+--------------------+--------------------+------+
```

**Explication :** `limit(10)` est une transformation qui produit un DataFrame ; `show()` est l'action qui affiche les lignes. `take(10)`, lui, renverrait une liste de `Row`.

**Interprétation du résultat :** `limit(10)` produit un DataFrame de dix lignes pour `show()`. Le nombre affiché est dix ; aucun tri explicite n'est appliqué.

**Capture d'exécution :** [table `limit(10).show()` affichée depuis le log du nouveau lancement](assets/evidence/limit_terminal.png). Ce n'est pas une commande Spark exécutée en direct dans cette fenêtre.

### Étape 13 — Mettre en cache

**Question originale :** « Pour stocker en cache un DataFrame, on utilise la méthode persist » ; `agents.persist()`.

**Objectif :** Conserver le DataFrame pour une nouvelle action.

**Commande :**

```python
print(agents.persist())
print(agents.is_cached, agents.storageLevel)
print(agents.count())
```

**Résultat obtenu :**

```text
DataFrame[country_name: string, id: bigint, latitude: double, longitude: double, sex: string]
is_cached: True
storageLevel: Disk Memory Deserialized 1x Replicated
count apres persist: 10000
```

**Explication :** `persist()` marque les données pour conservation. L'action `count()` matérialise le cache ; ici le niveau annoncé est mémoire et disque. `cache()` utilise le niveau par défaut de `persist()`. `unpersist()` libère ensuite les ressources.

**Interprétation du résultat :** `is_cached: True` confirme le marquage du cache. `count()` a matérialisé le DataFrame ; le niveau observé est « Disk Memory Deserialized 1x Replicated ». Le script appelle ensuite `unpersist()`.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

### Étape 14 — Accéder au RDD

**Question originale :** « Le RDD associé à un DataFrame est accessible via la propriété rdd » ; `agents.rdd.filter(lambda row: row.country_name == "France").count()`.

**Objectif :** Reproduire le comptage français avec l'API RDD.

**Commande :**

```python
print(agents.rdd.filter(lambda row: row.country_name == 'France').count())
print(french_agents.count())
```

**Résultat obtenu :**

```text
[Stage 28:>                                                         (0 + 1) / 1]


RDD France: 94
DataFrame France: 94
```

**Explication :** `.rdd` expose un RDD de `Row`. Le résultat RDD, 94, égale celui du DataFrame. Les expressions DataFrame profitent de l'optimiseur SQL ; la lambda Python implique en plus un worker et de la sérialisation Python.

**Interprétation du résultat :** Le calcul RDD et le calcul DataFrame retournent tous deux 94 agents français. Cette égalité vérifie le résultat, sans fournir une comparaison de performance.

**Capture d'exécution :** [fenêtre Windows Terminal du nouveau lancement](assets/evidence/tp_execution_terminal.png). Les lignes visibles sont un extrait verbatim du [log complet de ce lancement](assets/evidence/tp_fresh_run_output.txt).

## Additional executed SQL demonstration

The original assignment asks for Spark query syntax before the numbered TP. `../sql_syntax_demo.py` separately executes `select`, `filter`/`where`, Boolean conditions, `isin`, `like`, `between`, `groupBy`, aggregation, sorting, `limit`, `distinct`, `withColumn`, `join`, actions, Spark SQL and `explain()`. The real output is `../sql_syntax_demo_output.txt`; a separate fresh run is saved in [`sql_fresh_run_output.txt`](assets/evidence/sql_fresh_run_output.txt). The [SQL result screenshot](assets/evidence/sql_terminal.png) displays a verbatim excerpt of that saved fresh run. This is additional implementation evidence, not one of the fourteen original TP questions. See [EXECUTION_RESULTS.md](EXECUTION_RESULTS.md) for observed values.
