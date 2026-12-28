# PROJET 2 : Spark SQL et DataFrames

## Introduction

Ce projet présente Apache Spark dans le contexte des données semi structurées, décrit deux syntaxes de requête, documente son installation sous Windows et exécute les 14 étapes du TP sur le fichier original `agents.json`. L'environnement utilisé est Python 3.12.10, Java 17.0.21 et PySpark 4.3.0 en mode local. Toutes les sorties du TP et de la démonstration SQL proviennent des exécutions enregistrées dans les fichiers `.txt` du dossier.

## 1. Présentation de Spark dans un contexte NoSQL

### Nature et fonctionnement

Apache Spark est un moteur d'analyse distribué né au laboratoire AMPLab de l'Université de Californie à Berkeley, puis devenu projet Apache. Il répartit des calculs sur plusieurs cœurs ou machines. Le **driver** prépare le travail, construit le plan d'exécution et coordonne les résultats. Un gestionnaire de cluster attribue les ressources : Spark Standalone, YARN ou Kubernetes dans les déploiements courants. Les **executors** exécutent les tâches sur les partitions de données. Dans ce TP, `local[*]` utilise tous les cœurs disponibles d'un seul ordinateur ; il n'y a pas de cluster externe. Le plan des transformations forme un DAG, graphe orienté des calculs à exécuter.

Spark n'est pas une base de données NoSQL. Une base NoSQL stocke et sert des données ; Spark les lit, les transforme et produit des résultats. Le fichier JSON Lines de ce TP est un exemple de données semi structurées. Spark peut également lire des systèmes NoSQL par des connecteurs adaptés, par exemple MongoDB pour les documents, Cassandra ou HBase pour les familles de colonnes, Redis pour les paires clé valeur et Elasticsearch pour la recherche. Les connecteurs et leur compatibilité doivent être installés séparément. Le classement NoSQL inclut aussi les bases de graphes ; GraphX, lui, est un module de traitement de graphes, pas une base de graphes transactionnelle.

### API et modules

Un **RDD** est une collection distribuée de bas niveau ; il peut contenir des objets sans schéma tabulaire imposé. Un **DataFrame** est une collection distribuée structurée avec des colonnes nommées et typées. Spark SQL connaît ce schéma et peut optimiser le plan avec Catalyst. Un **Dataset** typé est disponible surtout en Scala et Java ; PySpark utilise principalement les DataFrames. La `SparkSession` est le point d'entrée pour lire les données, créer les DataFrames et lancer SQL. Le `SparkContext`, accessible par `sc`, reste l'entrée de bas niveau pour les RDD.

Les transformations comme `filter`, `select` et `limit` sont **paresseuses** : elles construisent un nouveau plan sans traiter immédiatement toutes les données. Une action comme `count`, `first` ou `show` déclenche l'exécution. Spark peut garder un résultat intermédiaire en mémoire ou sur disque avec `persist`, ce qui aide lorsque le même calcul est réutilisé. Ses modules couvrent Spark Core, Spark SQL, Structured Streaming, MLlib pour l'apprentissage automatique et GraphX pour les graphes. Les API sont disponibles en Python, Scala, Java, R et SQL.

### Comparaison et usages

| Outil | Fonction principale | Données conservées durablement | Exemple d'usage |
|---|---|---|---|
| Spark | Calcul et analyse distribués | Pas comme base transactionnelle | ETL, analyse, ML, flux |
| Hadoop MapReduce | Traitement batch par jobs map et reduce | Dans HDFS ou autre stockage | Traitements batch classiques |
| Base NoSQL | Stockage et interrogation opérationnelle | Oui | Documents, colonnes, clé valeur, graphes |

Spark offre une API plus riche que MapReduce et peut accélérer les traitements itératifs en réutilisant les données en mémoire. La performance dépend toutefois de la taille, des échanges réseau et du plan choisi ; le cache consomme des ressources. Spark convient aux ETL, analyses, modèles ML et flux de données. Il ne remplace pas une base de stockage transactionnelle. Il sait lire notamment JSON, CSV et Parquet ; d'autres formats comme Avro peuvent demander un module ou une configuration adaptée.

## 2. Syntaxe d'interrogation Spark

### Lecture et API DataFrame

La lecture du fichier s'écrit `df = spark.read.json('data/agents.json')`. `df.printSchema()` affiche les types et `df.show(5)` montre cinq lignes. D'autres sources passent par `spark.read.csv(...)`, `spark.read.parquet(...)` ou `spark.read.format('jdbc').option(...).load()` avec les paramètres du pilote et de la connexion.

| Opération | Exemple exécuté ou syntaxe |
|---|---|
| Colonnes | `df.select('country_name', 'id')` |
| Filtre | `df.filter(df.country_name == 'France')` ou `df.where(...)` |
| Conditions | `(a) & (b)`, `(a) \| (b)`, `~(a)` |
| Ensemble et motifs | `df.country_name.isin('France', 'China')`, `.like('Fr%')` |
| Intervalle | `df.latitude.between(-1, 1)` |
| Regroupement | `df.groupBy('country_name').count()` |
| Agrégats | `df.agg(F.count('*'), F.avg('latitude'), F.min('latitude'), F.max('latitude'))` |
| Tri et limite | `df.orderBy(F.desc('id')).limit(10)` |
| Valeurs distinctes | `df.select('country_name').distinct()` |
| Nouvelle colonne | `df.withColumn('hemisphere', F.when(F.col('latitude') >= 0, 'Nord').otherwise('Sud'))` |
| Jointure | `df.join(continents, 'country_name', 'inner')` |
| Actions | `show()`, `count()`, `first()`, `take(2)`, `collect()` |

`collect()` ramène toutes les lignes au processus driver : il faut l'éviter sur un grand jeu de données. `take(2)` ramène seulement deux objets `Row`. Le script `sql_syntax_demo.py` exécute chaque exemple ; sa sortie complète est dans `sql_syntax_demo_output.txt`.

**Résultats réellement obtenus dans la démonstration :**

- `ET: 41`
- `OU: 1906`
- `NON: 8188`
- `ISIN: 1906`
- `LIKE: 95`
- `BETWEEN: 244`
- `Pays distincts: 168`
- `SQL vs API France: 94 94`
- `== Physical Plan ==`

### Spark SQL et équivalences

On crée une vue temporaire avec `df.createOrReplaceTempView('agents')`, puis on interroge cette vue avec `spark.sql(...)`. La grammaire utilisée comprend `SELECT ... FROM ... WHERE ... GROUP BY ... HAVING ... ORDER BY ... LIMIT`, les jointures, les agrégats et `CASE WHEN` :

```sql
SELECT country_name, COUNT(*) AS n
FROM agents
WHERE latitude < 0
GROUP BY country_name
HAVING COUNT(*) >= 10
ORDER BY n DESC
LIMIT 5;
```

| Besoin | API DataFrame | Spark SQL |
|---|---|---|
| Sélection | `df.select('country_name')` | `SELECT country_name FROM agents` |
| Filtre | `df.filter(df.country_name == 'France')` | `WHERE country_name = 'France'` |
| Regroupement | `df.groupBy('country_name').count()` | `GROUP BY country_name` et `COUNT(*)` |
| Tri | `df.orderBy(F.desc('id'))` | `ORDER BY id DESC` |
| Limite | `df.limit(10)` | `LIMIT 10` |
| Jointure | `df.join(continents, 'country_name')` | `JOIN continents c ON a.country_name = c.country_name` |

L'API et SQL emploient le moteur de planification de Spark SQL. La démonstration donne **94 et 94** pour le nombre d'agents français. `explain()` a affiché un plan physique (voir `sql_syntax_demo_output.txt`) : il rend visible le filtre et la lecture du fichier. Les transformations restent paresseuses jusqu'à une action.

## 3. Installation et environnement

La voie A du guide, Spark 2.3.1, requiert une ancienne pile Java 8 et Python 3.6. Elle n'a pas été exécutée : cet ordinateur Windows dispose de Java 17 et Python 3.12, et le projet fonctionnait déjà avec PySpark moderne. La voie B a donc été utilisée avec **PySpark 4.3.0** plutôt que 3.5.x ; les commandes du TP ont été validées réellement avec cette version. L'installation native Windows a fonctionné sans `winutils.exe` pour ce TP ; Spark a affiché des avertissements Hadoop non bloquants.

Les installations Python et Java ont été lancées par l'utilisateur avec `winget`. PySpark a été installé dans `D:/ADATA/.venv` avec `pip install pyspark==4.3.0`. Le premier appel de `spark-submit.cmd --version` a échoué, car la session ne trouvait pas le bon Python et `SPARK_HOME`. Après avoir défini `PYSPARK_PYTHON` sur le Python virtuel et `SPARK_HOME` sur `D:/ADATA/.venv/Lib/site-packages/pyspark`, la même commande a réussi. Le journal brut est `install_log.txt`. La session interactive `pyspark` a affiché `SparkSession available as 'spark'` et le test `spark.range(5).show()` a affiché les valeurs 0 à 4.

**Versions réellement vérifiées :**

- Python: Python 3.12.10
- Java: openjdk version "17.0.21.1" 2026-11-17
- PySpark: 4.3.0
- version 4.3.0

**Vérification réelle de `spark-submit --version` après correction :**

```text
SPARK_HOME=D:\ADATA\.venv\Lib\site-packages\pyspark
PYSPARK_PYTHON=D:\ADATA\.venv\Scripts\python.exe
WARNING: Using incubator modules: jdk.incubator.vector
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 4.3.0
      /_/
                        
Using Scala version 2.13.18, OpenJDK 64-Bit Server VM, 17.0.21.1
Branch HEAD
Compiled by user runner on 2026-10-27T00:27:28Z
Revision 98bc0212c94705434471627068f41e374ccab143
Url https://github.com/apache/spark
Type --help for more information.
spark-submit exit code: 0
```

## 4. TP Spark SQL et DataFrames

Un DataFrame réunit des lignes structurées dont les colonnes ont des noms et types. Un RDD peut représenter des éléments sans schéma tabulaire ; son API est de plus bas niveau. Le fichier `agents.json` a les colonnes `country_name`, `id`, `latitude`, `longitude` et `sex`. Le shell a été démarré dans `data`, ce qui rend `spark.read.json('agents.json')` valide ; le script autonome utilise le chemin `data/agents.json` depuis la racine du projet.

### Étape 1 — Télécharger les données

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

### Étape 2 — Comparer head et tail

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

### Étape 3 — Démarrer le shell PySpark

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

### Étape 4 — Lire le JSON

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

### Étape 5 — Filtrer les agents français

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

### Étape 6 — Compter les agents chinois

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

### Étape 7 — Premier élément filtré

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

### Étape 8 — Premier agent chinois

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

### Étape 9 — Accéder aux attributs d'un Row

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

### Étape 10 — Combiner deux conditions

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

### Étape 11 — Afficher les agents français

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

### Étape 12 — Limiter à dix lignes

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

### Étape 13 — Mettre en cache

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

### Étape 14 — Accéder au RDD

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


## 5. Problèmes rencontrés et remarques

- **T1 :** `head` et « dernières lignes » sont incompatibles ; les deux extrémités du fichier ont été montrées.
- **T2 :** le fichier est du JSON Lines, et non un tableau JSON multi ligne.
- **T3 et T9 :** `agent` manquait ; il a été défini comme `french_agents.first()`, hypothèse explicitée aux étapes 7 et 9.
- **T4 :** la faute `frensh_agents` a été corrigée.
- **T5 :** le fichier est original ; `France 5130782577` et `41` correspondent aux valeurs attendues.
- **T6 :** `China` existe dans le fichier et `Chine` n'y figure pas.
- **T7 :** les comparaisons utilisent `&` et des parenthèses ; `and` n'est pas applicable aux colonnes.
- **T8 :** Spark est un moteur de traitement, et non une base NoSQL.
- **Environnement :** le premier essai de `spark-submit` a échoué faute de variables Python et `SPARK_HOME`. L'essai corrigé a affiché Spark 4.3.0. Une première tentative de piloter le shell par entrée redirigée n'a pas créé `spark` ; la vraie session interactive a ensuite réussi. L'absence de `winutils.exe` a produit un avertissement sans bloquer le TP.

## 6. Approfondissement facultatif : partitionnement local

**Étape 15.** Sur le même fichier de 10 000 lignes, la lecture a produit une partition. En mode `local[4]`, `repartition(4)` a réparti 2 500 lignes dans chaque partition. Avec la clé `country_name`, les quatre tailles mesurées sont 1 613, 1 627, 1 442 et 5 318. `coalesce(2)` après la répartition cyclique a regroupé les quatre partitions en deux groupes de 5 000 lignes. Les lignes et leurs multiplicités ont été vérifiées avec `exceptAll()` dans les deux sens. Les comptes partiels du RDD, 26 + 21 + 16 + 31, donnent 94 comme le DataFrame et Spark SQL.

**Étape 16.** Six configurations locales ont été mesurées à raison de huit essais chacune après échauffement. À quatre threads, les médianes de bout en bout de **189,8 ms à 4 partitions** et **287,0 ms à 16 partitions** incluent lecture, répartition, matérialisation et comptage. Le stage 141 du job affiché dans Spark Web UI a exécuté quatre tâches qui se chevauchent sur le même ordinateur. Les [commandes, mesures brutes, graphiques et captures](docs/PARTITIONING.md) documentent l'expérience et ses limites.

## Conclusion

Le TP montre la lecture d'un fichier JSON Lines, les transformations paresseuses, les actions, le cache et le passage d'un DataFrame à un RDD. Les requêtes SQL et l'API DataFrame utilisent Spark SQL et donnent les mêmes résultats. Toutes les étapes 1 à 14 ont été exécutées sur le fichier original.

## Annexes et vérification

Fichiers : `README.md`, `rapport_projet2_spark.md`, `presentation_spark.html`, `tp_spark_sql.py`, `tp_spark_sql_output.txt`, `pyspark_shell_session.txt`, `sql_syntax_demo.py`, `sql_syntax_demo_output.txt`, `install_log.txt`, `data_inspection.txt` et `data/agents.json`. Le fichier `shell_steps.py` conserve les commandes de la session.

- [x] R1 : présentation de Spark et clarification NoSQL.
- [x] R2 : syntaxe API et SQL, table d'équivalence, `explain()` et démonstration exécutée.
- [x] R3 : versions, installation, `spark-submit --version` et test du shell documentés.
- [x] R4 : étapes 1 à 14 avec objectif, commande, sortie réelle et explication.
- [x] `head` et `tail` exécutés ; pièges T1 à T9 traités.
- [x] Valeurs `5130782577`, `41` et schéma comparées au sujet.
- [x] Nom `China` vérifié ; scripts TP et SQL exécutés sans erreur.
- [x] Transcript interactif, journaux de sortie et journal d'installation présents.
- [x] Dataset original conservé et écarts de version signalés.

