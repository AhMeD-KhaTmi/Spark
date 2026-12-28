"""Construit le rapport a partir des sorties reelles conservees dans ce dossier."""

from pathlib import Path
import re


ROOT = Path(__file__).parent
tp = (ROOT / "tp_spark_sql_output.txt").read_text(encoding="utf-8-sig", errors="replace")
sql = (ROOT / "sql_syntax_demo_output.txt").read_text(encoding="utf-8-sig", errors="replace")
shell = (ROOT / "pyspark_shell_session.txt").read_text(encoding="utf-8-sig", errors="replace")
inspection = (ROOT / "data_inspection.txt").read_text(encoding="utf-8-sig", errors="replace")
install = (ROOT / "install_log.txt").read_text(encoding="utf-8-sig", errors="replace")


def section(n):
    match = re.search(rf"(?m)^=== ETAPE {n} .*?===\s*$", tp)
    if not match:
        raise ValueError(f"Sortie de l'etape {n} absente")
    end = re.search(r"(?m)^=== (?:ETAPE|VERIFICATION)", tp[match.end():])
    block = tp[match.end(): match.end() + end.start() if end else None]
    block = block.split("Opération réussie")[0]
    block = re.sub(r"\r\[Stage[^\n]*", "", block)
    return block.strip()


def code(s, lang="text"):
    return f"```{lang}\n{s.strip()}\n```\n"


def step(n, title, goal, command, explanation, output=None):
    return (f"### Étape {n} — {title}\n\n**Objectif :** {goal}\n\n"
            f"**Commande :**\n\n{code(command, 'python' if n >= 3 else 'powershell')}\n"
            f"**Résultat obtenu :**\n\n{code(output if output is not None else section(n))}\n"
            f"**Explication :** {explanation}\n\n")


parts = ["""# PROJET 2 : Spark SQL et DataFrames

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
| Conditions | `(a) & (b)`, `(a) \\| (b)`, `~(a)` |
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

"""]
for pattern in [r"ET: .*", r"OU: .*", r"NON: .*", r"ISIN: .*", r"LIKE: .*", r"BETWEEN: .*", r"Pays distincts: .*", r"SQL vs API France: .*", r"== Physical Plan =="]:
    m = re.search(pattern, sql)
    if not m:
        raise ValueError(f"Sortie SQL absente: {pattern}")
    parts.append(f"- `{m.group(0)}`\n")
parts.append("""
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

""")
for label, pattern in [("Python", r"Python: Python .*"), ("Java", r"Java: openjdk version .*"), ("PySpark", r"PySpark: .*"), ("Spark", r"version 4\.3\.0")]:
    m = re.search(pattern, install)
    if not m:
        raise ValueError(f"Version absente: {label}")
    parts.append(f"- {m.group(0)}\n")
version_log = install.split("CORRECTION DE SPARK-SUBMIT", 1)[1].strip()
parts.append("\n**Vérification réelle de `spark-submit --version` après correction :**\n\n" + code(version_log))
parts.append("""
## 4. TP Spark SQL et DataFrames

Un DataFrame réunit des lignes structurées dont les colonnes ont des noms et types. Un RDD peut représenter des éléments sans schéma tabulaire ; son API est de plus bas niveau. Le fichier `agents.json` a les colonnes `country_name`, `id`, `latitude`, `longitude` et `sex`. Le shell a été démarré dans `data`, ce qui rend `spark.read.json('agents.json')` valide ; le script autonome utilise le chemin `data/agents.json` depuis la racine du projet.

""")

size = re.search(r"Taille octets: \d+", inspection).group(0)
lines = re.search(r"Nombre de lignes: \d+", inspection).group(0)
first = inspection.split("Premiers 300 caracteres:\n", 1)[1].split("HEAD 10:", 1)[0].strip()
parts.append(step(1, "Télécharger les données", "Obtenir le fichier original du sujet et contrôler sa taille et son format.",
    "Invoke-WebRequest 'https://s3-eu-west-1.amazonaws.com/course.oc-static.com/courses/4297166/agents.json' -OutFile 'D:/ADATA/agents.json'\nCopy-Item 'D:/ADATA/agents.json' 'D:/ADATA/projet2-spark/data/agents.json'\n(Get-Item 'data/agents.json').Length\n(Get-Content 'data/agents.json' | Measure-Object -Line).Lines",
    "Le fichier téléchargé est l'original. Les premiers caractères montrent un objet JSON suivi d'un autre à la ligne suivante : c'est du JSON Lines, que `spark.read.json` lit directement sans option `multiLine`.",
    f"{size}\n{lines}\nPremiers caractères :\n{first}"))
head = inspection.split("HEAD 10:\n", 1)[1].split("TAIL 10:", 1)[0].strip()
tail = inspection.split("TAIL 10:\n", 1)[1].strip()
parts.append(step(2, "Comparer head et tail", "Afficher les dix premières et les dix dernières lignes du fichier.",
    "Get-Content 'data/agents.json' -TotalCount 10   # équivalent Windows de head -n 10\nGet-Content 'data/agents.json' -Tail 10         # équivalent Windows de tail -n 10",
    "`head` affiche le début, `tail` la fin. La formulation « dix dernières avec head » dans l'énoncé est contradictoire ; les deux commandes ont donc été exécutées. Un DataFrame Spark n'a pas d'ordre des lignes garanti sans tri.",
    "HEAD 10:\n" + head + "\nTAIL 10:\n" + tail))
banner = "SparkSession available as 'spark'."
if banner not in shell:
    raise ValueError("Bandeau SparkSession absent du transcript")
shell_step3 = shell.split("=== ETAPE 3 ===", 1)[1].split("=== ETAPE 4 ===", 1)[0].strip()
parts.append(step(3, "Démarrer le shell PySpark", "Vérifier l'entrée interactive et l'objet SparkSession.",
    "D:\\ADATA\\.venv\\Scripts\\pyspark.cmd\nprint(type(spark))\nspark.range(5).show()",
    "Le shell fournit `spark` comme `pyspark.sql.session.SparkSession`, point d'entrée des DataFrames et de SQL. `sc` est aussi disponible pour les RDD. Le test a créé un DataFrame de cinq entiers.",
    "SparkSession available as 'spark'.\n=== ETAPE 3 ===\n" + shell_step3))

metadata = [
    (4, "Lire le JSON", "Créer un DataFrame et examiner son schéma.", "agents = spark.read.json('agents.json')\nprint(agents)\nagents.printSchema()", "Spark infère le schéma en parcourant les données. Les colonnes sont affichées par ordre alphabétique. La représentation obtenue correspond à celle du sujet, avec `id: bigint` ; `printSchema` affiche le type équivalent `long`."),
    (5, "Filtrer les agents français", "Créer un sous ensemble France.", "french_agents = agents.filter(agents.country_name == 'France')\nprint(french_agents)", "`filter` produit un nouveau DataFrame immuable. La transformation est paresseuse : aucun calcul complet n'est lancé par sa seule définition."),
    (6, "Compter les agents chinois", "Mesurer les lignes où le pays vaut China.", "chinese_agents = agents.filter(agents.country_name == 'China')\nprint(chinese_agents.count())", "Le nom `China` a été vérifié dans les données (`China present: True`, `Chine present: False`). `count()` est une action ; elle déclenche un job. Le résultat est 1 812."),
    (7, "Premier élément filtré", "Voir le premier agent français.", "print(french_agents.first())", "Le sujet ne précise pas quel filtre utiliser ici. Nous prenons `french_agents`, le seul DataFrame filtré défini avant cette étape. `first()` est une action qui renvoie un `Row`."),
    (8, "Premier agent chinois", "Voir le premier `Row` chinois.", "print(chinese_agents.first())", "Le filtre utilise le libellé `China` présent dans le fichier. `first()` lit la première ligne du résultat courant ; l'ordre n'est pas garanti sans `orderBy`."),
    (9, "Accéder aux attributs d'un Row", "Afficher pays et identifiant de l'agent français.", "agent = french_agents.first()\nprint(agent.country_name, agent.id)\nprint(agent['id'], agent.asDict())", "L'énoncé emploie `agent` sans le définir. Nous supposons qu'il désigne le premier agent français. Un `Row` permet l'accès par attribut, par clé et la conversion en dictionnaire. L'identifiant obtenu, 5130782577, correspond au sujet."),
    (10, "Combiner deux conditions", "Comparer deux écritures du filtre France et latitude négative.", "print(agents.filter(agents.country_name == 'France').filter(agents.latitude < 0).count())\nprint(agents.filter((agents.country_name == 'France') & (agents.latitude < 0)).count())", "Les deux méthodes donnent 41, comme le sujet. `&` combine les colonnes booléennes ; chaque condition doit être entre parenthèses. Le mot clé Python `and` essaierait d'évaluer une colonne comme un booléen ordinaire et échouerait."),
    (11, "Afficher les agents français", "Visualiser le DataFrame filtré.", "french_agents.show()", "`show()` affiche 20 lignes par défaut et tronque les longues valeurs à 20 caractères. L'orthographe `frensh_agents` dans l'énoncé est corrigée en `french_agents`. `show()` évite de transférer les 94 lignes au driver comme le ferait `collect()`."),
    (12, "Limiter à dix lignes", "Afficher dix lignes françaises.", "french_agents.limit(10).show()", "`limit(10)` est une transformation qui produit un DataFrame ; `show()` est l'action qui affiche les lignes. `take(10)`, lui, renverrait une liste de `Row`."),
    (13, "Mettre en cache", "Conserver le DataFrame pour une nouvelle action.", "print(agents.persist())\nprint(agents.is_cached, agents.storageLevel)\nprint(agents.count())", "`persist()` marque les données pour conservation. L'action `count()` matérialise le cache ; ici le niveau annoncé est mémoire et disque. `cache()` utilise le niveau par défaut de `persist()`. `unpersist()` libère ensuite les ressources."),
    (14, "Accéder au RDD", "Reproduire le comptage français avec l'API RDD.", "print(agents.rdd.filter(lambda row: row.country_name == 'France').count())\nprint(french_agents.count())", "`.rdd` expose un RDD de `Row`. Le résultat RDD, 94, égale celui du DataFrame. Les expressions DataFrame profitent de l'optimiseur SQL ; la lambda Python implique en plus un worker et de la sérialisation Python."),
]
for args in metadata:
    parts.append(step(*args))

parts.append("""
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

""")

(ROOT / "rapport_projet2_spark.md").write_text("".join(parts), encoding="utf-8")
