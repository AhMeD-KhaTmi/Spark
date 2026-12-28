# Étapes facultatives 15 et 16 — Partitionnement local

Les étapes 1 à 14 utilisent le fichier original du projet. Cette extension travaille sur le même fichier. Elle exécute Spark sur un ordinateur physique et montre comment plusieurs tâches peuvent se chevaucher sur ce PC.

## Étape 15 — Répartir et vérifier les données

- **Partition Spark.** C'est un lot de lignes manipulé par un stage. Pour un stage donné, chaque tâche traite une partition. Un thread peut exécuter plusieurs tâches successivement. Les **workers Python** exécutent le code Python demandé par l'API RDD. Un PID identifie un processus et peut être réutilisé d'une tâche à l'autre. Il ne compte pas les cœurs actifs.
- **Mode local et cluster.** `local[4]` dispose de quatre threads de travail sur la même machine. Un cluster peut placer les executors sur plusieurs machines. L'onglet Executors affiche ici le driver local.
- **Fragmentation en base.** Une base peut stocker des fragments durables d'une table et les gérer pour les requêtes suivantes. Le partitionnement de ce TP organise des données pour un calcul Spark. `repartition()` ne réécrit pas `agents.json`.
- **Répartition cyclique.** `repartition(4)` produit un nouveau DataFrame en redistribuant les lignes entre quatre partitions. Le shuffle transfère les enregistrements entre partitions du calcul, même en local.
- **Hachage.** `repartition(4, "country_name")` attribue une partition selon le hachage de cette colonne. Les lignes d'un même pays restent ensemble. Plusieurs pays peuvent aboutir à la même partition, avec des volumes inégaux.
- **Réduction.** `coalesce(2)` regroupe des partitions existantes sans ajouter de shuffle. Le shuffle qui a créé les quatre partitions en amont figure toujours dans le plan.

Le script confirme les tailles avec `getNumPartitions()` et `spark_partition_id()`, y compris les partitions vides. Il vérifie les 10 000 lignes et 94 agents France pour chaque stratégie. Il utilise aussi `exceptAll()` dans les deux sens pour comparer les lignes en tenant compte des doublons. Le DataFrame initial conserve sa partition de lecture. La fonction `mapPartitionsWithIndex()` produit un total et un compte France par partition. Leur somme concorde avec les résultats de l'API DataFrame et de Spark SQL.

## Étape 16 — Mesurer et observer

Le benchmark compare un et quatre threads sur une partition, puis quatre threads sur 2, 4, 8 et 16 partitions. Chaque configuration démarre dans un nouveau processus Python et une nouvelle application Spark. Le chronomètre exclut le lancement de Spark et l'inférence du schéma. Deux essais d'échauffement précèdent huit essais mesurés. Chaque essai vérifie les résultats et supprime le cache Spark à la fin.

| Mesure | Travail inclus |
| --- | --- |
| Préparation | Charger les partitions, les redistribuer si demandé, puis matérialiser le DataFrame complet avec `persist()` et `count()`. |
| De bout en bout | Préparation plus le premier comptage des agents France. Le shuffle de répartition est inclus pour 2 à 16 partitions. |
| Partitions matérialisées | Répéter le comptage France sur le DataFrame déjà matérialisé. |

La préparation inclut le coût de lecture et de remplissage du cache. Elle ne donne donc pas un temps isolé de shuffle. L'interface Spark permet d'observer les volumes de shuffle par stage. Le cache Spark suit le même protocole dans chaque configuration. Le cache du système d'exploitation reste actif. Les résultats portent sur la machine et le fichier du TP.

## Reproduire

Utiliser Python 3.12, Java 17 et PySpark 4.3.0, depuis la racine du projet.

**Windows PowerShell**

```powershell
py -3.12 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install pyspark==4.3.0
& .\.venv\Scripts\python.exe .\tp_partitionnement.py --threads 4 --ui
& .\.venv\Scripts\python.exe .\benchmark_partitionnement.py
```

**Linux Bash** (commandes prévues pour Linux. Les résultats publiés proviennent de Windows.)

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install pyspark==4.3.0
.venv/bin/python tp_partitionnement.py --threads 4 --ui
.venv/bin/python benchmark_partitionnement.py
```

Avec `--ui`, laisser le terminal ouvert et utiliser l'adresse affichée. La commande indique les IDs des jobs du groupe `partition-partials`. Dans **Jobs**, ouvrir le job et son DAG. Dans **Stages**, ouvrir le stage de calcul des résultats partiels, puis déplier **Event Timeline**. Comparer les débuts et fins des tâches pour observer leur chevauchement. Dans les tableaux, **Shuffle Read** et **Shuffle Write** montrent les données redistribuées. **Executors** indique les ressources locales. **Storage** du [benchmark de cache précédent](LOCAL_EXPERIMENTS.md#web-ui-evidence) montre un DataFrame maintenu en cache. Le script de partitionnement libère les ressources à la sortie et le benchmark retire le cache à la fin de chaque essai.

Si le port 4040 est occupé, ouvrir le port affiché par Spark. Si Java est introuvable, vérifier `JAVA_HOME` et `java -version`. Lancer les scripts avec le Python de l'environnement virtuel. Le même exécutable est transmis aux workers par `PYSPARK_PYTHON`. Les avertissements Windows liés à Hadoop figurent dans les journaux de l'environnement. Lancer de préférence le benchmark sans autre application Spark active.

## Preuves du projet

- [Comptes par partition et résultats partiels](assets/partitioning/tp_partitionnement.json)
- [Mesures brutes JSON](assets/partitioning/benchmark_partitionnement.json) et [CSV](assets/partitioning/benchmark_partitionnement.csv)
- [Minimum, maximum, moyenne, médiane et écart type](assets/partitioning/benchmark_partitionnement_summary.csv)

Les tailles observées vont de 5 000 lignes par partition avec deux partitions à 625 avec seize. Avec quatre partitions cycliques, chaque partition contient 2 500 lignes. Le hachage par pays donne **1 613, 1 627, 1 442 et 5 318** lignes. Après `coalesce(2)`, le résultat est de **5 000 et 5 000**. Les partitions cycliques donnent le compte France **26 + 21 + 16 + 31 = 94**.

Médianes mesurées, sur le fichier original sous Windows :

| Threads | Partitions | Préparation (ms) | De bout en bout (ms) | Sur partitions matérialisées (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 112,9 | 173,9 | 57,1 |
| 4 | 1 | 126,3 | 203,7 | 71,4 |
| 4 | 2 | 117,7 | 174,4 | 57,9 |
| 4 | 4 | 124,3 | 189,8 | 61,3 |
| 4 | 8 | 135,6 | 203,7 | 75,9 |
| 4 | 16 | 187,9 | 287,0 | 98,9 |

À quatre threads, passer de 4 à 16 partitions augmente la durée médiane de bout en bout dans cette série. Les autres configurations ne suivent pas une progression régulière. La préparation, le shuffle et l'ordonnancement contribuent au temps mesuré. Les volumes observés dans le Web UI montrent que le shuffle existe même sur une machine. Le benchmark n'isole pas chaque surcharge et les essais ne constituent pas une mesure de scalabilité à plusieurs hôtes.

Pour reconstruire le [graphique SVG des médianes](assets/partitioning/benchmark_partitionnement.svg), utiliser le fichier JSON exporté :

```text
python plot_partitionnement.py partition_benchmark_results/benchmark_partitionnement.json partition_benchmark_results/benchmark_partitionnement.svg
```

Dans la démonstration Web UI, le job 74 contient le stage 141. Les quatre tâches ont la même heure de lancement enregistrée. Elles se recouvrent pendant environ 2,9 secondes en local. Le stage lit 341 204 octets de shuffle (333,2 Kio) pour 10 000 lignes, écrits dans le stage amont 139. Le temps du stage RDD inclut le démarrage des workers Python. Il ne fait pas partie des timings DataFrame. La chronologie de la diapositive 44 est tracée à partir des débuts et durées exportés par Spark.

- [PowerShell, sortie réelle du TP 15](assets/partitioning/partition_terminal.png)
- [DAG du job 74](assets/partitioning/partition_ui_job.png), [stage 141](assets/partitioning/partition_ui_stage.png) et [Executors](assets/partitioning/partition_ui_executors.png)
- [Métriques Spark et chronologie brute des tâches](assets/partitioning/partition_ui_metrics.json)
