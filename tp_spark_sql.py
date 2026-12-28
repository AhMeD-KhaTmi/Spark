"""TP Spark SQL : etapes 4 a 14 sur le fichier original agents.json."""

import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession


os.environ["PYSPARK_PYTHON"] = sys.executable
DATA = Path(__file__).parent / "data" / "agents.json"
spark = SparkSession.builder.master("local[*]").appName("TP-SparkSQL-Agents").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

try:
    print("=== ETAPE 4 : lecture JSON ===", flush=True)
    agents = spark.read.json(str(DATA))
    print(agents)
    agents.printSchema()

    print("=== ETAPE 5 : filtre France ===", flush=True)
    french_agents = agents.filter(agents.country_name == "France")
    print(french_agents)

    print("=== VERIFICATION DU NOM CHINA ===", flush=True)
    agents.select("country_name").distinct().orderBy("country_name").show(300, False)
    print("China present:", agents.filter(agents.country_name == "China").count() > 0)
    print("Chine present:", agents.filter(agents.country_name == "Chine").count() > 0)

    print("=== ETAPE 6 : nombre chinois ===", flush=True)
    chinese_agents = agents.filter(agents.country_name == "China")
    print(chinese_agents.count())

    print("=== ETAPE 7 : premier francais filtre ===", flush=True)
    print(french_agents.first())

    print("=== ETAPE 8 : premier chinois ===", flush=True)
    print(chinese_agents.first())

    print("=== ETAPE 9 : objet Row ===", flush=True)
    agent = french_agents.first()
    print(agent.country_name, agent.id)
    print("id via index:", agent["id"])
    print("dictionnaire:", agent.asDict())

    print("=== ETAPE 10 : deux conditions ===", flush=True)
    print(agents.filter(agents.country_name == "France").filter(agents.latitude < 0).count())
    print(agents.filter((agents.country_name == "France") & (agents.latitude < 0)).count())

    print("=== ETAPE 11 : show ===", flush=True)
    french_agents.show()

    print("=== ETAPE 12 : limit 10 ===", flush=True)
    french_agents.limit(10).show()

    print("=== ETAPE 13 : persist ===", flush=True)
    print(agents.persist())
    print("is_cached:", agents.is_cached)
    print("storageLevel:", agents.storageLevel)
    print("count apres persist:", agents.count())

    print("=== ETAPE 14 : RDD ===", flush=True)
    print("RDD France:", agents.rdd.filter(lambda row: row.country_name == "France").count())
    print("DataFrame France:", french_agents.count())
    agents.unpersist()
finally:
    spark.stop()
