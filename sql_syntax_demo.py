"""Exemples executables de l'API DataFrame et de Spark SQL."""

import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
spark = SparkSession.builder.master("local[*]").appName("SQL-Syntax-Demo").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

try:
    df = spark.read.json(str(Path(__file__).parent / "data" / "agents.json"))
    print("=== LECTURE ===", flush=True)
    df.printSchema()
    df.show(5)
    print("=== SELECT, FILTER, WHERE, BOOLEAN, ISIN, LIKE, BETWEEN ===", flush=True)
    df.select("country_name", "id").show(3)
    df.filter(df.country_name == "France").show(3)
    df.where(df.country_name == "France").show(3)
    print("ET:", df.filter((df.country_name == "France") & (df.latitude < 0)).count())
    print("OU:", df.filter((df.country_name == "France") | (df.country_name == "China")).count())
    print("NON:", df.filter(~(df.country_name == "China")).count())
    print("ISIN:", df.filter(df.country_name.isin("France", "China")).count())
    print("LIKE:", df.filter(df.country_name.like("Fr%")).count())
    print("BETWEEN:", df.filter(df.latitude.between(-1, 1)).count())
    print("=== GROUPBY, AGG, ORDERBY, LIMIT, DISTINCT, WITHCOLUMN ===", flush=True)
    df.groupBy("country_name").count().orderBy(F.desc("count")).show(5)
    df.agg(F.count("*").alias("n"), F.avg("latitude").alias("avg_lat"),
           F.min("latitude").alias("min_lat"), F.max("latitude").alias("max_lat")).show()
    df.orderBy(F.asc("id")).limit(3).show()
    print("Pays distincts:", df.select("country_name").distinct().count())
    df.withColumn("hemisphere", F.when(F.col("latitude") >= 0, "Nord").otherwise("Sud")) \
      .select("country_name", "hemisphere").show(3)
    print("=== JOIN ===", flush=True)
    continents = spark.createDataFrame([("France", "Europe"), ("China", "Asie")],
                                       ["country_name", "continent"])
    joined = df.join(continents, "country_name", "inner")
    joined.select("country_name", "continent", "id").show(3)
    print("=== ACTIONS ===", flush=True)
    print("show above; count:", df.count())
    print("first:", df.first())
    print("take(2):", df.take(2))
    print("collect on limit(2):", df.limit(2).collect())
    print("=== SQL ===", flush=True)
    df.createOrReplaceTempView("agents")
    continents.createOrReplaceTempView("continents")
    spark.sql("SELECT country_name, COUNT(*) AS n FROM agents GROUP BY country_name ORDER BY n DESC LIMIT 5").show()
    spark.sql("SELECT country_name, COUNT(*) AS n FROM agents WHERE latitude < 0 "
              "GROUP BY country_name HAVING COUNT(*) >= 10 ORDER BY n DESC LIMIT 5").show()
    spark.sql("SELECT a.country_name, c.continent, COUNT(*) AS n FROM agents a "
              "JOIN continents c ON a.country_name = c.country_name "
              "GROUP BY a.country_name, c.continent ORDER BY n DESC").show()
    spark.sql("SELECT country_name, CASE WHEN latitude < 0 THEN 'Sud' ELSE 'Nord' END AS hemisphere "
              "FROM agents LIMIT 3").show()
    print("SQL vs API France:", spark.sql("SELECT COUNT(*) AS n FROM agents WHERE country_name = 'France'").first()["n"],
          df.filter(df.country_name == "France").count())
    print("=== EXPLAIN ===", flush=True)
    df.filter(df.country_name == "France").explain()
finally:
    spark.stop()
