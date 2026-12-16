"""Exercice 5 : agrégats sur fenêtre glissante (5 min, pas de 1 min) du topic weather_transformed.

spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark_aggregates.py [city|country]
"""
import sys

from pyspark.sql import SparkSession

from meteo_lib import TOPIC_TRANSFORMED, aggregate, lire_kafka, parse_transformed

par = sys.argv[1] if len(sys.argv) > 1 else "city"
spark = SparkSession.builder.appName("meteo_aggregates").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

agregats = aggregate(parse_transformed(lire_kafka(spark, TOPIC_TRANSFORMED)), par=par)
requete = (agregats.writeStream.outputMode("update").format("console")
           .option("truncate", "false").option("numRows", 50).start())
requete.awaitTermination()
