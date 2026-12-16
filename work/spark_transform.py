"""Exercice 4 : weather_stream -> weather_transformed (niveaux d'alerte vent et chaleur).

spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark_transform.py
"""
from pyspark.sql import SparkSession, functions as F

from meteo_lib import CHECKPOINTS, KAFKA, TOPIC_STREAM, TOPIC_TRANSFORMED, lire_kafka, transform

spark = SparkSession.builder.appName("meteo_transform").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

mesures = transform(lire_kafka(spark, TOPIC_STREAM))
sortie = mesures.select(F.col("city").alias("key"), F.to_json(F.struct(*mesures.columns)).alias("value"))

requete = (sortie.writeStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("topic", TOPIC_TRANSFORMED)
           .option("checkpointLocation", f"{CHECKPOINTS}/transform")
           .start())
requete.awaitTermination()
