"""Exercice 13 : weather_transformed (streaming) x profils HDFS -> topic weather_anomalies.

spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_anomalies.py
Lancer ensuite : python hdfs_anomalies_sink.py   (écriture dans HDFS)
"""
from pyspark.sql import SparkSession, functions as F

from meteo_anomalies import anomalies_frequence, anomalies_ponctuelles, charger_profils, rapprocher
from meteo_lib import CHECKPOINTS, KAFKA, TOPIC_ANOMALIES, TOPIC_TRANSFORMED, lire_kafka, parse_transformed

spark = SparkSession.builder.appName("meteo_anomalies").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

profils = charger_profils(spark).cache()
print("profils chargés :", profils.count(), "lignes (ville, mois)")
joint = rapprocher(parse_transformed(lire_kafka(spark, TOPIC_TRANSFORMED)), profils)


def vers_kafka(df, nom, mode):
    sortie = df.select(F.col("city").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
    return (sortie.writeStream.format("kafka").outputMode(mode)
            .option("kafka.bootstrap.servers", KAFKA).option("topic", TOPIC_ANOMALIES)
            .option("checkpointLocation", f"{CHECKPOINTS}/{nom}").start())


vers_kafka(anomalies_ponctuelles(joint), "anomalies_ponctuelles", "append")
vers_kafka(anomalies_frequence(joint), "anomalies_frequence", "update")
spark.streams.awaitAnyTermination()
