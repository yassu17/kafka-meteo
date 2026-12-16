"""Exercice 10 : records climatiques par ville (HDFS) -> topic Kafka weather_records (+ HDFS records.json).

spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_records.py
"""
from pyspark.sql import SparkSession, functions as F

import hdfs_io
from meteo_batch import lire_historique, records
from meteo_lib import KAFKA, TOPIC_RECORDS

spark = SparkSession.builder.appName("meteo_records").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

res = records(lire_historique(spark)).cache()
res.show(truncate=False)

(res.select(F.col("city").alias("key"), F.to_json(F.struct(*res.columns)).alias("value"))
    .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", TOPIC_RECORDS).save())

for r in res.toJSON().collect():          # une ligne JSON par ville, rangée sous /hdfs-data/{country}/{city}/
    import json
    d = json.loads(r)
    hdfs_io.write_text(hdfs_io.dossier_ville(d["country"], d["city"], "weather_records", "records.json"), r + "\n")
print("records publiés dans", TOPIC_RECORDS, "et écrits dans HDFS")
