"""Fonctions communes : configuration Kafka, schémas, transformation Spark (exercices 4 et 5)."""
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

# Depuis les conteneurs : kafka:9092. Depuis le PC : localhost:9094 (variable d'environnement).
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_STREAM = "weather_stream"
TOPIC_TRANSFORMED = "weather_transformed"
TOPIC_HISTORY = "weather_history_raw"
TOPIC_RECORDS = "weather_records"
TOPIC_ANOMALIES = "weather_anomalies"
CHECKPOINTS = "/home/jovyan/work/checkpoints"

# Message produit par current_weather.py (exercices 3 et 6)
SCHEMA_STREAM = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("event_time", T.StringType()),      # ISO 8601, UTC : 2026-12-15T12:00:00Z
    T.StructField("temperature", T.DoubleType()),     # °C
    T.StructField("windspeed", T.DoubleType()),       # m/s (demandé à l'API)
    T.StructField("winddirection", T.DoubleType()),
    T.StructField("weathercode", T.IntegerType()),
])

# Message du topic weather_transformed
SCHEMA_TRANSFORMED = T.StructType([
    T.StructField("event_time", T.TimestampType()),
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("winddirection", T.DoubleType()),
    T.StructField("weathercode", T.IntegerType()),
    T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType()),
])


def wind_level(col):
    """< 10 m/s : level_0 ; 10 à 20 : level_1 ; > 20 : level_2."""
    return (F.when(col > 20, "level_2").when(col >= 10, "level_1").otherwise("level_0"))


def heat_level(col):
    """< 25 °C : level_0 ; 25 à 35 : level_1 ; > 35 : level_2."""
    return (F.when(col > 35, "level_2").when(col >= 25, "level_1").otherwise("level_0"))


def transform(raw):
    """raw : DataFrame Kafka (colonne `value` binaire) -> messages météo enrichis.

    Les messages qui ne sont pas des mesures (ex. {"msg": "Hello Kafka"} de l'exercice 1)
    sont écartés : leurs champs sont null après from_json.
    """
    mesures = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA_STREAM).alias("m"))
               .select("m.*")
               .filter(F.col("event_time").isNotNull() & F.col("temperature").isNotNull()
                       & F.col("windspeed").isNotNull()))
    return (mesures
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withColumn("temperature", F.round("temperature", 1))
            .withColumn("windspeed", F.round("windspeed", 1))
            .withColumn("wind_alert_level", wind_level(F.col("windspeed")))
            .withColumn("heat_alert_level", heat_level(F.col("temperature")))
            .select(*[f.name for f in SCHEMA_TRANSFORMED.fields]))


def parse_transformed(raw):
    """raw : DataFrame Kafka du topic weather_transformed -> colonnes typées."""
    return (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA_TRANSFORMED).alias("m"))
            .select("m.*")
            .filter(F.col("event_time").isNotNull()))


def aggregate(df, fenetre="5 minutes", pas="1 minute", watermark="10 minutes", par="city"):
    """Exercice 5 : agrégats sur fenêtre glissante.

    par="city"    : une ligne par (fenêtre, pays, ville)
    par="country" : une ligne par (fenêtre, pays)
    """
    def alerte(col):
        return (F.col(col) != "level_0").cast("int")   # level_1 ou level_2

    cles = ["country", "city"] if par == "city" else ["country"]
    return (df.withWatermark("event_time", watermark)
            .groupBy(F.window("event_time", fenetre, pas), *cles)
            .agg(F.count("*").alias("nb_mesures"),
                 F.sum(alerte("wind_alert_level")).alias("alertes_vent"),
                 F.sum(alerte("heat_alert_level")).alias("alertes_chaleur"),
                 F.sum(alerte("wind_alert_level") + alerte("heat_alert_level")).alias("alertes_total"),
                 F.round(F.avg("temperature"), 2).alias("temp_moyenne"),
                 F.min("temperature").alias("temp_min"),
                 F.max("temperature").alias("temp_max")))


def lire_kafka(spark, topic, depuis_le_debut=True):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest" if depuis_le_debut else "latest")
            .option("failOnDataLoss", "false")
            .load())
