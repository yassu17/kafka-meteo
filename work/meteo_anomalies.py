"""Exercice 13 : détection d'anomalies, temps réel (weather_transformed) contre profils historiques (HDFS)."""
from pyspark.sql import functions as F
from pyspark.sql import types as T

import hdfs_io
from meteo_lib import heat_level, wind_level

SEUIL_TEMP = 5.0          # °C d'écart avec la température moyenne du mois
SEUIL_VENT_STD = 2.0      # écarts-types au-dessus du vent moyen du mois
SEUIL_FREQUENCE = 0.4     # écart de fréquence d'alertes (0 à 1) sur la fenêtre
MIN_MESURES = 3           # mesures minimales dans la fenêtre pour juger la fréquence

SCHEMA_PROFIL = T.StructType([
    T.StructField("country", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("year", T.IntegerType()), T.StructField("month", T.IntegerType()),
    T.StructField("temp_mean", T.DoubleType()), T.StructField("wind_mean", T.DoubleType()),
    T.StructField("wind_std", T.DoubleType()), T.StructField("alert_probability", T.DoubleType()),
    T.StructField("valid", T.BooleanType()),
])
SORTIE = ["event_time", "city", "country", "variable", "observed_value", "expected_value", "anomaly_type", "is_anomaly"]


def charger_profils(spark):
    """Profils enrichis valides de l'année la plus récente."""
    df = spark.read.schema(SCHEMA_PROFIL).json(f"{hdfs_io.SPARK_URI}/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json")
    df = df.filter(F.col("valid") & F.col("month").isNotNull())
    derniere = df.agg(F.max("year")).first()[0]
    return df.filter(F.col("year") == derniere).drop("year", "valid")


def rapprocher(mesures, profils):
    """Clé = {country, city, month}."""
    return mesures.withColumn("month", F.month("event_time")).join(F.broadcast(profils), ["country", "city", "month"])


def anomalies_ponctuelles(j):
    """Température et vent de chaque mesure comparés au profil du mois."""
    ecart = F.col("temperature") - F.col("temp_mean")
    type_temp = (F.when(ecart > SEUIL_TEMP, F.when(F.col("temperature") >= 25, "heat_wave").otherwise("warm_anomaly"))
                 .when(ecart < -SEUIL_TEMP, F.when(F.col("temperature") <= 0, "cold_snap").otherwise("cold_anomaly")))
    temp = j.select("event_time", "city", "country", F.lit("temperature").alias("variable"),
                    F.col("temperature").alias("observed_value"), F.col("temp_mean").alias("expected_value"),
                    type_temp.alias("anomaly_type"))
    type_vent = F.when(F.col("windspeed") > F.col("wind_mean") + SEUIL_VENT_STD * F.col("wind_std"), "strong_wind")
    vent = j.select("event_time", "city", "country", F.lit("windspeed").alias("variable"),
                    F.col("windspeed").alias("observed_value"), F.col("wind_mean").alias("expected_value"),
                    type_vent.alias("anomaly_type"))
    return (temp.unionByName(vent)
            .withColumn("is_anomaly", F.col("anomaly_type").isNotNull())
            .filter("is_anomaly").select(*SORTIE))


def anomalies_frequence(j, fenetre="1 hour"):
    """Part de mesures en alerte dans la fenêtre comparée à la probabilité historique d'alerte."""
    alerte = ((F.col("wind_alert_level") != "level_0") | (F.col("heat_alert_level") != "level_0")).cast("int")
    agg = (j.withColumn("alerte", alerte).withWatermark("event_time", "2 hours")
           .groupBy(F.window("event_time", fenetre), "country", "city")
           .agg(F.count("*").alias("n"), F.avg("alerte").alias("observe"),
                F.first("alert_probability").alias("attendu")))
    ecart = F.col("observe") - F.col("attendu")
    return (agg.filter((F.col("n") >= MIN_MESURES) & (F.abs(ecart) > SEUIL_FREQUENCE))
            .select(F.col("window.start").alias("event_time"), "city", "country",
                    F.lit("alert_frequency").alias("variable"), F.round("observe", 3).alias("observed_value"),
                    F.round("attendu", 3).alias("expected_value"),
                    F.when(ecart > 0, "alert_excess").otherwise("alert_deficit").alias("anomaly_type"),
                    F.lit(True).alias("is_anomaly")))
