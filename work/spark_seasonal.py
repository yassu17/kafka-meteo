"""Exercice 11 : profil saisonnier par ville -> /hdfs-data/{country}/{city}/seasonal_profile/profile.json

spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_seasonal.py
"""
from pyspark.sql import SparkSession

from meteo_batch import CLE, ecrire_profils, lire_historique, profil_mensuel

spark = SparkSession.builder.appName("meteo_seasonal").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

profil = profil_mensuel(lire_historique(spark)).orderBy(*CLE, "month")
profil.show(40, truncate=False)

par_ville = {}
for r in profil.collect():       # 12 lignes par ville : on peut les ramener sur le driver
    par_ville.setdefault((r["country"], r["city"]), []).append(r.asDict())
for chemin in ecrire_profils(par_ville, lambda annee: ["seasonal_profile"], "profile.json"):
    print("écrit :", chemin)
