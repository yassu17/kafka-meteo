"""Exercice 12 : validation et enrichissement des profils -> .../seasonal_profile_enriched/{year}/profile.json

spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_profile_enriched.py
"""
import json

from pyspark.sql import SparkSession

import hdfs_io
from meteo_batch import CLE, annee_courante, lire_historique, profil_mensuel, valider_ville

spark = SparkSession.builder.appName("meteo_profile_enriched").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

annee = annee_courante()
par_ville = {}
for r in profil_mensuel(lire_historique(spark), enrichi=True).orderBy(*CLE, "month").collect():
    par_ville.setdefault((r["country"], r["city"]), []).append(r.asDict())

for (pays, ville), lignes in par_ville.items():
    annotees, rapport = valider_ville(lignes)
    annotees = [dict(l, year=annee) for l in annotees]
    dossier = hdfs_io.dossier_ville(pays, ville, "seasonal_profile_enriched", annee)
    hdfs_io.write_text(f"{dossier}/profile.json", "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in annotees))
    hdfs_io.write_text(f"{dossier}/validation.json", json.dumps(dict(rapport, city=ville, country=pays, year=annee), ensure_ascii=False) + "\n")
    etat = "OK" if rapport["valid"] else "PROBLÈMES"
    print(f"{ville} ({pays}) : {rapport['months_present']}/12 mois, {etat}")
    for p in rapport["issues"]:
        print("   -", p)
