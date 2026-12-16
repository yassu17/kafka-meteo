"""Exercices 9 à 12 : séries historiques, records, profils saisonniers (logique Spark, testable sans cluster)."""
import datetime

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

import hdfs_io
from meteo_lib import heat_level, wind_level

# Un message par jour et par ville (topic weather_history_raw)
SCHEMA_HISTORY = T.StructType([
    T.StructField("city", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
    T.StructField("date", T.StringType()),
    T.StructField("temp_max", T.DoubleType()), T.StructField("temp_min", T.DoubleType()),
    T.StructField("temp_mean", T.DoubleType()),
    T.StructField("wind_max", T.DoubleType()),     # vent max du jour (m/s)
    T.StructField("gust_max", T.DoubleType()),     # rafale max du jour (m/s)
    T.StructField("precip", T.DoubleType()),       # précipitations du jour (mm)
    T.StructField("weathercode", T.IntegerType()),
])
CLE = ["country", "city"]
TEMP_BORNES, VENT_BORNES = (-50.0, 60.0), (0.0, 60.0)


def lire_historique(spark):
    df = spark.read.schema(SCHEMA_HISTORY).json(f"{hdfs_io.SPARK_URI}/hdfs-data/*/*/weather_history_raw/history.json")
    return df.withColumn("date", F.to_date("date")).filter(F.col("date").isNotNull())


# --- Exercice 10 : records ---------------------------------------------------------------------------------
def records(h):
    """Une ligne par ville : jour le plus chaud / froid, rafale max, période pluvieuse de 7 jours."""
    base = h.groupBy(*CLE).agg(
        F.max_by("date", "temp_max").alias("jour_plus_chaud"), F.max("temp_max").alias("temp_max_record"),
        F.min_by("date", "temp_min").alias("jour_plus_froid"), F.min("temp_min").alias("temp_min_record"),
        F.max_by("date", "gust_max").alias("jour_rafale_max"), F.max("gust_max").alias("rafale_max"))
    # période pluvieuse = 7 jours consécutifs ; on ne garde que les fenêtres complètes
    sept_jours = Window.partitionBy(*CLE).orderBy("date").rowsBetween(-6, 0)
    pluie = (h.withColumn("pluie_7j", F.sum("precip").over(sept_jours))
             .withColumn("nb_jours", F.count(F.lit(1)).over(sept_jours))
             .filter(F.col("nb_jours") == 7)
             .groupBy(*CLE)
             .agg(F.max_by("date", "pluie_7j").alias("fin_periode_pluvieuse"), F.max("pluie_7j").alias("pluie_7j_mm")))
    return (base.join(pluie, CLE, "left")
            .withColumn("debut_periode_pluvieuse", F.date_sub("fin_periode_pluvieuse", 6))
            .withColumn("pluie_7j_mm", F.round("pluie_7j_mm", 1)))


# --- Exercices 11 et 12 : profils saisonniers -------------------------------------------------------------
def profil_mensuel(h, enrichi=False):
    """Profil par (pays, ville, mois). Vent = vent maximal du jour ; alerte = niveau >= 1 (mêmes seuils que
    l'exercice 4 : chaleur sur la température maximale du jour, vent sur le vent maximal du jour)."""
    j = (h.withColumn("month", F.month("date"))
         .withColumn("alerte_vent", (wind_level(F.col("wind_max")) != "level_0").cast("int"))
         .withColumn("alerte_chaleur", (heat_level(F.col("temp_max")) != "level_0").cast("int"))
         .withColumn("alerte", F.greatest("alerte_vent", "alerte_chaleur")))
    aggs = [F.count("*").alias("nb_jours"),
            F.avg("temp_mean").alias("temp_mean"), F.avg("wind_max").alias("wind_mean"),
            F.avg("alerte").alias("alert_probability"),
            F.avg("alerte_vent").alias("wind_alert_probability"),
            F.avg("alerte_chaleur").alias("heat_alert_probability")]
    if enrichi:
        aggs += [F.stddev("temp_mean").alias("temp_std"), F.stddev("wind_max").alias("wind_std"),
                 F.min("temp_min").alias("temp_min_obs"), F.max("temp_max").alias("temp_max_obs"),
                 F.min("wind_max").alias("wind_min_obs"), F.max("wind_max").alias("wind_max_obs"),
                 F.percentile_approx("temp_mean", 0.5).alias("temp_median"),
                 F.percentile_approx("temp_mean", 0.25).alias("temp_q25"),
                 F.percentile_approx("temp_mean", 0.75).alias("temp_q75"),
                 F.percentile_approx("wind_max", 0.5).alias("wind_median"),
                 F.percentile_approx("wind_max", 0.25).alias("wind_q25"),
                 F.percentile_approx("wind_max", 0.75).alias("wind_q75")]
    res = j.groupBy(*CLE, "month").agg(*aggs)
    for c in res.columns:
        if c not in CLE + ["month", "nb_jours"]:
            res = res.withColumn(c, F.round(c, 3))
    return res


def valider_ville(lignes):
    """lignes : profil d'une ville (liste de dict, un par mois). Renvoie (lignes annotées, rapport)."""
    problemes, annotees = [], []
    manquants = sorted(set(range(1, 13)) - {r["month"] for r in lignes})
    if manquants:
        problemes.append(f"mois absents : {manquants}")
    for r in sorted(lignes, key=lambda x: x["month"]):
        p = []
        for champ in ("temp_mean", "wind_mean"):
            if r.get(champ) is None:
                p.append(f"{champ} manquant")
        for champ in ("temp_mean", "temp_min_obs", "temp_max_obs"):
            v = r.get(champ)
            if v is not None and not TEMP_BORNES[0] <= v <= TEMP_BORNES[1]:
                p.append(f"{champ}={v} hors [{TEMP_BORNES[0]:.0f}, {TEMP_BORNES[1]:.0f}] °C")
        for champ in ("wind_mean", "wind_min_obs", "wind_max_obs"):
            v = r.get(champ)
            if v is not None and not VENT_BORNES[0] <= v <= VENT_BORNES[1]:
                p.append(f"{champ}={v} hors [0, 60] m/s")
        r = dict(r, valid=not p, issues="; ".join(p))
        problemes += [f"mois {r['month']} : {x}" for x in p]
        annotees.append(r)
    rapport = {"months_present": len(lignes), "complete": not manquants,
               "valid": not problemes, "issues": problemes}
    return annotees, rapport


def ecrire_profils(lignes_par_ville, sous_dossier, nom_fichier, annee=None):
    """Écrit un fichier JSON lines par ville. Renvoie la liste des chemins écrits."""
    import json
    chemins = []
    for (pays, ville), lignes in lignes_par_ville.items():
        chemin = hdfs_io.dossier_ville(pays, ville, *sous_dossier(annee), nom_fichier)
        hdfs_io.write_text(chemin, "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes))
        chemins.append(chemin)
    return chemins


def annee_courante():
    return datetime.date.today().year
