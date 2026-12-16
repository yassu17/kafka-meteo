"""Exercice 8 : visualisations à partir des logs HDFS (/hdfs-data/*/*/alerts.json).

Usage : python viz_hdfs.py      -> images PNG dans work/figures/
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession

import hdfs_io
from meteo_lib import SCHEMA_TRANSFORMED

FIGURES = os.environ.get("FIGURES_DIR", "/home/jovyan/work/figures")

# Codes météo WMO (Open-Meteo)
CODES = {0: "Ciel dégagé", 1: "Plutôt dégagé", 2: "Partiellement nuageux", 3: "Couvert", 45: "Brouillard",
         48: "Brouillard givrant", 51: "Bruine faible", 53: "Bruine", 55: "Bruine forte", 56: "Bruine verglaçante",
         57: "Bruine verglaçante forte", 61: "Pluie faible", 63: "Pluie", 65: "Pluie forte",
         66: "Pluie verglaçante", 67: "Pluie verglaçante forte", 71: "Neige faible", 73: "Neige", 75: "Neige forte",
         77: "Grains de neige", 80: "Averses faibles", 81: "Averses", 82: "Averses violentes",
         85: "Averses de neige", 86: "Averses de neige fortes", 95: "Orage", 96: "Orage et grêle",
         99: "Orage et forte grêle"}


def charger(spark):
    df = spark.read.schema(SCHEMA_TRANSFORMED).json(f"{hdfs_io.SPARK_URI}/hdfs-data/*/*/alerts.json")
    return df.dropna(subset=["event_time"]).dropDuplicates(["country", "city", "event_time"]).toPandas()


def courbe(pdf, colonne, titre, unite, fichier):
    fig, ax = plt.subplots(figsize=(11, 4.5))
    for (pays, ville), g in pdf.groupby(["country", "city"]):
        g = g.sort_values("event_time")
        ax.plot(g["event_time"], g[colonne], marker="o", markersize=3, label=f"{ville} ({pays})")
    ax.set_title(titre); ax.set_ylabel(unite); ax.legend(); ax.grid(alpha=.3)
    fig.autofmt_xdate(); fig.tight_layout(); fig.savefig(f"{FIGURES}/{fichier}", dpi=110); plt.close(fig)


def alertes_par_niveau(pdf, fichier):
    niveaux = ["level_0", "level_1", "level_2"]
    comptes = {t: pdf[col].value_counts().reindex(niveaux, fill_value=0)
               for t, col in (("Vent", "wind_alert_level"), ("Chaleur", "heat_alert_level"))}
    fig, ax = plt.subplots(figsize=(8, 4.5))
    largeur = 0.38
    for i, (nom, c) in enumerate(comptes.items()):
        barres = ax.bar([x + i * largeur for x in range(3)], c.values, largeur, label=nom)
        ax.bar_label(barres)
    ax.set_xticks([x + largeur / 2 for x in range(3)]); ax.set_xticklabels(niveaux)
    ax.set_title("Nombre d'alertes vent et chaleur par niveau"); ax.set_ylabel("mesures"); ax.legend()
    fig.tight_layout(); fig.savefig(f"{FIGURES}/alertes_par_niveau.png", dpi=110); plt.close(fig)
    return comptes


def code_frequent(pdf, fichier):
    """Code météo le plus fréquent par pays (en cas d'égalité : le plus petit code)."""
    res = []
    for pays, g in pdf.groupby("country"):
        c = g["weathercode"].value_counts().sort_index()
        code = int(c.sort_values(ascending=False, kind="stable").index[0])
        res.append((pays, code, int(c.loc[code])))
    fig, ax = plt.subplots(figsize=(9, 0.8 * len(res) + 2))
    etiquettes = [f"{p}\n{CODES.get(c, 'code ' + str(c))} (code {c})" for p, c, _ in res]
    ax.barh(etiquettes, [n for _, _, n in res])
    ax.set_title("Code météo le plus fréquent par pays"); ax.set_xlabel("mesures")
    fig.tight_layout(); fig.savefig(f"{FIGURES}/code_meteo_par_pays.png", dpi=110); plt.close(fig)
    return res


def main():
    os.makedirs(FIGURES, exist_ok=True)
    spark = SparkSession.builder.master("local[1]").appName("meteo_viz").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    pdf = charger(spark)
    print(len(pdf), "mesures lues dans HDFS")
    if pdf.empty:
        raise SystemExit("Aucune donnée dans /hdfs-data/*/*/alerts.json : lancer hdfs_sink.py d'abord.")
    courbe(pdf, "temperature", "Évolution de la température", "°C", "temperature.png")
    courbe(pdf, "windspeed", "Évolution de la vitesse du vent", "m/s", "vent.png")
    print(alertes_par_niveau(pdf, "alertes_par_niveau.png"))
    print(code_frequent(pdf, "code_meteo_par_pays.png"))
    print("images écrites dans", FIGURES)


if __name__ == "__main__":
    main()
