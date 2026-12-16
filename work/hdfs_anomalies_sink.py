"""Exercice 13 : weather_anomalies -> /hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json

Usage : python hdfs_anomalies_sink.py [--from-beginning]
"""
import argparse

import hdfs_io
from hdfs_sink import sink


def chemin(msg):
    date = str(msg.get("event_time", ""))      # 2026-12-15T16:45:00.000Z
    annee, mois = (date[0:4] or "0000"), (date[5:7] or "00")
    return hdfs_io.dossier_ville(msg.get("country"), msg.get("city"), "anomalies", annee, mois, "anomalies.json")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--from-beginning", action="store_true")
    a = p.parse_args()
    sink("weather_anomalies", "hdfs-anomalies-sink", chemin, depuis_le_debut=a.from_beginning)
