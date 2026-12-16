"""Exercice 9 : weather_history_raw -> /hdfs-data/{country}/{city}/weather_history_raw/history.json

Relit tout le topic et s'arrête quand il est épuisé. Le fichier est réécrit en entier, trié par date et
sans doublon : on peut relancer producteur et consommateur sans dupliquer les jours.

Usage : python history_to_hdfs.py
"""
import json
from collections import defaultdict

from kafka import KafkaConsumer

import hdfs_io
from meteo_lib import KAFKA, TOPIC_HISTORY


def chemin(msg):
    return hdfs_io.dossier_ville(msg["country"], msg["city"], "weather_history_raw", "history.json")


def regrouper(messages):
    """messages -> {chemin: [messages triés par date, un par jour]}"""
    par_chemin = defaultdict(dict)
    for m in messages:
        par_chemin[chemin(m)][m["date"]] = m
    return {c: [jours[d] for d in sorted(jours)] for c, jours in par_chemin.items()}


def main():
    consommateur = KafkaConsumer(TOPIC_HISTORY, bootstrap_servers=KAFKA, auto_offset_reset="earliest",
                                 consumer_timeout_ms=15000,       # fin de lecture : 15 s sans message
                                 value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    messages = [m.value for m in consommateur]
    print(len(messages), "messages lus")
    for path, jours in regrouper(messages).items():
        hdfs_io.write_text(path, "".join(json.dumps(j, ensure_ascii=False) + "\n" for j in jours))
        print(f"{len(jours)} jours -> {path}")


if __name__ == "__main__":
    main()
