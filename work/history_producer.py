"""Exercice 9 : séries historiques (API archive Open-Meteo) -> topic Kafka weather_history_raw.

Usage : python history_producer.py Paris France [--years 10]

Un message par jour. Un nom de topic Kafka ne peut pas contenir « / » : la ville et le pays sont donc dans
le message, et c'est history_to_hdfs.py qui les range dans /hdfs-data/{country}/{city}/weather_history_raw/.
"""
import argparse
import json
import sys
from datetime import date, timedelta

import requests
from kafka import KafkaProducer

from current_weather import geocoder
from meteo_lib import KAFKA, TOPIC_HISTORY

URL_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = "temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_speed_10m_max,wind_gusts_10m_max,precipitation_sum,weather_code"


def lire_archive(lat, lon, debut, fin):
    r = requests.get(URL_ARCHIVE, params={"latitude": lat, "longitude": lon, "start_date": debut, "end_date": fin,
                                          "daily": VARIABLES, "wind_speed_unit": "ms", "timezone": "GMT"}, timeout=120)
    r.raise_for_status()
    return r.json()


def construire_messages(rep, ville, pays):
    d = rep["daily"]
    for i, jour in enumerate(d["time"]):
        yield {"city": ville, "country": pays, "latitude": rep["latitude"], "longitude": rep["longitude"],
               "date": jour, "temp_max": d["temperature_2m_max"][i], "temp_min": d["temperature_2m_min"][i],
               "temp_mean": d["temperature_2m_mean"][i], "wind_max": d["wind_speed_10m_max"][i],
               "gust_max": d["wind_gusts_10m_max"][i], "precip": d["precipitation_sum"][i],
               "weathercode": d["weather_code"][i]}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("ville"); p.add_argument("pays")
    p.add_argument("--years", type=int, default=10)
    a = p.parse_args()
    lat, lon, ville, pays = geocoder(a.ville, a.pays)
    fin = date.today() - timedelta(days=7)            # l'archive a quelques jours de retard
    debut = fin.replace(year=fin.year - a.years) + timedelta(days=1)
    print(f"{ville} ({pays}) : {debut} -> {fin}")
    try:
        rep = lire_archive(lat, lon, debut.isoformat(), fin.isoformat())
    except requests.RequestException as e:
        sys.exit(f"API archive indisponible : {e}")
    producteur = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                               key_serializer=lambda k: k.encode("utf-8"))
    n = 0
    for m in construire_messages(rep, ville, pays):
        producteur.send(TOPIC_HISTORY, key=ville, value=m)
        n += 1
    producteur.flush()
    print(n, "jours envoyés dans", TOPIC_HISTORY)


if __name__ == "__main__":
    main()
