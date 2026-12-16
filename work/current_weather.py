"""Exercices 3 et 6 : producteur météo (API Open-Meteo) vers le topic weather_stream.

Usage :
  python current_weather.py --lat 48.85 --lon 2.35          # exercice 3
  python current_weather.py Paris France                     # exercice 6 : géocodage ville + pays
  python current_weather.py Paris France --interval 0        # un seul envoi

L'API ne renouvelle ses valeurs que toutes les 15 minutes : interroger plus souvent
renvoie la même mesure (même event_time).
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

from meteo_lib import KAFKA, TOPIC_STREAM

URL_METEO = "https://api.open-meteo.com/v1/forecast"
URL_GEOCODAGE = "https://geocoding-api.open-meteo.com/v1/search"


def geocoder(ville, pays):
    """Renvoie (latitude, longitude, ville, pays) pour une ville et un pays (nom ou code ISO)."""
    r = requests.get(URL_GEOCODAGE, params={"name": ville, "count": 20, "language": "en", "format": "json"}, timeout=20)
    r.raise_for_status()
    resultats = r.json().get("results") or []
    voulu = pays.strip().lower()
    for x in resultats:
        if voulu in (x.get("country", "").lower(), x.get("country_code", "").lower()):
            return x["latitude"], x["longitude"], x["name"], x["country"]
    raise SystemExit(f"Ville introuvable : {ville} ({pays}). Résultats : "
                     f"{[(x['name'], x.get('country')) for x in resultats[:5]]}")


def lire_meteo(lat, lon):
    """Mesure courante ; le vent est demandé en m/s, l'heure en UTC."""
    r = requests.get(URL_METEO, params={"latitude": lat, "longitude": lon, "current_weather": "true",
                                        "wind_speed_unit": "ms", "timezone": "GMT"}, timeout=20)
    r.raise_for_status()
    return r.json()


def construire_message(reponse, ville, pays):
    c = reponse["current_weather"]
    heure = datetime.strptime(c["time"], "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
    return {"city": ville, "country": pays,
            "latitude": reponse["latitude"], "longitude": reponse["longitude"],
            "event_time": heure.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temperature": c["temperature"], "windspeed": c["windspeed"],
            "winddirection": c.get("winddirection"), "weathercode": c.get("weathercode")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("ville", nargs="?")
    p.add_argument("pays", nargs="?")
    p.add_argument("--lat", type=float)
    p.add_argument("--lon", type=float)
    p.add_argument("--interval", type=int, default=60, help="secondes entre deux envois (0 = un seul)")
    p.add_argument("--topic", default=TOPIC_STREAM)
    a = p.parse_args()

    if a.ville and a.pays:
        lat, lon, ville, pays = geocoder(a.ville, a.pays)
    elif a.lat is not None and a.lon is not None:
        lat, lon = a.lat, a.lon
        ville, pays = a.ville or f"{lat},{lon}", a.pays or "inconnu"
    else:
        sys.exit("Donner VILLE PAYS, ou --lat et --lon")

    producteur = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                               key_serializer=lambda k: k.encode("utf-8"))
    print(f"{ville} ({pays}) : lat={lat} lon={lon} -> {a.topic}")
    while True:
        try:
            message = construire_message(lire_meteo(lat, lon), ville, pays)
            producteur.send(a.topic, key=ville, value=message)
            producteur.flush()
            print("envoyé :", json.dumps(message, ensure_ascii=False), flush=True)
        except requests.RequestException as e:
            print("erreur API, nouvel essai au prochain tour :", e, file=sys.stderr, flush=True)
        if a.interval <= 0:
            break
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
