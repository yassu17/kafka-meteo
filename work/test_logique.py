"""Tests locaux (sans Kafka ni HDFS) : python test_logique.py"""
import json, sys, types
from unittest import mock

# les modules Kafka / HDFS ne sont pas nécessaires pour tester la logique
for nom in ("kafka", "kafka.admin", "kafka.errors", "hdfs"):
    sys.modules.setdefault(nom, mock.MagicMock())

from pyspark.sql import SparkSession, functions as F
import meteo_lib as L
import current_weather as cw
import hdfs_sink as hs

spark = SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def brut(*msgs):
    return spark.createDataFrame([(json.dumps(m).encode(),) for m in msgs], ["value"])

def mesure(t, v, heure="2026-12-15T12:00:00Z", ville="Paris"):
    return {"city": ville, "country": "France", "latitude": 48.85, "longitude": 2.35,
            "event_time": heure, "temperature": t, "windspeed": v, "winddirection": 90.0, "weathercode": 3}

# --- niveaux d'alerte, bornes comprises
cas = [(9.9, 24.9, "level_0", "level_0"), (10, 25, "level_1", "level_1"), (20, 35, "level_1", "level_1"),
       (20.1, 35.1, "level_2", "level_2"), (0, -5, "level_0", "level_0")]
res = L.transform(brut(*[mesure(t, v) for v, t, _, _ in cas])).collect()
attendu = {(t, v): (w, h) for v, t, w, h in cas}
for r in res:
    assert (r.wind_alert_level, r.heat_alert_level) == attendu[(r.temperature, r.windspeed)], r
print("niveaux d'alerte OK :", len(res), "cas")

# --- message qui n'est pas une mesure : écarté
assert L.transform(brut({"msg": "Hello Kafka"}, mesure(12, 3))).count() == 1
print("message 'Hello Kafka' écarté OK")

# --- event_time en timestamp
r = L.transform(brut(mesure(12, 3))).first()
assert str(r.event_time) == "2026-12-15 12:00:00", r.event_time
print("event_time OK :", r.event_time)

# --- agrégats sur fenêtre glissante (5 min, pas 1 min) : une mesure tombe dans 5 fenêtres
msgs = [mesure(10, 3, "2026-12-15T12:00:00Z"), mesure(30, 12, "2026-12-15T12:02:00Z"), mesure(40, 25, "2026-12-15T12:03:00Z")]
agg = L.aggregate(L.transform(brut(*msgs)))
f = agg.filter(F.col("window.start") == "2026-12-15 12:00:00").first()
assert (f.nb_mesures, f.alertes_vent, f.alertes_chaleur, f.alertes_total) == (3, 2, 2, 4), f
assert (f.temp_moyenne, f.temp_min, f.temp_max) == (26.67, 10.0, 40.0), f
print("agrégats OK :", f.asDict(), "| fenêtres :", agg.count())

# --- producteur : construction du message et géocodage (réponses simulées)
rep = {"latitude": 48.86, "longitude": 2.35, "current_weather": {"time": "2026-12-15T12:00", "temperature": 7.4,
       "windspeed": 5.1, "winddirection": 200, "weathercode": 3}}
m = cw.construire_message(rep, "Paris", "France")
assert m["event_time"] == "2026-12-15T12:00:00Z" and m["city"] == "Paris" and m["windspeed"] == 5.1
fake = mock.Mock(); fake.raise_for_status = lambda: None
fake.json.return_value = {"results": [{"name": "Paris", "country": "United States", "country_code": "US", "latitude": 33.6, "longitude": -95.5},
                                       {"name": "Paris", "country": "France", "country_code": "FR", "latitude": 48.85, "longitude": 2.35}]}
with mock.patch.object(cw.requests, "get", return_value=fake):
    assert cw.geocoder("Paris", "France") == (48.85, 2.35, "Paris", "France")
    assert cw.geocoder("paris", "fr")[3] == "France"
    try: cw.geocoder("Paris", "Japon"); raise AssertionError
    except SystemExit: pass
print("producteur OK (message + géocodage)")

# --- chemins HDFS et filtre d'alertes
assert hs.chemin({"country": "France", "city": "Paris"}) == "/hdfs-data/France/Paris/alerts.json"
assert hs.chemin({"country": "A/B", "city": None}) == "/hdfs-data/A-B/None/alerts.json"
assert hs.est_alerte({"wind_alert_level": "level_0", "heat_alert_level": "level_1"})
assert not hs.est_alerte({"wind_alert_level": "level_0", "heat_alert_level": "level_0"})
print("chemins HDFS OK")
print("TOUS LES TESTS PASSENT")
