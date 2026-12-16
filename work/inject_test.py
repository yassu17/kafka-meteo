"""Exercice 13 : injecte 3 mesures SIMULÉES (test) dans weather_stream pour déclencher des anomalies.

Il n'y a pas d'anomalie réelle à Paris aujourd'hui ; ce script sert uniquement à démontrer le pipeline.
Usage : python inject_test.py [Paris France]
"""
import datetime
import json
import sys

from kafka import KafkaProducer

from meteo_lib import KAFKA, TOPIC_STREAM

ville, pays = (sys.argv[1], sys.argv[2]) if len(sys.argv) >= 3 else ("Paris", "France")
p = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode())
maintenant = datetime.datetime.now(datetime.timezone.utc).replace(second=0, microsecond=0)
for i, (temp, vent) in enumerate([(22.0, 26.0), (23.5, 27.0), (24.0, 25.0)]):   # très chaud + vent violent pour un mois de décembre
    t = (maintenant + datetime.timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    m = {"city": ville, "country": pays, "latitude": 48.85, "longitude": 2.35, "event_time": t,
         "temperature": temp, "windspeed": vent, "winddirection": 200, "weathercode": 3, "simulated": True}
    p.send(TOPIC_STREAM, m); print("injecté (test) :", m)
p.flush()