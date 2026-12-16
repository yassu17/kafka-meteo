"""Exercice 1.2 : envoie un message statique dans weather_stream."""
import json

from kafka import KafkaProducer

from meteo_lib import KAFKA, TOPIC_STREAM

producteur = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
producteur.send(TOPIC_STREAM, {"msg": "Hello Kafka"})
producteur.flush()
print("message envoyé dans", TOPIC_STREAM)
