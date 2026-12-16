"""Exercice 2 : affiche en temps réel les messages d'un topic.

Usage : python consumer.py weather_stream [--from-beginning]
"""
import argparse
import json

from kafka import KafkaConsumer

from meteo_lib import KAFKA

p = argparse.ArgumentParser()
p.add_argument("topic")
p.add_argument("--from-beginning", action="store_true", help="relire depuis le premier message")
args = p.parse_args()

consommateur = KafkaConsumer(args.topic, bootstrap_servers=KAFKA,
                             auto_offset_reset="earliest" if args.from_beginning else "latest")
print(f"écoute de {args.topic} (Ctrl+C pour arrêter)")
try:
    for m in consommateur:
        try:
            contenu = json.dumps(json.loads(m.value), ensure_ascii=False)
        except ValueError:
            contenu = m.value.decode("utf-8", "replace")
        print(f"[partition {m.partition} offset {m.offset}] {contenu}", flush=True)
except KeyboardInterrupt:
    pass
