"""Exercice 7 : consommateur de weather_transformed -> HDFS /hdfs-data/{country}/{city}/alerts.json

Une ligne JSON par mesure (avec ses niveaux d'alerte) : l'exercice 8 a besoin de toutes les mesures pour
tracer les courbes. Avec --only-alerts, seules les mesures en level_1 ou level_2 sont écrites.

Usage : python hdfs_sink.py [--only-alerts] [--from-beginning]
"""
import argparse
import json
import time
from collections import defaultdict

import hdfs_io
from meteo_lib import KAFKA, TOPIC_TRANSFORMED


def chemin(msg):
    """/hdfs-data/{country}/{city}/alerts.json (les « / » du nom sont retirés)."""
    return hdfs_io.dossier_ville(msg.get("country"), msg.get("city"), "alerts.json")


def est_alerte(msg):
    return msg.get("wind_alert_level") != "level_0" or msg.get("heat_alert_level") != "level_0"


def ecrire(path, lignes):
    hdfs_io.append_text(path, "".join(json.dumps(m, ensure_ascii=False) + "\n" for m in lignes))


def sink(topic, group_id, chemin_fn, garder=lambda m: True, depuis_le_debut=False, flush=5):
    """Boucle générique : Kafka -> fichiers HDFS (réutilisée par hdfs_anomalies_sink.py)."""
    from kafka import KafkaConsumer
    consommateur = KafkaConsumer(topic, bootstrap_servers=KAFKA, group_id=group_id,
                                 auto_offset_reset="earliest" if depuis_le_debut else "latest",
                                 enable_auto_commit=False,
                                 value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    print("lecture de", topic, "-> HDFS (Ctrl+C pour arrêter)")
    tampon, dernier = defaultdict(list), time.time()
    try:
        while True:
            for _, messages in consommateur.poll(timeout_ms=1000).items():
                for m in messages:
                    if garder(m.value):
                        tampon[chemin_fn(m.value)].append(m.value)
            if tampon and time.time() - dernier >= flush:
                for path, lignes in tampon.items():
                    ecrire(path, lignes)
                    print(f"{len(lignes)} ligne(s) -> {path}", flush=True)
                consommateur.commit()     # offsets validés seulement après l'écriture
                tampon.clear()
                dernier = time.time()
    except KeyboardInterrupt:
        for path, lignes in tampon.items():
            ecrire(path, lignes)
        consommateur.commit()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--only-alerts", action="store_true")
    p.add_argument("--from-beginning", action="store_true")
    p.add_argument("--flush", type=float, default=5, help="secondes entre deux écritures HDFS")
    a = p.parse_args()
    sink(TOPIC_TRANSFORMED, "hdfs-sink", chemin, est_alerte if a.only_alerts else (lambda m: True),
         a.from_beginning, a.flush)


if __name__ == "__main__":
    main()
