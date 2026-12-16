"""Exercice 1.1 : crée les topics. Usage : python create_topics.py [topic ...]"""
import sys

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from meteo_lib import KAFKA, TOPIC_ANOMALIES, TOPIC_HISTORY, TOPIC_RECORDS, TOPIC_STREAM, TOPIC_TRANSFORMED

topics = sys.argv[1:] or [TOPIC_STREAM, TOPIC_TRANSFORMED, TOPIC_HISTORY, TOPIC_RECORDS, TOPIC_ANOMALIES]
admin = KafkaAdminClient(bootstrap_servers=KAFKA)
for nom in topics:
    try:
        admin.create_topics([NewTopic(name=nom, num_partitions=1, replication_factor=1)])
        print(f"topic créé : {nom}")
    except TopicAlreadyExistsError:
        print(f"topic déjà présent : {nom}")
print("topics :", sorted(admin.list_topics()))
