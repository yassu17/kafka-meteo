# Exercices 8 à 13 : mode d'emploi

Même méthode que pour les exercices 1 à 7 : terminal Jupyter, `cd ~/work`.
Prérequis : avoir des mesures dans HDFS (`current_weather.py` + `spark_transform.py` + `hdfs_sink.py`).

| Ex. | Commande |
|---|---|
| (topics) | `python create_topics.py` |
| 8 | `python viz_hdfs.py` -> images dans `work/figures/` |
| 9 | `python history_producer.py Paris France` puis `python history_to_hdfs.py` |
| 10 | `spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_records.py` |
| 11 | `spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_seasonal.py` |
| 12 | `spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_profile_enriched.py` |
| 13 | `spark-submit --master spark://spark-master:7077 --total-executor-cores 1 spark_anomalies.py` puis `python hdfs_anomalies_sink.py --from-beginning` |

Tests sans Kafka ni HDFS : `python test_logique.py` et `python test_historique.py`.
