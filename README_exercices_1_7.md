# Exercices 1 à 7 : mode d'emploi

Tout se lance dans le conteneur `pyspark_notebook`, dossier de travail `/home/jovyan/work`
(= le dossier `work` à côté de `docker-compose.yml`).
Ouvrir un terminal : JupyterLab (http://localhost:8888) -> File -> New -> Terminal, puis `cd work`.
Un terminal par processus qui tourne en continu.

| Ex. | Commande |
|---|---|
| 1 | `python create_topics.py` puis `python producer_hello.py` |
| 2 | `python consumer.py weather_stream --from-beginning` |
| 3 | `python current_weather.py --lat 48.85 --lon 2.35` |
| 4 | `spark-submit --master spark://spark-master:7077 spark_transform.py` |
| 5 | `spark-submit --master spark://spark-master:7077 spark_aggregates.py` (ou `... country`) |
| 6 | `python current_weather.py Paris France` |
| 7 | `python hdfs_sink.py` |

Vérifications : `python consumer.py weather_transformed --from-beginning`, et HDFS sur http://localhost:9870
(Utilities -> Browse the file system -> /hdfs-data).

`python test_logique.py` teste la logique sans Kafka ni HDFS.
