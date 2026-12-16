# TP Kafka / Spark / HDFS – Météo en temps réel

Pipeline météo : Open-Meteo → Kafka → Spark Structured Streaming → HDFS → visualisations et frontend web.
Stack Docker : Hadoop (namenode, datanode), Spark (master, worker), Kafka, notebook PySpark.

## Lancer la pile
```bash
docker compose up -d namenode datanode kafka spark-master spark-worker pyspark-notebook
```
Jupyter : http://localhost:8888 · HDFS : http://localhost:9870 · Spark : http://localhost:8080
Les scripts se lancent depuis le terminal Jupyter, dans `~/work` (dossier `work/` de ce dépôt).

## Exercices (dossier `work/`)
| Ex. | Fichier(s) | Rôle |
|---|---|---|
| 1 | `create_topics.py`, `producer_hello.py`, `consumer.py` | Topic Kafka, producteur et consommateur de test |
| 2–3 | `current_weather.py` | Météo courante (Open-Meteo) → topic `weather_stream` |
| 4 | `spark_transform.py`, `meteo_lib.py` | Transformation Spark : niveaux d'alerte vent / chaleur → `weather_transformed` |
| 5 | `spark_aggregates.py` | Agrégats sur fenêtres glissantes (par ville ou pays) |
| 6 | `current_weather.py CITY COUNTRY` | Ville et pays en arguments (géocodage) |
| 7 | `hdfs_sink.py`, `hdfs_io.py` | Écriture `/hdfs-data/{country}/{city}/alerts.json` |
| 8 | `viz_hdfs.py` → `work/figures/` | 4 visualisations depuis HDFS |
| 9 | `history_producer.py`, `history_to_hdfs.py` | 10 ans d'historique (API archive) → Kafka → HDFS |
| 10 | `spark_records.py` | Records (jour le plus chaud / froid, rafale max, période pluvieuse) |
| 11 | `spark_seasonal.py` | Profil saisonnier par mois |
| 12 | `spark_profile_enriched.py` | Profil validé et enrichi (écart-type, quartiles, validation) |
| 13 | `meteo_anomalies.py`, `spark_anomalies.py`, `hdfs_anomalies_sink.py` | Anomalies (batch vs temps réel) → topic `weather_anomalies` + HDFS |
| 13 bis | `build_frontend.py` → `work/frontend/index.html` | Frontend web global (temps réel, historique, saisonnier, comparaisons, anomalies) |

Seuils d'alerte : vent < 10 m/s niveau 0, 10–20 niveau 1, > 20 niveau 2 ; chaleur < 25 °C niveau 0, 25–35 niveau 1, > 35 niveau 2.
Note : un nom de topic Kafka ne peut pas contenir « / » ; les « topics » du sujet de type `/hdfs-data/.../weather_history_raw` sont donc des topics `weather_history_raw` / `weather_records` **et** des chemins HDFS.

## Exemple d'exécution
```bash
python create_topics.py
spark-submit --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 1g spark_transform.py   # terminal 1
python current_weather.py Paris France --interval 300                                                             # terminal 2
python hdfs_sink.py                                                                                               # terminal 3
python viz_hdfs.py
python history_producer.py Paris France && python history_to_hdfs.py
python spark_records.py && python spark_seasonal.py && python spark_profile_enriched.py
python build_frontend.py
```

## Tests
`work/test_logique.py` (ex. 1–7) et `work/test_historique.py` (ex. 8–13, données synthétiques, sans cluster) :
`python work/test_logique.py` / `python work/test_historique.py`.

## Limites connues
- `inject_test.py` injecte des mesures **simulées** (marquées `simulated: true`) uniquement pour démontrer l'exercice 13 ; aucune anomalie réelle n'était présente le jour des tests.
- HDFS n'a qu'un datanode : l'append WebHDFS échoue, `hdfs_io.append_text` relit et réécrit donc le fichier.
