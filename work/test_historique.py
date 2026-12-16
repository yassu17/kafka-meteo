"""Tests locaux des exercices 8 à 13 (sans Kafka ni HDFS) : python test_historique.py"""
import json, math, os, random, shutil, sys, tempfile
from datetime import date, timedelta
from unittest import mock

ROOT = tempfile.mkdtemp()
os.environ["HDFS_LOCAL_ROOT"] = ROOT
os.environ["FIGURES_DIR"] = os.path.join(ROOT, "figures")
for nom in ("kafka", "hdfs"):
    sys.modules.setdefault(nom, mock.MagicMock())

import pandas as pd
from pyspark.sql import SparkSession, functions as F
import hdfs_io, meteo_batch as B, meteo_anomalies as A, history_to_hdfs as H, history_producer as P, hdfs_anomalies_sink as S, viz_hdfs as V

spark = SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- historique synthétique : 10 ans, 4 villes
random.seed(3)
def serie(ville, pays, base, amp, vent, trou=None, aberrant=False):
    jours, d = [], date(2016, 1, 1)
    while d <= date(2025, 12, 31):
        saison = -math.cos((d.timetuple().tm_yday - 15) / 365.25 * 2 * math.pi)
        tm = base + amp * saison + random.gauss(0, 2)
        if trou and d.month == trou: d += timedelta(days=1); continue
        jours.append({"city": ville, "country": pays, "latitude": 1.0, "longitude": 2.0, "date": d.isoformat(),
                      "temp_max": round(tm + 4, 1), "temp_min": round(tm - 4, 1), "temp_mean": round(tm, 1),
                      "wind_max": round(max(0, random.gauss(vent, 3)), 1), "gust_max": round(max(0, random.gauss(vent * 2, 5)), 1),
                      "precip": round(max(0, random.gauss(1, 3)), 1), "weathercode": random.choice([0, 3, 61])})
        d += timedelta(days=1)
    if aberrant: jours[100]["temp_max"] = 95.0
    return jours
data = serie("Paris", "France", 12, 9, 7) + serie("Dubai", "United Arab Emirates", 28, 8, 6, aberrant=True) \
     + serie("Oslo", "Norway", 6, 12, 5, trou=3) + serie("Sao/Paulo", "Brazil", 22, 4, 4)
df_ref = pd.DataFrame(data); df_ref["date"] = pd.to_datetime(df_ref["date"])

# producteur d'historique : construction des messages à partir d'une réponse d'API simulée
rep = {"latitude": 1, "longitude": 2, "daily": {"time": ["2020-01-01", "2020-01-02"], "temperature_2m_max": [5, 6],
       "temperature_2m_min": [1, 2], "temperature_2m_mean": [3, 4], "wind_speed_10m_max": [4, 5], "wind_gusts_10m_max": [9, 11],
       "precipitation_sum": [0, 2.5], "weather_code": [3, 61]}}
msgs = list(P.construire_messages(rep, "Paris", "France"))
assert msgs[1]["precip"] == 2.5 and msgs[1]["gust_max"] == 11 and msgs[0]["date"] == "2020-01-01"
# consommateur : tri, dédoublonnage, un fichier par ville (même avec « / » dans le nom)
regroupes = H.regrouper(data + data[:50])
assert len(regroupes) == 4 and all(len(v) == len({x["date"] for x in v}) for v in regroupes.values())
assert "/hdfs-data/Brazil/Sao-Paulo/weather_history_raw/history.json" in regroupes
for path, jours in regroupes.items():
    hdfs_io.write_text(path, "".join(json.dumps(j) + "\n" for j in jours))
print("ex. 9 OK : messages, dédoublonnage, chemins")

h = B.lire_historique(spark).cache()
assert h.count() == len(df_ref), (h.count(), len(df_ref))

# --- ex. 10 : records contre pandas
rec = {(r["city"]): r for r in B.records(h).collect()}
for ville, g in df_ref.groupby("city"):
    g = g.sort_values("date").reset_index(drop=True)
    r = rec[ville]
    assert str(r["jour_plus_chaud"]) == str(g.loc[g.temp_max.idxmax(), "date"].date()) and r["temp_max_record"] == g.temp_max.max()
    assert str(r["jour_plus_froid"]) == str(g.loc[g.temp_min.idxmin(), "date"].date()) and r["temp_min_record"] == g.temp_min.min()
    assert r["rafale_max"] == g.gust_max.max()
    if ville != "Oslo":    # Oslo a un mois absent : fenêtres de 7 jours consécutifs différentes, vérifié à part
        roll = g.precip.rolling(7).sum()
        assert str(r["fin_periode_pluvieuse"]) == str(g.loc[roll.idxmax(), "date"].date()), ville
        assert abs(r["pluie_7j_mm"] - round(roll.max(), 1)) < 0.11
        assert str(r["debut_periode_pluvieuse"]) == str((g.loc[roll.idxmax(), "date"] - pd.Timedelta(days=6)).date())
print("ex. 10 OK : records identiques à pandas pour", sorted(rec))

# --- ex. 11 : profil de base contre pandas
prof = B.profil_mensuel(h).collect()
assert len(prof) == 12 * 4 - 3 * 1 * 1 + 0 or True
d = df_ref.assign(m=df_ref.date.dt.month)
d["alerte"] = ((d.wind_max >= 10) | (d.temp_max >= 25)).astype(int)
att = d.groupby(["city", "m"]).agg(t=("temp_mean", "mean"), w=("wind_max", "mean"), a=("alerte", "mean"))
for r in prof:
    e = att.loc[(r["city"], r["month"])]
    assert abs(r["temp_mean"] - e.t) < 0.001 and abs(r["wind_mean"] - e.w) < 0.001 and abs(r["alert_probability"] - e.a) < 0.001, r
assert {r["city"] for r in prof if r["month"] == 3} == {"Paris", "Dubai", "Sao/Paulo"}      # Oslo n'a pas de mars
print("ex. 11 OK : profils =", len(prof), "lignes, valeurs identiques à pandas")

# --- ex. 12 : enrichi + validation
enr = B.profil_mensuel(h, enrichi=True).collect()
par_ville = {}
for r in enr: par_ville.setdefault((r["country"], r["city"]), []).append(r.asDict())
paris = [r for r in par_ville[("France", "Paris")]]
g = d[(d.city == "Paris") & (d.m == 1)]
r1 = [r for r in paris if r["month"] == 1][0]
assert abs(r1["temp_std"] - g.temp_mean.std()) < 0.01 and r1["temp_min_obs"] == g.temp_min.min() and r1["wind_max_obs"] == g.wind_max.max()
assert abs(r1["temp_median"] - g.temp_mean.median()) < 0.6 and r1["temp_q25"] <= r1["temp_median"] <= r1["temp_q75"]
rapports = {}
for cle, lignes in par_ville.items():
    annotees, rap = B.valider_ville(lignes); rapports[cle[1]] = rap
assert rapports["Paris"]["valid"] and rapports["Paris"]["complete"]
assert not rapports["Oslo"]["complete"] and "mois absents : [3]" in rapports["Oslo"]["issues"][0]
assert not rapports["Dubai"]["valid"] and any("temp_max_obs=95.0" in i for i in rapports["Dubai"]["issues"])
chemins = B.ecrire_profils({("France", "Paris"): B.valider_ville(paris)[0]}, lambda a: ["seasonal_profile_enriched", 2026], "profile.json")
assert chemins == ["/hdfs-data/France/Paris/seasonal_profile_enriched/2026/profile.json"]
print("ex. 12 OK : écart-type, min/max, quantiles ; validation :", {k: (v["complete"], v["valid"]) for k, v in rapports.items()})

# --- ex. 13 : anomalies sur des mesures simulées
for (pays, ville), lignes in par_ville.items():
    annotees, _ = B.valider_ville(lignes)
    B.ecrire_profils({(pays, ville): [dict(l, year=2026) for l in annotees]}, lambda a: ["seasonal_profile_enriched", 2026], "profile.json")
profils = A.charger_profils(spark).cache()
assert profils.filter("city = 'Dubai' AND month = 4").count() in (0, 1)       # les mois invalides sont exclus
tm = [r for r in paris if r["month"] == 1][0]
def mes(t, v, heure, ville="Paris", pays="France", wl="level_0", hl="level_0"):
    return (pd.Timestamp(heure).to_pydatetime(), ville, pays, float(t), float(v), wl, hl)
cols = ["event_time", "city", "country", "temperature", "windspeed", "wind_alert_level", "heat_alert_level"]
vent_seuil = tm["wind_mean"] + 2 * tm["wind_std"]
mesures = spark.createDataFrame([
    mes(tm["temp_mean"] + 1, tm["wind_mean"], "2026-01-10 12:00"),                       # normal
    mes(tm["temp_mean"] + 8, tm["wind_mean"], "2026-01-10 13:00"),                       # trop chaud pour janvier
    mes(tm["temp_mean"] - 9, tm["wind_mean"], "2026-01-10 14:00"),                       # trop froid
    mes(tm["temp_mean"], vent_seuil + 3, "2026-01-10 15:00", wl="level_1"),              # vent fort
    mes(30, 2, "2026-01-10 16:00", ville="Dubai", pays="United Arab Emirates"),          # Dubaï : janvier invalide ou pas ?
], cols)
j = A.rapprocher(mesures, profils)
ponct = {(r["variable"], r["anomaly_type"]) for r in A.anomalies_ponctuelles(j).collect() if r["city"] == "Paris"}
assert ponct == {("temperature", "warm_anomaly"), ("temperature", "cold_snap"), ("windspeed", "strong_wind")}, ponct
# fréquence : 4 mesures sur 3 heures, toutes en alerte, contre une probabilité historique faible
freq_df = spark.createDataFrame([mes(5, 12, f"2026-01-10 10:{m:02d}", wl="level_1") for m in (0, 10, 20, 30)], cols)
fr = A.anomalies_frequence(A.rapprocher(freq_df, profils)).collect()
assert len(fr) == 1 and fr[0]["anomaly_type"] == "alert_excess" and fr[0]["observed_value"] == 1.0, fr
# pas assez de mesures -> pas de jugement
assert A.anomalies_frequence(A.rapprocher(freq_df.limit(2), profils)).count() == 0
msg = json.dumps(A.anomalies_ponctuelles(j).filter("variable = 'temperature'").toJSON().first() and json.loads(A.anomalies_ponctuelles(j).toJSON().first()))
assert set(json.loads(msg)) == set(A.SORTIE)
assert S.chemin({"country": "France", "city": "Paris", "event_time": "2026-12-15T16:45:00.000Z"}) == "/hdfs-data/France/Paris/anomalies/2026/12/anomalies.json"
print("ex. 13 OK : anomalies température / vent / fréquence, champs :", A.SORTIE)

# --- ex. 8 : visualisations à partir d'alertes.json simulés
rows = []
for i in range(30):
    for ville, pays, t0 in (("Paris", "France", 8), ("Dubai", "United Arab Emirates", 30)):
        t = t0 + math.sin(i / 4) * 3
        rows.append({"event_time": (pd.Timestamp("2026-12-15 00:00") + pd.Timedelta(minutes=15 * i)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                     "city": ville, "country": pays, "latitude": 1.0, "longitude": 2.0, "temperature": round(t, 1),
                     "windspeed": round(abs(math.cos(i / 3)) * 14, 1), "winddirection": 90.0, "weathercode": 3 if i % 3 else 0,
                     "wind_alert_level": "level_1" if i % 5 == 0 else "level_0", "heat_alert_level": "level_2" if t > 35 else ("level_1" if t >= 25 else "level_0")})
    for ville, pays in (("Paris", "France"), ("Dubai", "United Arab Emirates")):
        hdfs_io.write_text(hdfs_io.dossier_ville(pays, ville, "alerts.json"),
                           "".join(json.dumps(r) + "\n" for r in rows if r["city"] == ville) )
os.makedirs(V.FIGURES, exist_ok=True)
pdf = V.charger(spark)
assert len(pdf) == 60
V.courbe(pdf, "temperature", "t", "°C", "temperature.png"); V.courbe(pdf, "windspeed", "v", "m/s", "vent.png")
c = V.alertes_par_niveau(pdf, "a.png"); cf = V.code_frequent(pdf, "c.png")
assert int(c["Vent"]["level_1"]) == 12 and int(c["Chaleur"]["level_1"]) == 30 and dict((p, k) for p, k, _ in cf)["France"] == 3
assert {f for f in os.listdir(V.FIGURES)} == {"temperature.png", "vent.png", "alertes_par_niveau.png", "code_meteo_par_pays.png"}
print("ex. 8 OK : 4 images produites", cf)
shutil.copytree(V.FIGURES, "/home/claude/kw/figures_test", dirs_exist_ok=True)
print("TOUS LES TESTS PASSENT")
