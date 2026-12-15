"""Exercice 10 - Records climatiques locaux (Spark batch sur HDFS) -> Kafka weather_records + HDFS.

    spark-submit --master spark://spark-master:7077 ex10_records.py

Pour chaque ville présente dans /hdfs-data/*/*/weather_history_raw :
  - jour le plus chaud (température maximale horaire la plus haute) et jour le plus froid
    (température minimale la plus basse) de la période ;
  - rafale de vent la plus forte (m/s et km/h, avec l'heure) ;
  - période la plus pluvieuse : 7 jours consécutifs au cumul de précipitations maximal
    (plus, pour information, le jour et le mois les plus pluvieux).
Un document JSON par ville est publié dans le topic weather_records (clé = « pays/ville ») et écrit
dans HDFS : /hdfs-data/{country}/{city}/weather_records/records.json
"""
import json
from datetime import datetime, timezone

from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import (KAFKA_BOOTSTRAP, TOPIC_RECORDS, chemin_hdfs, client_hdfs, creer_topics, ecrire_json,
                    lire_historique, session_spark)

JOURS_PERIODE = 7


def premier(df, *ordre):
    """Première ligne de chaque ville selon l'ordre donné."""
    w = Window.partitionBy("country", "city").orderBy(*ordre)
    return df.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")


def main():
    creer_topics([TOPIC_RECORDS])
    spark = session_spark("ex10_records")
    h = lire_historique(spark).cache()

    jours = (h.groupBy("country", "city", "jour")
             .agg(F.max("temperature_2m").alias("tmax"), F.min("temperature_2m").alias("tmin"),
                  F.round(F.sum("precipitation"), 1).alias("pluie_mm"))
             .cache())

    chaud = premier(jours, F.desc("tmax"), "jour").select("country", "city", F.col("jour").alias("chaud_jour"),
                                                          F.col("tmax").alias("chaud_c"))
    froid = premier(jours, F.asc("tmin"), "jour").select("country", "city", F.col("jour").alias("froid_jour"),
                                                         F.col("tmin").alias("froid_c"))
    rafale = premier(h.where(F.col("wind_gusts_10m").isNotNull()), F.desc("wind_gusts_10m"), "time").select(
        "country", "city", F.col("time").alias("rafale_heure"), F.col("wind_gusts_10m").alias("rafale_ms"))

    w_glissant = (Window.partitionBy("country", "city").orderBy("jour")
                  .rowsBetween(-(JOURS_PERIODE - 1), 0))
    periode = premier(jours.withColumn("pluie_periode", F.round(F.sum("pluie_mm").over(w_glissant), 1))
                           .withColumn("nb_jours", F.count("*").over(w_glissant))
                           .where(F.col("nb_jours") == JOURS_PERIODE),
                      F.desc("pluie_periode"), "jour").select(
        "country", "city", F.date_sub("jour", JOURS_PERIODE - 1).alias("periode_debut"),
        F.col("jour").alias("periode_fin"), "pluie_periode")
    jour_pluvieux = premier(jours, F.desc("pluie_mm"), "jour").select(
        "country", "city", F.col("jour").alias("jour_pluvieux"), F.col("pluie_mm").alias("jour_pluvieux_mm"))
    mois = (jours.groupBy("country", "city", F.date_format("jour", "yyyy-MM").alias("mois"))
            .agg(F.round(F.sum("pluie_mm"), 1).alias("mois_mm")))
    mois_pluvieux = premier(mois, F.desc("mois_mm"), "mois").select(
        "country", "city", F.col("mois").alias("mois_pluvieux"), "mois_mm")
    bornes = h.groupBy("country", "city").agg(F.min("jour").alias("debut"), F.max("jour").alias("fin"),
                                               F.count("*").alias("heures"))

    records = bornes
    for df in (chaud, froid, rafale, periode, jour_pluvieux, mois_pluvieux):
        records = records.join(df, ["country", "city"], "left")
    records = records.orderBy("country", "city").cache()
    records.show(truncate=False, vertical=True)

    genere = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    documents = []
    for r in records.collect():
        documents.append({
            "city": r["city"], "country": r["country"],
            "period": {"start": str(r["debut"]), "end": str(r["fin"]), "hours": r["heures"]},
            "generated_at": genere,
            "records": {
                "hottest_day": {"date": str(r["chaud_jour"]), "temperature_max_c": r["chaud_c"]},
                "coldest_day": {"date": str(r["froid_jour"]), "temperature_min_c": r["froid_c"]},
                "strongest_gust": {"time": r["rafale_heure"], "gust_ms": r["rafale_ms"],
                                   "gust_kmh": round(r["rafale_ms"] * 3.6, 1) if r["rafale_ms"] is not None else None},
                "rainiest_period": {"start": str(r["periode_debut"]), "end": str(r["periode_fin"]),
                                    "days": JOURS_PERIODE, "precipitation_mm": r["pluie_periode"]},
                "rainiest_day": {"date": str(r["jour_pluvieux"]), "precipitation_mm": r["jour_pluvieux_mm"]},
                "rainiest_month": {"month": r["mois_pluvieux"], "precipitation_mm": r["mois_mm"]},
            },
        })

    # Kafka : un message par ville
    (spark.createDataFrame([(f"{d['country']}/{d['city']}", json.dumps(d, ensure_ascii=False)) for d in documents],
                           "key string, value string")
     .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("topic", TOPIC_RECORDS).save())

    # HDFS : un document par ville
    hdfs = client_hdfs()
    for d in documents:
        chemin = chemin_hdfs(d["country"], d["city"], "weather_records", "records.json")
        ecrire_json(hdfs, chemin, d)
        print(f"{d['country']}/{d['city']} -> Kafka {TOPIC_RECORDS} + HDFS {chemin}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
