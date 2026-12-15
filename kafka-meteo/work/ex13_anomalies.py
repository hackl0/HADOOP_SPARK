"""Exercice 13 - Détection d'anomalies climatiques : flux temps réel (speed) vs profils historiques (batch).

    spark-submit --master spark://spark-master:7077 ex13_anomalies.py
    spark-submit --master spark://spark-master:7077 ex13_anomalies.py --seuil-temperature 5 --sigma-vent 2

Ingestion
  - speed : messages du topic weather_transformed (ex. 4), lus en continu ;
  - batch : profils enrichis (ex. 12) /hdfs-data/*/*/seasonal_profile_enriched/{year}/profile.json,
    dernière version par ville : temp_mean, wind_mean, wind_std, alert_probability par mois.
Jointure sur la clé {country, city, month} (mois de event_time).

Règles d'anomalie (une ligne par variable contrôlée) :
  - temperature : |temp_realtime - temp_mean| > 5 °C -> heat_wave (au-dessus) / cold_wave (en dessous) ;
  - windspeed   : windspeed_realtime > wind_mean + 2 x wind_std -> wind_storm ;
  - alert       : écart de fréquence entre l'alerte observée (1 si level_1 / level_2, sinon 0)
                  et la probabilité historique du mois : |observé - probabilité| >= 0.9, c'est-à-dire
                  une alerte alors qu'elle arrive moins d'une heure sur dix ce mois-là
                  (unexpected_alert), ou l'inverse (missing_alert).
Champs produits : city, country, event_time, month, variable, observed_value, expected_value,
threshold, deviation, is_anomaly, anomaly_type.

Sorties
  - topic Kafka weather_anomalies (JSON, clé = ville), anomalies uniquement ;
  - HDFS /hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json (JSON Lines, ajout).
"""
import argparse
import json
import os
from collections import defaultdict

from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import (CHECKPOINTS, HDFS_RACINE, KAFKA_BOOTSTRAP, TOPIC_ANOMALIES, TOPIC_TRANSFORMED,
                    ajouter_lignes_json, chemin_hdfs, client_hdfs, creer_topics, schema_transforme,
                    session_spark, uri_hdfs)

FORMAT_DATE = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def charger_profils(spark):
    """Dernière version du profil enrichi de chaque ville, une ligne par (country, city, month)."""
    docs = spark.read.option("multiLine", True).json(
        uri_hdfs(f"{HDFS_RACINE}/*/*/seasonal_profile_enriched/*/profile.json"))
    w = Window.partitionBy("country", "city").orderBy(F.desc("reference_year"))
    return (docs.withColumn("_r", F.row_number().over(w)).where("_r = 1")
            .select("country", "city", "reference_year", F.explode("months").alias("m"))
            .select("country", "city", "reference_year", F.col("m.month").alias("month"),
                    F.col("m.temp_mean").alias("temp_mean"), F.col("m.temp_std").alias("temp_std"),
                    F.col("m.wind_mean").alias("wind_mean"), F.col("m.wind_std").alias("wind_std"),
                    F.col("m.alert_probability").alias("alert_probability")))


def anomalies(mesures, profils, seuil_temp, sigma_vent, ecart_alerte):
    jointes = mesures.withColumn("month", F.month("event_time")).join(
        F.broadcast(profils), ["country", "city", "month"], "inner")

    ecart_t = F.col("temperature") - F.col("temp_mean")
    seuil_v = F.col("wind_mean") + sigma_vent * F.col("wind_std")
    alerte_obs = F.when(F.col("wind_alert_level").isin("level_1", "level_2")
                        | F.col("heat_alert_level").isin("level_1", "level_2"), 1.0).otherwise(0.0)
    ecart_a = alerte_obs - F.col("alert_probability")

    controles = F.array(
        F.struct(F.lit("temperature").alias("variable"),
                 F.col("temperature").alias("observed_value"),
                 F.col("temp_mean").alias("expected_value"),
                 F.lit(float(seuil_temp)).alias("threshold"),
                 F.round(ecart_t, 2).alias("deviation"),
                 (F.abs(ecart_t) > seuil_temp).alias("is_anomaly"),
                 F.when(ecart_t > seuil_temp, "heat_wave").when(ecart_t < -seuil_temp, "cold_wave")
                  .alias("anomaly_type")),
        F.struct(F.lit("windspeed").alias("variable"),
                 F.col("windspeed").alias("observed_value"),
                 F.col("wind_mean").alias("expected_value"),
                 F.round(seuil_v, 2).alias("threshold"),
                 F.round(F.col("windspeed") - F.col("wind_mean"), 2).alias("deviation"),
                 (F.col("windspeed") > seuil_v).alias("is_anomaly"),
                 F.when(F.col("windspeed") > seuil_v, "wind_storm").alias("anomaly_type")),
        F.struct(F.lit("alert").alias("variable"),
                 alerte_obs.alias("observed_value"),
                 F.col("alert_probability").alias("expected_value"),
                 F.lit(float(ecart_alerte)).alias("threshold"),
                 F.round(ecart_a, 4).alias("deviation"),
                 (F.abs(ecart_a) >= ecart_alerte).alias("is_anomaly"),
                 F.when(ecart_a >= ecart_alerte, "unexpected_alert").when(ecart_a <= -ecart_alerte, "missing_alert")
                  .alias("anomaly_type")),
    )
    return (jointes.select("event_time", "city", "country", "month", "source", "reference_year",
                           F.explode(controles).alias("c"))
            .select("city", "country", F.date_format("event_time", FORMAT_DATE).alias("event_time"),
                    F.year("event_time").alias("year"), "month", "c.*", "source", "reference_year")
            .where(F.col("is_anomaly")))


def publier(df, batch_id):
    """foreachBatch : topic weather_anomalies + fichiers HDFS par ville / année / mois."""
    df = df.persist()
    lignes = [json.loads(j) for j in df.toJSON().collect()]
    if lignes:
        (df.select(F.col("city").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
           .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("topic", TOPIC_ANOMALIES).save())
        par_fichier = defaultdict(list)
        for a in lignes:
            par_fichier[chemin_hdfs(a["country"], a["city"], "anomalies", str(a["year"]),
                                    f"{a['month']:02d}", "anomalies.json")].append(a)
        hdfs = client_hdfs()
        for chemin, contenu in par_fichier.items():
            ajouter_lignes_json(hdfs, chemin, contenu)
        print(f"[micro-batch {batch_id}] {len(lignes)} anomalie(s) -> {TOPIC_ANOMALIES} + HDFS", flush=True)
        for a in lignes[:20]:
            print(f"   {a['event_time']} {a['city']:<12} {a['variable']:<11} {a['anomaly_type']:<16} "
                  f"observé {a['observed_value']} / attendu {a['expected_value']} (seuil {a['threshold']})", flush=True)
    df.unpersist()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seuil-temperature", type=float, default=5.0, help="écart en °C à la moyenne du mois")
    p.add_argument("--sigma-vent", type=float, default=2.0, help="nombre d'écarts-types au-dessus de wind_mean")
    p.add_argument("--ecart-alerte", type=float, default=0.9, help="écart entre alerte observée et probabilité")
    p.add_argument("--depuis-le-debut", action="store_true", help="traiter aussi les mesures déjà présentes")
    p.add_argument("--trigger", default="15 seconds")
    p.add_argument("--duree", type=int, default=0, help="arrêt après N secondes (0 = sans fin)")
    args = p.parse_args()

    creer_topics([TOPIC_TRANSFORMED, TOPIC_ANOMALIES])
    spark = session_spark("ex13_anomalies")

    profils = charger_profils(spark).cache()
    villes = [f"{r['city']} ({r['country']}, {r['reference_year']})"
              for r in profils.select("city", "country", "reference_year").distinct().collect()]
    if not villes:
        raise SystemExit("Aucun profil enrichi dans HDFS : lancer d'abord les exercices 9, 11 et 12")
    print(f"Profils de référence chargés : {', '.join(sorted(villes))}", flush=True)

    mesures = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
               .option("subscribe", TOPIC_TRANSFORMED)
               .option("startingOffsets", "earliest" if args.depuis_le_debut else "latest")
               .option("failOnDataLoss", "false")
               .load()
               .select(F.from_json(F.col("value").cast("string"), schema_transforme()).alias("m"))
               .select("m.*")
               .where(F.col("event_time").isNotNull() & F.col("city").isNotNull()))

    requete = (anomalies(mesures, profils, args.seuil_temperature, args.sigma_vent, args.ecart_alerte)
               .writeStream.queryName("weather_anomalies")
               .foreachBatch(publier)
               .option("checkpointLocation", os.path.join(CHECKPOINTS, "ex13_anomalies"))
               .trigger(processingTime=args.trigger)
               .start())
    print(f"Détection d'anomalies {TOPIC_TRANSFORMED} x profils -> {TOPIC_ANOMALIES} + HDFS (Ctrl+C pour arrêter)",
          flush=True)
    try:
        requete.awaitTermination(args.duree or None)
    except KeyboardInterrupt:
        pass
    finally:
        requete.stop()
        spark.stop()


if __name__ == "__main__":
    main()
