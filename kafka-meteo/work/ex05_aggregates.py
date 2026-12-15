"""Exercice 5 - Agrégats temps réel sur fenêtres glissantes (Spark Structured Streaming).

    spark-submit --master spark://spark-master:7077 ex05_aggregates.py
    spark-submit --master spark://spark-master:7077 ex05_aggregates.py --fenetre "1 minute" --glissement "30 seconds"

Lit weather_transformed, fenêtre glissante sur event_time (5 minutes, glissement 1 minute par défaut,
filigrane de 2 minutes pour les mesures en retard) et calcule :
  1. le nombre d'alertes level_1 / level_2 par type d'alerte (vent / chaleur) ;
  2. la température moyenne, minimale et maximale (par ville) ;
  3. le nombre total d'alertes par pays et par ville.
Chaque micro-batch est affiché dans la console et publié dans le topic weather_aggregates
(champ "metrique") pour l'interface web.
"""
import argparse
import os
import threading

from pyspark.sql import functions as F

from commun import (CHECKPOINTS, KAFKA_BOOTSTRAP, TOPIC_AGREGATS, TOPIC_TRANSFORMED, creer_topics,
                    schema_transforme, session_spark)


AFFICHAGE = threading.Lock()   # les 3 requêtes tournent en parallèle : un tableau à la fois


def publier(nom, tri):
    """foreachBatch : affiche le micro-batch et le publie dans weather_aggregates."""
    def traiter(df, batch_id):
        if df.isEmpty():
            return
        df = df.withColumn("window_start", F.col("window.start")).withColumn("window_end", F.col("window.end")) \
               .drop("window")
        affichage = df.orderBy(*tri).limit(50).select(
            [F.date_format(c, "yyyy-MM-dd HH:mm:ss").alias(c) if t == "timestamp" else F.col(c)
             for c, t in df.dtypes])
        tableau = affichage.toPandas().to_string(index=False)
        with AFFICHAGE:
            print(f"\n=== {nom} | micro-batch {batch_id} ===\n{tableau}", flush=True)
        (df.select(F.lit(nom).alias("key"),
                   F.to_json(F.struct(F.lit(nom).alias("metrique"), *df.columns),
                             {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss'Z'"}).alias("value"))
           .write.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("topic", TOPIC_AGREGATS)
           .save())
    return traiter


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--fenetre", default="5 minutes", help="durée de la fenêtre (ex. '1 minute', '5 minutes')")
    p.add_argument("--glissement", default="1 minute", help="pas de glissement de la fenêtre")
    p.add_argument("--filigrane", default="2 minutes", help="retard toléré (watermark)")
    p.add_argument("--trigger", default="30 seconds")
    p.add_argument("--depuis-le-debut", action="store_true", help="inclure les messages déjà présents")
    p.add_argument("--duree", type=int, default=0, help="arrêt après N secondes (0 = sans fin)")
    args = p.parse_args()

    creer_topics([TOPIC_TRANSFORMED, TOPIC_AGREGATS])
    spark = session_spark("ex05_aggregates")

    mesures = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
               .option("subscribe", TOPIC_TRANSFORMED)
               .option("startingOffsets", "earliest" if args.depuis_le_debut else "latest")
               .option("failOnDataLoss", "false")
               .load()
               .select(F.from_json(F.col("value").cast("string"), schema_transforme()).alias("m"))
               .select("m.*")
               .where(F.col("event_time").isNotNull())
               .withColumn("city", F.coalesce("city", F.lit("inconnue")))
               .withColumn("country", F.coalesce("country", F.lit("inconnu")))
               .withWatermark("event_time", args.filigrane))

    fenetre = F.window("event_time", args.fenetre, args.glissement)

    # Une ligne par (mesure, type d'alerte) : vent et chaleur
    alertes = (mesures
               .select("event_time", "country", "city",
                       F.explode(F.array(
                           F.struct(F.lit("vent").alias("type_alerte"), F.col("wind_alert_level").alias("niveau")),
                           F.struct(F.lit("chaleur").alias("type_alerte"), F.col("heat_alert_level").alias("niveau"))
                       )).alias("a"))
               .select("event_time", "country", "city", "a.*")
               .where(F.col("niveau").isin("level_1", "level_2")))

    # 1. Alertes level_1 / level_2 par type d'alerte
    par_type = alertes.groupBy(fenetre, "type_alerte", "niveau").agg(F.count("*").alias("nb_alertes"))

    # 2. Température moyenne / min / max par ville
    temperatures = (mesures.groupBy(fenetre, "country", "city")
                    .agg(F.count("*").alias("nb_mesures"),
                         F.round(F.avg("temperature"), 2).alias("temp_moyenne"),
                         F.min("temperature").alias("temp_min"),
                         F.max("temperature").alias("temp_max"),
                         F.round(F.avg("windspeed"), 2).alias("vent_moyen_ms")))

    # 3. Nombre total d'alertes par pays et ville
    par_lieu = alertes.groupBy(fenetre, "country", "city").agg(F.count("*").alias("nb_alertes"))

    requetes = []
    for nom, df, tri in [("alertes_par_type", par_type, ["window_start", "type_alerte", "niveau"]),
                         ("temperature_par_ville", temperatures, ["window_start", "country", "city"]),
                         ("alertes_par_ville", par_lieu, ["window_start", "country", "city"])]:
        requetes.append(df.writeStream.queryName(nom)
                        .outputMode("update")
                        .foreachBatch(publier(nom, tri))
                        .option("checkpointLocation", os.path.join(CHECKPOINTS, f"ex05_{nom}"))
                        .trigger(processingTime=args.trigger)
                        .start())

    print(f"Fenêtres glissantes de {args.fenetre} (pas {args.glissement}) sur {TOPIC_TRANSFORMED} "
          f"-> console + {TOPIC_AGREGATS}", flush=True)
    try:
        spark.streams.awaitAnyTermination(args.duree or None)
    except KeyboardInterrupt:
        pass
    finally:
        for q in requetes:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
