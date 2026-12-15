"""Exercice 4 - Spark Structured Streaming : weather_stream -> weather_transformed.

    spark-submit --master spark://spark-master:7077 ex04_transform.py
    spark-submit --master spark://spark-master:7077 ex04_transform.py --depuis-le-debut --console

Traitements :
  - lecture du topic weather_stream, parsing du JSON (les messages sans bloc « current »,
    comme {"msg": "Hello Kafka"} de l'exercice 1, sont ignorés) ;
  - event_time (timestamp) = instant du relevé par le producteur ; measure_time = heure de la mesure
    Open-Meteo (pas de 15 min) ;
  - temperature en °C (conversion si l'API renvoie des °F), windspeed et wind_gusts convertis
    de km/h (unité par défaut de l'API) en m/s ;
  - wind_alert_level : < 10 m/s level_0 | 10-20 m/s level_1 | > 20 m/s level_2
    heat_alert_level : < 25 °C level_0 | 25-35 °C level_1 | > 35 °C level_2 ;
  - écriture en JSON dans le topic weather_transformed (clé = ville).
"""
import argparse
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

from commun import (CHECKPOINTS, KAFKA_BOOTSTRAP, TOPIC_STREAM, TOPIC_TRANSFORMED, col_niveau_chaleur,
                    col_niveau_vent, creer_topics, session_spark)

SCHEMA_BRUT = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("country_code", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("source", T.StringType()),
    T.StructField("fetched_at", T.StringType()),
    T.StructField("current", T.StructType([
        T.StructField("time", T.StringType()),
        T.StructField("temperature_2m", T.DoubleType()),
        T.StructField("relative_humidity_2m", T.DoubleType()),
        T.StructField("precipitation", T.DoubleType()),
        T.StructField("weather_code", T.IntegerType()),
        T.StructField("wind_speed_10m", T.DoubleType()),
        T.StructField("wind_direction_10m", T.DoubleType()),
        T.StructField("wind_gusts_10m", T.DoubleType()),
    ])),
    T.StructField("current_units", T.StructType([
        T.StructField("temperature_2m", T.StringType()),
        T.StructField("wind_speed_10m", T.StringType()),
        T.StructField("wind_gusts_10m", T.StringType()),
    ])),
])


def en_m_par_s(valeur, unite):
    """Vitesse -> m/s selon l'unité annoncée par l'API (km/h par défaut)."""
    return F.round(F.when(unite == "km/h", valeur / 3.6)
                    .when(unite == "mp/h", valeur * 0.44704)
                    .when(unite == "kn", valeur * 0.514444)
                    .otherwise(valeur), 2)


def en_celsius(valeur, unite):
    return F.round(F.when(unite == "°F", (valeur - 32) * 5 / 9).otherwise(valeur), 2)


def transformer(brut):
    """DataFrame Kafka (key, value...) -> mesures transformées avec niveaux d'alerte."""
    m = (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA_BRUT).alias("m"))
         .select("m.*")
         .where(F.col("current").isNotNull() & F.col("current.temperature_2m").isNotNull()))
    return (m.select(
                F.coalesce(F.to_timestamp("fetched_at"), F.to_timestamp("current.time")).alias("event_time"),
                F.to_timestamp("current.time").alias("measure_time"),
                "city", "country", "country_code", "latitude", "longitude",
                F.coalesce("source", F.lit("open-meteo")).alias("source"),
                en_celsius(F.col("current.temperature_2m"), F.col("current_units.temperature_2m")).alias("temperature"),
                en_m_par_s(F.col("current.wind_speed_10m"), F.col("current_units.wind_speed_10m")).alias("windspeed"),
                en_m_par_s(F.col("current.wind_gusts_10m"),
                           F.coalesce(F.col("current_units.wind_gusts_10m"), F.col("current_units.wind_speed_10m")))
                 .alias("wind_gusts"),
                F.col("current.wind_direction_10m").alias("wind_direction"),
                F.col("current.relative_humidity_2m").alias("humidity"),
                F.col("current.precipitation").alias("precipitation"),
                F.col("current.weather_code").alias("weather_code"))
            .withColumn("wind_alert_level", col_niveau_vent("windspeed"))
            .withColumn("heat_alert_level", col_niveau_chaleur("temperature")))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--depuis-le-debut", action="store_true",
                   help="au premier lancement, traiter aussi les messages déjà présents dans weather_stream")
    p.add_argument("--console", action="store_true", help="afficher aussi chaque micro-batch dans la console")
    p.add_argument("--duree", type=int, default=0, help="arrêt après N secondes (0 = sans fin)")
    p.add_argument("--trigger", default="10 seconds", help="intervalle des micro-batchs")
    args = p.parse_args()

    creer_topics([TOPIC_STREAM, TOPIC_TRANSFORMED])
    spark = session_spark("ex04_transform")

    brut = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC_STREAM)
            .option("startingOffsets", "earliest" if args.depuis_le_debut else "latest")
            .option("failOnDataLoss", "false")
            .load())
    mesures = transformer(brut)

    vers_kafka = mesures.select(
        F.coalesce(F.col("city"), F.lit("inconnue")).alias("key"),
        F.to_json(F.struct(*mesures.columns), {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss'Z'"}).alias("value"))

    requetes = [vers_kafka.writeStream.format("kafka")
                .queryName("weather_transformed")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("topic", TOPIC_TRANSFORMED)
                .option("checkpointLocation", os.path.join(CHECKPOINTS, "ex04_transform"))
                .outputMode("append")
                .trigger(processingTime=args.trigger)
                .start()]
    if args.console:
        requetes.append(mesures.writeStream.format("console").queryName("console")
                        .option("truncate", "false").option("numRows", 50)
                        .outputMode("append").trigger(processingTime=args.trigger).start())

    print(f"Flux {TOPIC_STREAM} -> {TOPIC_TRANSFORMED} démarré (Ctrl+C pour arrêter)", flush=True)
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
