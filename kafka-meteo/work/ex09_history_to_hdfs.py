"""Exercice 9 (2/2) - Spark : topic weather_history_raw -> HDFS /hdfs-data/{country}/{city}/weather_history_raw/

    spark-submit --master spark://spark-master:7077 ex09_history_to_hdfs.py

Lecture batch de tout le topic, dédoublonnage (une ville peut avoir été envoyée deux fois),
puis une écriture JSON par ville (mode overwrite : relancer le job ne crée pas de doublons).
"""
from pyspark.sql import functions as F

from commun import TOPIC_HISTORY, chemin_hdfs, lire_kafka_batch, schema_historique, session_spark, uri_hdfs


def main():
    spark = session_spark("ex09_history_to_hdfs")
    historique = (lire_kafka_batch(spark, TOPIC_HISTORY)
                  .select(F.from_json(F.col("value").cast("string"), schema_historique()).alias("h"))
                  .select("h.*")
                  .where(F.col("time").isNotNull())
                  .dropDuplicates(["country", "city", "time"])
                  .cache())

    villes = historique.groupBy("country", "city").agg(
        F.count("*").alias("heures"), F.min("time").alias("debut"), F.max("time").alias("fin")).collect()
    if not villes:
        raise SystemExit(f"Topic {TOPIC_HISTORY} vide : lancer d'abord ex09_history_producer.py")

    for v in villes:
        chemin = chemin_hdfs(v["country"], v["city"], "weather_history_raw")
        (historique.where((F.col("country") == v["country"]) & (F.col("city") == v["city"]))
         .orderBy("time")
         .coalesce(1)
         .write.mode("overwrite").json(uri_hdfs(chemin)))
        print(f"{v['country']}/{v['city']} : {v['heures']} heures ({v['debut']} -> {v['fin']}) -> {chemin}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
