"""Exercice 11 - Climatologie urbaine : profil saisonnier mensuel par ville (Spark batch).

    spark-submit --master spark://spark-master:7077 ex11_seasonal_profile.py

À partir des séries horaires (/hdfs-data/*/*/weather_history_raw), pour chaque ville et chaque mois
(1 à 12, toutes années confondues) :
  - temp_mean : température moyenne (°C) - profil saisonnier ;
  - wind_mean : vitesse moyenne du vent (m/s) ;
  - alert_probability : part des heures en alerte level_1 ou level_2 (vent ou chaleur, mêmes seuils
    que l'exercice 4), plus le détail wind_alert_probability / heat_alert_probability.
Résultat écrit en JSON dans /hdfs-data/{country}/{city}/seasonal_profile/ (12 lignes par ville).
"""
from pyspark.sql import functions as F

from commun import (chemin_hdfs, col_niveau_chaleur, col_niveau_vent, lire_historique, session_spark,
                    uri_hdfs)


def profil_saisonnier(h):
    alerte_vent = col_niveau_vent("wind_speed_10m").isin("level_1", "level_2")
    alerte_chaleur = col_niveau_chaleur("temperature_2m").isin("level_1", "level_2")
    return (h.withColumn("alerte_vent", alerte_vent.cast("int"))
             .withColumn("alerte_chaleur", alerte_chaleur.cast("int"))
             .withColumn("alerte", (alerte_vent | alerte_chaleur).cast("int"))
             .groupBy("country", "city", F.col("mois").alias("month"))
             .agg(F.count("*").alias("nb_hours"),
                  F.round(F.avg("temperature_2m"), 2).alias("temp_mean"),
                  F.round(F.avg("wind_speed_10m"), 2).alias("wind_mean"),
                  F.round(F.avg("alerte"), 4).alias("alert_probability"),
                  F.round(F.avg("alerte_vent"), 4).alias("wind_alert_probability"),
                  F.round(F.avg("alerte_chaleur"), 4).alias("heat_alert_probability"),
                  F.min("annee").alias("first_year"), F.max("annee").alias("last_year")))


def main():
    spark = session_spark("ex11_seasonal_profile")
    profil = profil_saisonnier(lire_historique(spark)).orderBy("country", "city", "month").cache()
    profil.show(48, truncate=False)

    for v in profil.select("country", "city").distinct().collect():
        chemin = chemin_hdfs(v["country"], v["city"], "seasonal_profile")
        (profil.where((F.col("country") == v["country"]) & (F.col("city") == v["city"]))
         .coalesce(1).write.mode("overwrite").json(uri_hdfs(chemin)))
        print(f"{v['country']}/{v['city']} -> {chemin}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
