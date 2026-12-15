"""Exercice 12 - Validation et enrichissement des profils saisonniers (Spark batch).

    spark-submit --master spark://spark-master:7077 ex12_profile_enriched.py

Entrées : profils de l'ex. 11 (/hdfs-data/*/*/seasonal_profile) et séries horaires de l'ex. 9.

Validation, par ville :
  - profil complet sur 12 mois (mois manquants listés) ;
  - valeurs manquantes : champs vides du profil, heures sans température ou sans vent ;
  - valeurs réalistes : température entre -50 et +60 °C, vent entre 0 et 60 m/s. Les valeurs hors
    bornes sont comptées et exclues des statistiques.
Enrichissement, par mois : écart-type (std), min, max observés, médiane, Q25 et Q75 pour la
température et le vent (seuils dynamiques pour la détection d'anomalies de l'ex. 13).

Sortie : /hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json, où {year} est la
dernière année de la période de référence (ex. 2025 pour 2016-2025) : un nouveau calcul après ajout
d'une année produit une nouvelle version du profil sans écraser la précédente.
"""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from commun import (HDFS_RACINE, chemin_hdfs, client_hdfs, ecrire_json, lire_historique, session_spark,
                    uri_hdfs)

TEMP_MIN, TEMP_MAX = -50.0, 60.0
VENT_MIN, VENT_MAX = 0.0, 60.0
CHAMPS_PROFIL = ["temp_mean", "wind_mean", "alert_probability"]


def stats(colonne, prefixe):
    q = F.expr(f"percentile({colonne}, array(0.25, 0.5, 0.75))")
    return [F.round(F.avg(colonne), 2).alias(f"{prefixe}_mean_obs"),
            F.round(F.stddev_samp(colonne), 2).alias(f"{prefixe}_std"),
            F.min(colonne).alias(f"{prefixe}_min"),
            F.round(q[0], 2).alias(f"{prefixe}_q25"),
            F.round(q[1], 2).alias(f"{prefixe}_median"),
            F.round(q[2], 2).alias(f"{prefixe}_q75"),
            F.max(colonne).alias(f"{prefixe}_max")]


def main():
    spark = session_spark("ex12_profile_enriched")
    profil = spark.read.json(uri_hdfs(f"{HDFS_RACINE}/*/*/seasonal_profile"))
    h = lire_historique(spark)

    temp_ok = F.col("temperature_2m").between(TEMP_MIN, TEMP_MAX)
    vent_ok = F.col("wind_speed_10m").between(VENT_MIN, VENT_MAX)
    h = (h.withColumn("temp_valide", F.when(temp_ok, F.col("temperature_2m")))
          .withColumn("vent_valide", F.when(vent_ok, F.col("wind_speed_10m"))))

    dispersion = (h.groupBy("country", "city", F.col("mois").alias("month"))
                  .agg(F.sum(F.col("temperature_2m").isNull().cast("int")).alias("temp_missing_hours"),
                       F.sum(F.col("wind_speed_10m").isNull().cast("int")).alias("wind_missing_hours"),
                       F.sum((F.col("temperature_2m").isNotNull() & ~temp_ok).cast("int")).alias("temp_unrealistic_hours"),
                       F.sum((F.col("wind_speed_10m").isNotNull() & ~vent_ok).cast("int")).alias("wind_unrealistic_hours"),
                       *stats("temp_valide", "temp"), *stats("vent_valide", "wind")))

    enrichi = (profil.join(dispersion, ["country", "city", "month"], "full_outer")
               .orderBy("country", "city", "month").cache())
    enrichi.select("country", "city", "month", "temp_mean", "temp_std", "temp_min", "temp_q25", "temp_median",
                   "temp_q75", "temp_max", "wind_mean", "wind_std", "wind_q75", "wind_max",
                   "alert_probability").show(48, truncate=False)

    periodes = {(r["country"], r["city"]): r for r in
                h.groupBy("country", "city").agg(F.min("jour").alias("debut"), F.max("jour").alias("fin")).collect()}
    hdfs = client_hdfs()
    genere = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lignes = enrichi.collect()
    for (pays, ville) in sorted({(r["country"], r["city"]) for r in lignes}):
        mois = [r.asDict() for r in lignes if r["country"] == pays and r["city"] == ville]
        presents = sorted(m["month"] for m in mois if m.get("temp_mean") is not None)
        manquants = [m for m in range(1, 13) if m not in presents]
        valeurs_vides = [{"month": m["month"], "field": c} for m in mois for c in CHAMPS_PROFIL if m.get(c) is None]
        hors_bornes = {"temperature": sum(m.get("temp_unrealistic_hours") or 0 for m in mois),
                       "windspeed": sum(m.get("wind_unrealistic_hours") or 0 for m in mois)}
        heures_vides = {"temperature": sum(m.get("temp_missing_hours") or 0 for m in mois),
                        "windspeed": sum(m.get("wind_missing_hours") or 0 for m in mois)}
        periode = periodes.get((pays, ville))
        annee = periode["fin"].year if periode else datetime.now(timezone.utc).year
        document = {
            "city": ville, "country": pays,
            "period_start": str(periode["debut"]) if periode else None,
            "period_end": str(periode["fin"]) if periode else None,
            "reference_year": annee, "generated_at": genere,
            "validation": {
                "complete_12_months": not manquants,
                "missing_months": manquants,
                "missing_profile_values": valeurs_vides,
                "missing_hourly_values": heures_vides,
                "unrealistic_hourly_values": hors_bornes,
                "realistic_ranges": {"temperature_c": [TEMP_MIN, TEMP_MAX], "windspeed_ms": [VENT_MIN, VENT_MAX]},
                "is_valid": not manquants and not valeurs_vides,
            },
            "months": [{k: v for k, v in m.items() if k not in ("country", "city")}
                       for m in sorted(mois, key=lambda x: x["month"])],
        }
        chemin = chemin_hdfs(pays, ville, "seasonal_profile_enriched", str(annee), "profile.json")
        ecrire_json(hdfs, chemin, document)
        v = document["validation"]
        print(f"{pays}/{ville} : 12 mois {'OK' if v['complete_12_months'] else 'INCOMPLET ' + str(manquants)}, "
              f"valeurs vides {len(valeurs_vides)}, heures vides {heures_vides}, hors bornes {hors_bornes} -> {chemin}",
              flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
