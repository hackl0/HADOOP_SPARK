"""Exercice 9 (1/2) - 10 ans de météo horaire (API archive Open-Meteo) -> topic Kafka weather_history_raw.

    python ex09_history_producer.py --city Paris --country France
    python ex09_history_producer.py --city Marseille --country France --debut 2016-01-01 --fin 2025-12-31

Une ligne horaire = un message Kafka (clé « pays/ville »), environ 87 700 messages par ville sur 10 ans.
Températures en °C, vent et rafales en m/s (wind_speed_unit=ms), heures locales de la ville
(timezone=auto). La sauvegarde dans HDFS est faite par ex09_history_to_hdfs.py (Spark), qui lit ce
topic et écrit /hdfs-data/{country}/{city}/weather_history_raw/.
"""
import argparse
from datetime import date

from commun import (KAFKA_BOOTSTRAP, TOPIC_HISTORY, URL_ARCHIVE, creer_topics, geocoder, http_json,
                    producteur_kafka)

VARIABLES = ["temperature_2m", "relative_humidity_2m", "precipitation", "weather_code",
             "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"]


def telecharger_annee(lieu, debut, fin):
    """Un appel par année : réponses de taille raisonnable (~8 760 heures)."""
    rep = http_json(URL_ARCHIVE, {
        "latitude": lieu["latitude"], "longitude": lieu["longitude"],
        "start_date": debut.isoformat(), "end_date": fin.isoformat(),
        "hourly": ",".join(VARIABLES), "wind_speed_unit": "ms", "timezone": "auto",
    }, timeout=180)
    h = rep["hourly"]
    return rep.get("timezone"), [{v: h[v][i] for v in ["time", *VARIABLES]} for i in range(len(h["time"]))]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--city", required=True)
    p.add_argument("--country", required=True)
    p.add_argument("--debut", default="2016-01-01", help="première date (AAAA-MM-JJ)")
    p.add_argument("--fin", default="2025-12-31", help="dernière date (AAAA-MM-JJ)")
    args = p.parse_args()

    lieu = geocoder(args.city, args.country)
    debut, fin = date.fromisoformat(args.debut), date.fromisoformat(args.fin)
    cle = f"{lieu['country']}/{lieu['city']}"
    print(f"{cle} ({lieu['latitude']}, {lieu['longitude']}) : {debut} -> {fin} -> {TOPIC_HISTORY} ({KAFKA_BOOTSTRAP})")

    creer_topics([TOPIC_HISTORY])
    producteur = producteur_kafka(acks="all", linger_ms=100, batch_size=256 * 1024, compression_type="gzip")
    total = 0
    for annee in range(debut.year, fin.year + 1):
        d, f = max(debut, date(annee, 1, 1)), min(fin, date(annee, 12, 31))
        fuseau, heures = telecharger_annee(lieu, d, f)
        for h in heures:
            producteur.send(TOPIC_HISTORY, key=cle, value={
                "city": lieu["city"], "country": lieu["country"], "country_code": lieu["country_code"],
                "latitude": lieu["latitude"], "longitude": lieu["longitude"], "timezone": fuseau, **h})
        producteur.flush()
        total += len(heures)
        print(f"  {annee} : {len(heures):>5} heures envoyées", flush=True)
    producteur.close()
    print(f"Terminé : {total} enregistrements horaires pour {cle}.")


if __name__ == "__main__":
    main()
