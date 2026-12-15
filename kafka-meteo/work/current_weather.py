"""Exercices 3 et 6 - Producteur current_weather : météo actuelle Open-Meteo -> topic weather_stream.

Exercice 3, par coordonnées :
    python current_weather.py 48.8566 2.3522
Exercice 6, par ville et pays (géocodage Open-Meteo), une ou plusieurs villes :
    python current_weather.py --city Paris --country France
    python current_weather.py --city Paris --country France --city Madrid --country Espagne --city Oslo --country NO

Options :
    --interval 60   secondes entre deux relevés (défaut 60)
    --iterations 0  nombre de relevés avant arrêt (0 = sans fin)

Chaque message contient la réponse brute de l'API (« current » et « current_units », vent en km/h)
et les métadonnées city / country / country_code : la clé Kafka est la ville, ce qui permet le
partitionnement par ville dans HDFS et les agrégats par région. La conversion du vent en m/s
est faite par Spark à l'exercice 4.
"""
import argparse
import time
from datetime import datetime, timezone

from commun import (KAFKA_BOOTSTRAP, TOPIC_STREAM, URL_FORECAST, creer_topics, geocoder, http_json,
                    producteur_kafka)

VARIABLES = ["temperature_2m", "relative_humidity_2m", "apparent_temperature", "precipitation",
             "weather_code", "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"]


def releve(lieu):
    """Interroge l'API forecast (bloc 'current') et construit le message Kafka."""
    reponse = http_json(URL_FORECAST, {"latitude": lieu["latitude"], "longitude": lieu["longitude"],
                                       "current": ",".join(VARIABLES), "timezone": "UTC"}, timeout=30)
    return {
        "city": lieu.get("city"),
        "country": lieu.get("country"),
        "country_code": lieu.get("country_code"),
        "latitude": lieu["latitude"],
        "longitude": lieu["longitude"],
        "source": "open-meteo",
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "current": reponse["current"],              # time (UTC, pas de 15 min), mesures
        "current_units": reponse["current_units"],  # °C, km/h...
    }


def lieux_depuis_arguments(args, parser):
    if args.city:
        if args.country and len(args.country) != len(args.city):
            parser.error("donner autant de --country que de --city")
        pays = args.country or [None] * len(args.city)
        return [geocoder(v, p) for v, p in zip(args.city, pays)]
    if args.latitude is None or args.longitude is None:
        parser.error("donner une latitude et une longitude, ou --city/--country")
    return [{"latitude": args.latitude, "longitude": args.longitude,
             "city": None, "country": None, "country_code": None}]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("latitude", type=float, nargs="?")
    p.add_argument("longitude", type=float, nargs="?")
    p.add_argument("--city", action="append", help="ville (répétable)")
    p.add_argument("--country", action="append", help="pays de la ville : nom ou code ISO (répétable)")
    p.add_argument("--interval", type=float, default=60, help="secondes entre deux relevés")
    p.add_argument("--iterations", type=int, default=0, help="nombre de relevés (0 = sans fin)")
    args = p.parse_args()

    lieux = lieux_depuis_arguments(args, p)
    for lieu in lieux:
        nom = f"{lieu['city']} ({lieu['country']})" if lieu.get("city") else "coordonnées seules"
        print(f"Lieu suivi : {nom} lat={lieu['latitude']} lon={lieu['longitude']}")

    creer_topics([TOPIC_STREAM])
    producteur = producteur_kafka(acks="all", linger_ms=50)
    print(f"Envoi vers {TOPIC_STREAM} sur {KAFKA_BOOTSTRAP} toutes les {args.interval:g} s (Ctrl+C pour arrêter)")

    n = 0
    try:
        while True:
            for lieu in lieux:
                try:
                    message = releve(lieu)
                except Exception as e:                   # noqa: BLE001 - un échec réseau ne doit pas tout arrêter
                    print(f"  relevé impossible pour {lieu.get('city') or 'coordonnées'} : {e}")
                    continue
                producteur.send(TOPIC_STREAM, key=message["city"], value=message)
                c, u = message["current"], message["current_units"]
                print(f"  {message['fetched_at']} {message['city'] or 'lat/lon'} : "
                      f"{c.get('temperature_2m')} {u.get('temperature_2m')}, "
                      f"vent {c.get('wind_speed_10m')} {u.get('wind_speed_10m')}, code {c.get('weather_code')}",
                      flush=True)
            producteur.flush()
            n += 1
            if args.iterations and n >= args.iterations:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producteur.flush()
        producteur.close()
        print(f"{n} cycle(s) de relevés envoyés.")


if __name__ == "__main__":
    main()
