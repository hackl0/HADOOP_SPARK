"""Outil de démonstration (hors énoncé) : envoie des mesures SIMULÉES dans weather_stream.

En décembre, la météo réelle déclenche rarement une alerte level_1 / level_2 ou une anomalie.
Ce script envoie des messages au format exact de current_weather.py, marqués "source": "simulation",
pour vérifier toute la chaîne (ex. 4, 5, 7, 8, 13) :

    python simulate_weather.py --city Paris --country France --scenario canicule --n 5
    python simulate_weather.py --city Lyon --country France --scenario tempete --n 5 --interval 5

Scénarios : canicule (38 °C), chaleur (29 °C), tempete (vent 90 km/h), coup_de_vent (50 km/h),
froid (-15 °C), normal (valeurs proches de la réalité de la saison).
"""
import argparse
import random
import time
from datetime import datetime, timezone

from commun import TOPIC_STREAM, creer_topics, geocoder, producteur_kafka

SCENARIOS = {                     # (température °C, vent km/h, rafales km/h, code WMO)
    "canicule": (38.0, 12.0, 25.0, 0),
    "chaleur": (29.0, 10.0, 20.0, 1),
    "tempete": (9.0, 90.0, 130.0, 65),
    "coup_de_vent": (11.0, 50.0, 80.0, 63),
    "froid": (-15.0, 8.0, 15.0, 71),
    "normal": (7.0, 12.0, 25.0, 3),
}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--city", required=True)
    p.add_argument("--country", required=True)
    p.add_argument("--scenario", choices=SCENARIOS, default="canicule")
    p.add_argument("--n", type=int, default=5, help="nombre de messages")
    p.add_argument("--interval", type=float, default=2, help="secondes entre deux messages")
    args = p.parse_args()

    lieu = geocoder(args.city, args.country)
    temp, vent, rafales, code = SCENARIOS[args.scenario]
    creer_topics([TOPIC_STREAM])
    producteur = producteur_kafka()
    for i in range(args.n):
        maintenant = datetime.now(timezone.utc)
        message = {
            "city": lieu["city"], "country": lieu["country"], "country_code": lieu["country_code"],
            "latitude": lieu["latitude"], "longitude": lieu["longitude"],
            "source": "simulation",
            "fetched_at": maintenant.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "current": {
                "time": maintenant.strftime("%Y-%m-%dT%H:%M"), "interval": 900,
                "temperature_2m": round(temp + random.uniform(-1, 1), 1),
                "relative_humidity_2m": 50, "apparent_temperature": temp, "precipitation": 0.0,
                "weather_code": code,
                "wind_speed_10m": round(vent + random.uniform(-3, 3), 1),
                "wind_direction_10m": 240, "wind_gusts_10m": rafales,
            },
            "current_units": {"temperature_2m": "°C", "wind_speed_10m": "km/h", "wind_gusts_10m": "km/h"},
        }
        producteur.send(TOPIC_STREAM, key=lieu["city"], value=message)
        print(f"  [simulation {args.scenario}] {lieu['city']} {message['current']['temperature_2m']} °C, "
              f"vent {message['current']['wind_speed_10m']} km/h", flush=True)
        if i < args.n - 1:
            time.sleep(args.interval)
    producteur.flush()
    producteur.close()


if __name__ == "__main__":
    main()
