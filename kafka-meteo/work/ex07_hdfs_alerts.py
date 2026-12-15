"""Exercice 7 - Consommateur Kafka weather_transformed -> HDFS /hdfs-data/{country}/{city}/alerts.json

    python ex07_hdfs_alerts.py                    # toutes les mesures avec leurs niveaux d'alerte
    python ex07_hdfs_alerts.py --alertes-seules   # uniquement les mesures en level_1 / level_2

Chaque mesure transformée (avec wind_alert_level et heat_alert_level) est ajoutée, au format
JSON Lines (un objet par ligne), au fichier alerts.json de sa ville. Par défaut toutes les mesures
sont gardées : ce journal sert aussi aux visualisations de l'exercice 8 (évolution de la température,
du vent, codes météo). Les offsets Kafka ne sont validés qu'après l'écriture dans HDFS : en cas
d'arrêt, rien n'est perdu (au pire un lot est réécrit).
"""
import argparse
import json
import time
from collections import defaultdict

from kafka import KafkaConsumer

from commun import (KAFKA_BOOTSTRAP, TOPIC_TRANSFORMED, WEBHDFS_URL, ajouter_lignes_json, chemin_hdfs,
                    client_hdfs, creer_topics)

NIVEAUX_ALERTE = {"level_1", "level_2"}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--alertes-seules", action="store_true", help="ne garder que les level_1 / level_2")
    p.add_argument("--groupe", default="hdfs-alerts", help="groupe de consommateurs Kafka")
    p.add_argument("--lot", type=int, default=200, help="taille maximale d'un lot écrit dans HDFS")
    p.add_argument("--duree", type=int, default=0, help="arrêt après N secondes (0 = sans fin)")
    args = p.parse_args()

    creer_topics([TOPIC_TRANSFORMED])
    hdfs = client_hdfs()
    consommateur = KafkaConsumer(TOPIC_TRANSFORMED, bootstrap_servers=KAFKA_BOOTSTRAP, group_id=args.groupe,
                                 auto_offset_reset="earliest", enable_auto_commit=False,
                                 value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    print(f"{TOPIC_TRANSFORMED} ({KAFKA_BOOTSTRAP}) -> HDFS {WEBHDFS_URL} /hdfs-data/{{country}}/{{city}}/alerts.json",
          flush=True)

    debut, total = time.time(), 0
    try:
        while not (args.duree and time.time() - debut >= args.duree):
            lots = consommateur.poll(timeout_ms=2000, max_records=args.lot)
            if not lots:
                continue
            par_fichier = defaultdict(list)
            for messages in lots.values():
                for m in messages:
                    mesure = m.value
                    alerte = (mesure.get("wind_alert_level") in NIVEAUX_ALERTE
                              or mesure.get("heat_alert_level") in NIVEAUX_ALERTE)
                    if args.alertes_seules and not alerte:
                        continue
                    mesure["is_alert"] = alerte
                    par_fichier[chemin_hdfs(mesure.get("country"), mesure.get("city"), "alerts.json")].append(mesure)
            for chemin, mesures in par_fichier.items():
                n = ajouter_lignes_json(hdfs, chemin, mesures)
                total += n
                print(f"  +{n:>4} -> {chemin}", flush=True)
            consommateur.commit()            # offsets validés seulement après l'écriture HDFS
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()
        print(f"{total} mesure(s) écrite(s) dans HDFS.")


if __name__ == "__main__":
    main()
