"""Exercice 2 - Consommateur Kafka : affiche en temps réel les messages d'un topic passé en argument.

    python ex02_consumer.py weather_stream                    # nouveaux messages seulement
    python ex02_consumer.py weather_stream --depuis-le-debut  # tout l'historique du topic, puis la suite
    python ex02_consumer.py weather_transformed --max 20      # s'arrête après 20 messages
"""
import argparse
import json
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer

from commun import KAFKA_BOOTSTRAP


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("topic", help="topic Kafka à lire")
    p.add_argument("--depuis-le-debut", action="store_true", help="relire le topic depuis le premier message")
    p.add_argument("--max", type=int, default=0, help="nombre de messages avant arrêt (0 = sans fin)")
    p.add_argument("--duree", type=int, default=0, help="durée maximale en secondes (0 = sans fin)")
    args = p.parse_args()

    consommateur = KafkaConsumer(
        args.topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest" if args.depuis_le_debut else "latest",
        enable_auto_commit=False,          # pas de groupe : chaque lancement lit de façon indépendante
        group_id=None,
        consumer_timeout_ms=1000,          # rend la main chaque seconde pour vérifier --duree
    )
    print(f"Écoute du topic '{args.topic}' sur {KAFKA_BOOTSTRAP} (Ctrl+C pour arrêter)", flush=True)

    debut, n = time.time(), 0
    try:
        while True:
            for msg in consommateur:
                n += 1
                horodatage = datetime.fromtimestamp(msg.timestamp / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                texte = msg.value.decode("utf-8", errors="replace")
                try:
                    texte = json.dumps(json.loads(texte), ensure_ascii=False)
                except ValueError:
                    pass
                cle = msg.key.decode("utf-8") if msg.key else "-"
                print(f"[{horodatage} UTC] p{msg.partition}@{msg.offset} clé={cle} {texte}", flush=True)
                if args.max and n >= args.max:
                    return
            if args.duree and time.time() - debut >= args.duree:
                return
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()
        print(f"{n} message(s) lu(s).")


if __name__ == "__main__":
    main()
