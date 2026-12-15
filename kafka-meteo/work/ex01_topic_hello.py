"""Exercice 1 - Crée le topic weather_stream et y envoie un message statique.

    python ex01_topic_hello.py                      # crée weather_stream + {"msg": "Hello Kafka"}
    python ex01_topic_hello.py --tous-les-topics    # crée aussi les topics des exercices suivants
"""
import argparse

from commun import KAFKA_BOOTSTRAP, TOPIC_STREAM, TOUS_LES_TOPICS, creer_topics, producteur_kafka


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--message", default='Hello Kafka', help="texte du message statique")
    p.add_argument("--tous-les-topics", action="store_true", help="crée tous les topics du TP")
    args = p.parse_args()

    topics = TOUS_LES_TOPICS if args.tous_les_topics else [TOPIC_STREAM]
    crees, existants = creer_topics(topics)
    print(f"Kafka {KAFKA_BOOTSTRAP} | topics créés : {crees or '-'} | déjà présents : {existants or '-'}")

    producteur = producteur_kafka()
    meta = producteur.send(TOPIC_STREAM, {"msg": args.message}).get(timeout=30)
    producteur.flush()
    producteur.close()
    print(f'Message {{"msg": "{args.message}"}} envoyé dans {meta.topic} '
          f"(partition {meta.partition}, offset {meta.offset})")


if __name__ == "__main__":
    main()
