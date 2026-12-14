"""
crunch - 4 jobs sur les pages vues de Wikipédia FR (API RDD).

Usage (sur le cluster) :
    docker exec crunch-spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101

Argument 1 : le jour (AAAAMMJJ). Les fichiers lus sont
/work/data/pageviews/<jour>/pageviews-<jour>-HH0000.gz (24 fichiers).
Argument 2 (optionnel) : un autre dossier racine que /work/data/pageviews.
"""

import sys
from operator import add

from pyspark import SparkConf, SparkContext

RACINE_DEFAUT = "/work/data/pageviews"
PROJETS = {"fr", "fr.m"}  # Wikipédia FR desktop + mobile


def parser(ligne):
    """'fr.m Tour_Eiffel 231 0' -> [('Tour_Eiffel', 231)], ou [] si la ligne est exclue."""
    champs = ligne.split(" ")
    if len(champs) != 4:
        return []
    projet, page, vues, _ = champs
    if projet not in PROJETS:      # fr.b, fr.d, en, ... : autres projets
        return []
    if not page or page == "-":    # page '-' (et titre vide) exclus
        return []
    if ":" in page:                # Spécial:, Catégorie:, Fichier:, ...
        return []
    try:
        return [(page, int(vues))]
    except ValueError:
        return []


def nb_mots(titre):
    """Tour_Eiffel -> 2 (les morceaux vides dus à des '_' en trop ne comptent pas)."""
    return len([mot for mot in titre.split("_") if mot])


def fmt(n):
    """1234567 -> '1 234 567'"""
    return f"{n:,}".replace(",", " ")


def main():
    if len(sys.argv) < 2:
        sys.exit("usage : pages_fr.py AAAAMMJJ [dossier_racine]")
    jour = sys.argv[1]
    racine = sys.argv[2] if len(sys.argv) > 2 else RACINE_DEFAUT
    chemin = f"{racine}/{jour}/pageviews-{jour}-*.gz"

    # Le master n'est pas codé en dur : il vient de spark-submit --master
    # (ou de spark.master dans conf/spark-defaults.conf). Le mode local est refusé.
    sc = SparkContext(conf=SparkConf().setAppName(f"pages_fr {jour}"))
    sc.setLogLevel("WARN")
    if sc.master.startswith("local"):
        sc.stop()
        sys.exit(f"master '{sc.master}' refusé : soumettre au cluster "
                 "(--master spark://spark-master:7077)")

    # (titre, vues) pour chaque ligne gardée, toutes heures et desktop/mobile confondus
    lignes = sc.textFile(chemin)
    vues_brutes = lignes.flatMap(parser)

    # Un seul shuffle : total des vues par article (desktop + mobile + 24 h),
    # mis en cache car réutilisé par les 4 questions.
    vues_par_page = vues_brutes.reduceByKey(add).cache()

    # Q1 - nombre de pages distinctes vues sur les 24 heures
    q1 = vues_par_page.count()

    # Q2 - nombre total de vues sur ces pages
    q2 = vues_par_page.values().sum()

    # Q3 - top 10 des articles les plus vus
    q3 = vues_par_page.takeOrdered(10, key=lambda kv: (-kv[1], kv[0]))

    # Q4 - vues totales par nombre de mots du titre
    q4 = (vues_par_page
          .map(lambda kv: (nb_mots(kv[0]), kv[1]))
          .reduceByKey(add)
          .sortByKey()
          .collect())

    print()
    print("=" * 60)
    print(f" Wikipédia FR (fr + fr.m) - pages vues du {jour}")
    print(f" master : {sc.master}")
    print("=" * 60)
    print(f"Q1 - pages distinctes vues     : {fmt(q1):>15}")
    print(f"Q2 - vues au total             : {fmt(q2):>15}")
    print()
    print("Q3 - top 10 des articles les plus vus")
    for rang, (page, vues) in enumerate(q3, 1):
        print(f"  {rang:>2}. {page:<45} {fmt(vues):>12}")
    print()
    print("Q4 - vues totales par nombre de mots du titre")
    print(f"  {'mots':>4}  {'vues':>15}")
    for mots, vues in q4:
        print(f"  {mots:>4}  {fmt(vues):>15}")
    print("=" * 60)

    sc.stop()


if __name__ == "__main__":
    main()
