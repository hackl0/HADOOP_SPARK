# crunch : 4 jobs sur les pages vues de Wikipédia FR

TP Hadoop / Spark (IPSSI). Il s'agit d'un job **PySpark (API RDD)** qui lit les pages vues horaires de Wikipédia FR
du **1er novembre 2026** et répond à 4 questions. Le job est soumis au cluster Spark standalone
lancé avec Docker (pas de `local[*]`).

**Rendu : [`jobs/pages_fr.py`](jobs/pages_fr.py)**

## Arborescence

```
wikipedia/
├── jobs/pages_fr.py            # le job (rendu)
├── telecharger.py              # télécharge les 24 fichiers horaires (fourni)
├── docker-compose.yml          # cluster : 1 master, 2 workers, history, prometheus, cadvisor, grafana (fourni)
├── conf/
│   ├── spark-defaults.conf     # master du cluster, event log -> Spark History, métriques
│   └── metrics.properties      # sink Prometheus du master et des workers
├── prometheus/prometheus.yml   # cibles : cadvisor, spark master, spark workers
├── grafana/provisioning/       # datasource Prometheus provisionnée automatiquement
├── data/                       # non versionné (~1 Go), voir étape 1
│   ├── pageviews/20261101/     # 24 fichiers .gz
│   └── spark-events/           # historique des applications Spark
└── 4 jobs crunch.docx          # énoncé
```

## Lancer le TP

Prérequis : Docker (avec Compose v2) et Python 3.

```bash
cd wikipedia

# 1. Données : 24 fichiers horaires du 1er novembre 2026 (~1 Go) -> data/pageviews/20261101/
python3 telecharger.py 20261101

# 2. Dossier de l'historique Spark : les conteneurs tournent avec l'utilisateur « spark » (uid 185)
mkdir -p data/spark-events && chmod 777 data/spark-events

# 3. Cluster
docker compose up -d

# 4. Soumission du job au master
docker exec crunch-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101

# 5. Arrêt
docker compose down
```

> Note : l'énoncé mentionne `docker-compose.1w.yml`, mais le fichier fourni est `docker-compose.yml`
> (2 workers). Les commandes ci-dessus utilisent ce dernier.

| Interface | URL |
|---|---|
| Spark master | http://localhost:8080 |
| Spark UI (application en cours) | http://localhost:4040 |
| Spark History (applications terminées) | http://localhost:18080 |
| Prometheus | http://localhost:9090 |
| Grafana (admin / admin) | http://localhost:3000 |

## Le job

### Soumission au master (pas de `local[*]`)

- Le master est donné par `--master spark://spark-master:7077` au moment du `spark-submit`.
- `conf/spark-defaults.conf` définit aussi `spark.master spark://spark-master:7077`, ce qui garantit
  la soumission au cluster même si `--master` est oublié.
- Le job vérifie `sc.master` au démarrage : s'il commence par `local`, il s'arrête avec une erreur.
- Le master utilisé est affiché en tête des résultats.

### Filtrage

Chaque ligne est de la forme `projet page vues 0`, par exemple `fr.m Tour_Eiffel 231 0`. Une ligne n'est gardée que si :

- le projet est `fr` (desktop) ou `fr.m` (mobile), ce qui exclut `fr.b`, `fr.d`, etc. ;
- la page n'est pas `-` (ni un titre vide) ;
- le titre ne contient pas `:`, ce qui exclut `Spécial:`, `Catégorie:`, `Fichier:`, etc. ;
- la ligne a bien 4 champs et un nombre de vues entier (les lignes mal formées sont ignorées).

### Pipeline RDD

```
textFile(24 .gz) ─ flatMap(parser) ─► (titre, vues)
                 ─ reduceByKey(add) ─► (titre, vues totales)  [cache]
                        ├─ count()                                  → Q1
                        ├─ values().sum()                           → Q2
                        ├─ takeOrdered(10, -vues)                   → Q3
                        └─ map(nb_mots, vues).reduceByKey(add)      → Q4
```

- **Un seul shuffle principal.** Le `reduceByKey` additionne les vues d'un article sur le desktop, le
  mobile et les 24 heures. Le résultat est mis en cache car les 4 questions en partent.
- **Q1** compte les titres distincts : un article vu sur desktop et sur mobile compte une seule fois.
- **Q3** utilise `takeOrdered` (top-k par partition puis fusion), ce qui évite de trier tout le RDD.
- **Q4** compte les mots séparés par `_` (`Tour_Eiffel` = 2 mots). Les morceaux vides dus à des
  `_` doublés ou en bordure ne sont pas comptés.
- Les fichiers gzip ne sont pas découpables : Spark crée une partition par fichier, soit 24 tâches
  par étape de lecture, réparties sur les 2 workers.

## Résultats (1er novembre 2026)

Sortie du job (`spark-submit ... pages_fr.py 20261101`) :

```
============================================================
 Wikipédia FR (fr + fr.m) - pages vues du 20261101
============================================================
Q1 - pages distinctes vues     :       1 208 051
Q2 - vues au total             :      17 403 080

Q3 - top 10 des articles les plus vus
   1. Florence_Arthaud                                   371 289
   2. Olivier_de_Kersauson                                57 441
   3. Vianney                                             40 305
   4. Flo_(film)                                          37 461
   5. Gabby_Williams                                      33 661
   6. Route_du_Rhum                                       33 596
   7. Laurent_Bourgnon                                    32 463
   8. Rebecca_(film,_1940)                                31 640
   9. Christine_Lagarde                                   25 547
  10. Stéphane_Caillard                                   24 647

Q4 - vues totales par nombre de mots du titre
  mots             vues
     1        2 601 472
     2        9 365 849
     3        2 649 563
     4        1 270 838
     5          770 307
     6          336 671
     7          194 321
     8           86 121
     9           73 708
    10           24 422
    11           16 481
    12            5 888
    13            3 612
    14            1 817
    15              834
    16              450
    17              354
    18               99
    19               63
    20               34
    21               26
    22               20
    23               20
    24                5
    25                4
    26               68
    27               19
    29                6
    30                2
    31                1
    32                2
    33                2
    36                1
============================================================
```

En résumé :

- **Q1** : 1 208 051 pages distinctes ;
- **Q2** : 17 403 080 vues au total ;
- **Q3** : `Florence_Arthaud` arrive très largement en tête (371 289 vues), loin devant
  `Olivier_de_Kersauson` (57 441) ;
- **Q4** : les titres de **2 mots** concentrent le plus de vues (9,4 M, soit plus de la moitié),
  puis ceux de 3 mots et de 1 mot (2,6 M chacun). Au-delà, les vues décroissent rapidement.

Vérification de Q3 : https://pageviews.wmcloud.org/topviews/ (projet fr.wikipedia.org, 1er novembre 2026).
Topviews retire quelques pages supplémentaires, donc de petits écarts sont normaux.
