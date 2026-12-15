# TP Kafka : météo en temps réel (Kafka, Spark Structured Streaming, HDFS)

Ce TP met en place une chaîne de traitement de la météo, en deux parties :

- **Temps réel (speed layer)** : des producteurs Python interrogent l'API Open-Meteo et publient dans Kafka. Spark Structured Streaming calcule les niveaux d'alerte, les agrégats sur fenêtres glissantes et les anomalies. Les résultats vont dans Kafka et dans HDFS.
- **Historique (batch layer)** : 10 ans de données horaires (API archive) passent par Kafka puis HDFS. Spark calcule ensuite les records, le profil saisonnier et le profil enrichi et validé.
- **Restitution** : un notebook de visualisations (ex. 8) et un dashboard web (ex. 13 bis).

**Tous les jobs Spark s'exécutent sur le cluster standalone `spark://spark-master:7077`, jamais en local.**

- Les commandes passent toutes `--master spark://spark-master:7077`.
- `session_spark()` dans [work/commun.py](work/commun.py) fixe aussi ce master et **refuse `local`** : un job lancé en local s'arrête avec une erreur.
- Au démarrage, chaque job affiche le master utilisé et l'id de l'application. On peut la retrouver sur http://localhost:8080.

---

## 1. Architecture

```
 Open-Meteo (forecast + geocoding)                      Open-Meteo (archive, 10 ans)
          │ current_weather.py (ex. 3 et 6)                      │ ex09_history_producer.py
          ▼                                                      ▼
   [weather_stream] ──► ex04_transform.py (Spark) ──► [weather_transformed]    [weather_history_raw]
                                                       │      │      │                  │ ex09_history_to_hdfs.py (Spark)
            ex05_aggregates.py (Spark, fenêtres) ◄─────┘      │      │                  ▼
                   │                                          │      │      HDFS …/weather_history_raw/
                   ▼                                          │      │          │ ex10 / ex11 / ex12 (Spark batch)
           [weather_aggregates]                               │      │          ▼
                                 ex07_hdfs_alerts.py ◄────────┘      │   [weather_records]  HDFS …/weather_records/
                                   │                                 │   HDFS …/seasonal_profile/
                                   ▼                                 │   HDFS …/seasonal_profile_enriched/{year}/profile.json
                 HDFS /hdfs-data/{country}/{city}/alerts.json        │          │
                                   │                                 ▼          ▼
                     ex08_visualisations.ipynb          ex13_anomalies.py (Spark : flux ⨝ profil)
                                                                     │
                                                  [weather_anomalies] + HDFS …/anomalies/{year}/{month}/anomalies.json

                    Dashboard web (ex. 13 bis) : lit les topics Kafka et les fichiers HDFS
```

`[...]` = topic Kafka. Tous les chemins HDFS commencent par `/hdfs-data/{country}/{city}/`. Les accents sont retirés des noms de dossier (Norvège devient `Norvege`).

| Service | Rôle | Accès depuis le PC |
|---|---|---|
| `kafka` | broker Kafka 3.9.1 (KRaft) | `localhost:9094` (`kafka:9092` dans les conteneurs) |
| `namenode`, `datanode` | HDFS (Hadoop 3.2.1) | http://localhost:9870 |
| `spark-master` | master Spark standalone | http://localhost:8080 (`spark://spark-master:7077`) |
| `spark-worker` | worker Spark (2 cœurs, 4 Go) | — |
| `pyspark_notebook` | **driver** des jobs + JupyterLab | http://localhost:8888, Spark UI http://localhost:4040 |
| `dashboard` | frontend web de l'ex. 13 bis | http://localhost:8050 |

---

## 2. Démarrage

Prérequis : Docker et Docker Compose, et un accès Internet pour l'API Open-Meteo.

```bash
cd kafka-meteo
chmod -R a+rwX work              # les conteneurs Spark tournent en uid 1000 (jovyan) et écrivent dans work/checkpoints
docker compose up -d --build     # 1re fois : ~5 min (construction de l'image Spark + connecteur Kafka)
docker compose ps                # tous les services doivent être "Up"
```

Toutes les commandes suivantes s'exécutent **dans le conteneur `pyspark_notebook`**, depuis `/home/jovyan`. C'est ce conteneur qui sert de driver Spark : les executors tournent sur `spark-worker`. Pour alléger l'écriture, on définit deux raccourcis dans le terminal du PC :

```bash
alias meteo='docker exec -it pyspark_notebook python'
alias meteo-spark='docker exec -it pyspark_notebook spark-submit --master spark://spark-master:7077'
```

**Avec 2 cœurs au total sur le worker, deux applications Spark peuvent tourner en même temps**, car chaque job est limité à 1 cœur (`spark.cores.max=1`).

- `ex04_transform.py` doit rester lancé en continu.
- Les autres jobs Spark (ex05, ex09, ex10 à ex13 et le notebook ex08) se lancent **un à la fois** à côté de lui.
- Un job lancé alors que les 2 cœurs sont pris reste en `WAITING` sur http://localhost:8080 jusqu'à ce qu'un cœur se libère.

---

## 3. Exercices : commandes et résultats

Il faut ouvrir plusieurs terminaux, car les producteurs et les jobs de streaming tournent en continu (Ctrl+C pour les arrêter).

### Exercice 1 : topic `weather_stream` et message statique

```bash
meteo work/ex01_topic_hello.py                     # crée weather_stream et envoie {"msg": "Hello Kafka"}
meteo work/ex01_topic_hello.py --tous-les-topics   # crée aussi les topics des exercices suivants
```

Le même résultat s'obtient avec les outils Kafka seuls :

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_stream
echo '{"msg": "Hello Kafka"}' | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic weather_stream
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

### Exercice 2 : consommateur Kafka ([ex02_consumer.py](work/ex02_consumer.py))

```bash
meteo work/ex02_consumer.py weather_stream --depuis-le-debut   # tout le topic, puis les nouveaux messages en direct
meteo work/ex02_consumer.py weather_transformed                # n'importe quel topic passé en argument
```

Chaque message s'affiche avec son horodatage, sa partition, son offset, sa clé et son JSON indenté. Options : `--max N` et `--duree S`.

### Exercices 3 et 6 : producteur `current_weather` ([current_weather.py](work/current_weather.py))

```bash
meteo work/current_weather.py 48.8566 2.3522                                  # ex. 3 : latitude longitude
meteo work/current_weather.py --city Paris --country France                   # ex. 6 : ville + pays (geocoding)
meteo work/current_weather.py --city Paris --country France --city Madrid --country Espagne --city Oslo --country Norvège
```

- Le producteur fait un relevé toutes les 60 s (`--interval`), sans fin par défaut (`--iterations N` pour s'arrêter).
- Le geocoding Open-Meteo retrouve la latitude et la longitude de la ville. Le pays peut être donné par son nom ou son code ISO (`NO`).
- Chaque message contient `city`, `country`, `lat`, `lon`, `fetched_at` (UTC), le bloc `current` d'Open-Meteo (température, vent, `weather_code`…) et les unités. La clé Kafka est la ville.

### Exercice 4 : transformation Spark ([ex04_transform.py](work/ex04_transform.py)), à laisser tourner

```bash
meteo-spark work/ex04_transform.py --depuis-le-debut --console
```

Le job lit `weather_stream` et écrit dans `weather_transformed` :

- `event_time`, `temperature` (°C), `windspeed` (**m/s**, converti depuis les km/h d'Open-Meteo), `wind_alert_level`, `heat_alert_level` ;
- les seuils de l'énoncé :

  | Niveau | Vent | Chaleur |
  |---|---|---|
  | level_0 | < 10 m/s | < 25 °C |
  | level_1 | 10 à 20 m/s | 25 à 35 °C |
  | level_2 | > 20 m/s | > 35 °C |

- les colonnes city, country, weather_code… sont conservées pour les exercices suivants ;
- les messages sans mesure (comme le « Hello Kafka » de l'ex. 1) sont ignorés.

Le checkpoint est dans `work/checkpoints/ex04_transform` : au redémarrage, le job reprend où il s'était arrêté.

### Exercice 5 : agrégats sur fenêtre glissante ([ex05_aggregates.py](work/ex05_aggregates.py))

```bash
meteo-spark work/ex05_aggregates.py                                             # fenêtre 5 min, glissement 1 min
meteo-spark work/ex05_aggregates.py --fenetre "1 minute" --glissement "30 seconds"
```

Trois requêtes tournent en parallèle sur `weather_transformed`, avec un watermark de 2 minutes :

1. le nombre d'alertes level_1 et level_2 par type (vent ou chaleur) ;
2. la température moyenne, minimale et maximale par ville ;
3. le total des alertes par ville et par pays.

Chaque fenêtre mise à jour s'affiche sous forme de tableau. Elle est aussi publiée dans le topic `weather_aggregates`, que lit le dashboard.

### Exercice 7 : sauvegarde des alertes dans HDFS ([ex07_hdfs_alerts.py](work/ex07_hdfs_alerts.py))

```bash
meteo work/ex07_hdfs_alerts.py                    # toutes les mesures transformées, avec leur niveau d'alerte
meteo work/ex07_hdfs_alerts.py --alertes-seules   # seulement les mesures en level_1 / level_2
```

- Le consommateur Kafka (groupe `hdfs-alerts`) ajoute les messages en JSON Lines dans `/hdfs-data/{country}/{city}/alerts.json`, via WebHDFS : création du fichier, puis ajout à la fin.
- L'offset Kafka n'est validé qu'**après** l'écriture HDFS : aucune perte si le programme s'arrête.

```bash
docker exec namenode hdfs dfs -ls -R /hdfs-data
docker exec namenode hdfs dfs -cat /hdfs-data/France/Paris/alerts.json | tail -3
```

### Exercice 8 : visualisations ([ex08_visualisations.ipynb](work/ex08_visualisations.ipynb))

Ouvrir http://localhost:8888, puis `work/ex08_visualisations.ipynb`, puis *Run All*. On peut aussi l'exécuter en ligne de commande :

```bash
docker exec pyspark_notebook jupyter nbconvert --to notebook --execute --inplace work/ex08_visualisations.ipynb
```

Spark (sur le cluster) lit tous les `alerts.json` et produit quatre graphiques :

1. la température dans le temps, avec les seuils 25 et 35 °C ;
2. le vent dans le temps, avec les seuils 10 et 20 m/s ;
3. le nombre d'alertes par niveau, pour le vent et la chaleur ;
4. le code météo WMO le plus fréquent par pays, avec son libellé.

La dernière cellule appelle `spark.stop()` pour libérer le cœur.

### Exercice 9 : 10 ans d'historique ([ex09_history_producer.py](work/ex09_history_producer.py), [ex09_history_to_hdfs.py](work/ex09_history_to_hdfs.py))

```bash
meteo work/ex09_history_producer.py --city Paris --country France          # 2016-01-01 → 2025-12-31 par défaut
meteo work/ex09_history_producer.py --city Marseille --country France
meteo-spark work/ex09_history_to_hdfs.py
```

1. Le producteur appelle l'API archive une fois par an. Il récupère les données horaires : température, humidité, précipitations, `weather_code`, vent et rafales en m/s, direction. Il envoie **une heure par message** dans `weather_history_raw`, soit environ 87 700 messages par ville, avec la clé `pays/ville`.
2. Le job Spark relit le topic, supprime les doublons (un relancement du producteur n'en crée donc pas) et écrit `/hdfs-data/{country}/{city}/weather_history_raw/` en JSON.

### Exercice 10 : records climatiques ([ex10_records.py](work/ex10_records.py))

```bash
meteo-spark work/ex10_records.py
meteo work/ex02_consumer.py weather_records --depuis-le-debut --max 5
```

Le job calcule, par ville :

- le jour le plus chaud et le jour le plus froid ;
- la rafale de vent la plus forte (m/s et km/h) ;
- la période la plus pluvieuse : 7 jours glissants, avec en plus le jour et le mois les plus pluvieux.

Les résultats partent dans le topic `weather_records` et dans `/hdfs-data/{country}/{city}/weather_records/records.json`.

### Exercice 11 : profil saisonnier ([ex11_seasonal_profile.py](work/ex11_seasonal_profile.py))

```bash
meteo-spark work/ex11_seasonal_profile.py
```

Le job produit, par ville et par mois : `temp_mean`, `wind_mean` et `alert_probability`. Cette dernière est la part des heures en level_1 ou plus, avec les seuils de l'ex. 4 ; son détail vent et chaleur est aussi fourni. Sortie : `/hdfs-data/{country}/{city}/seasonal_profile/`.

### Exercice 12 : validation et enrichissement ([ex12_profile_enriched.py](work/ex12_profile_enriched.py))

```bash
meteo-spark work/ex12_profile_enriched.py
docker exec namenode hdfs dfs -cat /hdfs-data/France/Paris/seasonal_profile_enriched/2025/profile.json | head -40
```

- **Validation** :
  - présence des 12 mois (`missing_months`) ;
  - valeurs manquantes dans le profil et dans les données horaires ;
  - valeurs hors bornes réalistes : température entre -50 et +60 °C, vent entre 0 et 60 m/s. Les valeurs hors bornes sont comptées puis exclues des statistiques.
- **Enrichissement**, par mois, pour la température et pour le vent : écart-type, min, max, médiane, Q25 et Q75.
- Sortie : `/hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json`. Il y a un document par ville, avec un bloc `validation` et les 12 mois.

### Exercice 13 : détection d'anomalies, batch contre temps réel ([ex13_anomalies.py](work/ex13_anomalies.py))

```bash
meteo-spark work/ex13_anomalies.py                     # pendant que ex04 et current_weather tournent
meteo work/ex02_consumer.py weather_anomalies
```

Le flux `weather_transformed` est joint au profil enrichi le plus récent (ex. 12). La jointure se fait sur `{country, city, month}`, le mois étant celui de `event_time`. Trois règles s'appliquent :

| variable | règle | `anomaly_type` |
|---|---|---|
| temperature | écart à `temp_mean` du mois > 5 °C (`--seuil-temperature`) | `heat_wave` / `cold_wave` |
| windspeed | vent > `wind_mean` + 2·`wind_std` (`--sigma-vent`) | `wind_storm` |
| alert | \|alerte observée (1 ou 0) − `alert_probability`\| ≥ 0.9 (`--ecart-alerte`) | `unexpected_alert` / `missing_alert` |

- Chaque anomalie contient `is_anomaly`, `anomaly_type`, `event_time`, `city`, `country`, `variable`, `observed_value` et `expected_value`, avec en plus `threshold` et `deviation`.
- Elle est publiée dans le topic `weather_anomalies` et ajoutée à `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.
- Seules les villes qui ont un profil (ex. 9 à 12) peuvent être comparées.

### Exercice 13 bis : dashboard web ([work/frontend/](work/frontend/))

Ouvrir http://localhost:8050. Le service `dashboard` démarre avec `docker compose up`. Le dashboard a 5 onglets, rafraîchis toutes les 15 s :

1. **Temps réel** : indicateurs par ville, température et vent avec les seuils, alertes par niveau (`weather_transformed`) ;
2. **Agrégats** : fenêtres glissantes de l'ex. 5 (`weather_aggregates`) ;
3. **Historique** : records (ex. 10), profil saisonnier avec la bande Q25–Q75 et probabilité d'alerte par mois (ex. 11 et 12), validation du profil ;
4. **Temps réel vs profil** : mesures du jour comparées à la normale du mois ±5 °C et au seuil de vent ;
5. **Anomalies** : tableau et chronologie (`weather_anomalies`).

Le serveur ([app.py](work/frontend/app.py)) utilise uniquement la bibliothèque standard Python, kafka-python et hdfs. Il lit les derniers messages des topics et les fichiers HDFS ; il ne consomme pas de cœur Spark.

---

## 4. Scénario de démonstration complet

Une démonstration complète demande 6 terminaux :

| Terminal | Commande | Rôle |
|---|---|---|
| 1 | `meteo work/ex01_topic_hello.py --tous-les-topics` | crée les topics (à lancer en premier) |
| 2 | `meteo work/current_weather.py --city Paris --country France --city Madrid --country Espagne --city Oslo --country Norvège` | flux réel |
| 3 | `meteo-spark work/ex04_transform.py --depuis-le-debut` | transformation, 1er cœur |
| 4 | `meteo work/ex07_hdfs_alerts.py` | sauvegarde HDFS |
| 5 | `meteo work/ex09_history_producer.py --city Paris --country France` (et `Marseille`), puis `meteo-spark` sur ex09_history_to_hdfs.py, ex10_records.py, ex11_seasonal_profile.py et ex12_profile_enriched.py, l'un après l'autre | historique |
| 6 | `meteo-spark work/ex13_anomalies.py`, ou à la place `meteo-spark work/ex05_aggregates.py` | 2e cœur |

Ouvrir ensuite le notebook ex08 et le dashboard.

En hiver, la météo réelle déclenche rarement des alertes. Pour la démonstration, [simulate_weather.py](work/simulate_weather.py) est un outil hors énoncé qui injecte des mesures **simulées** dans `weather_stream`. Ces messages portent `source: "simulation"` pour rester identifiables.

```bash
meteo work/simulate_weather.py --city Paris --country France --scenario canicule --n 5   # ≈ 38 °C : chaleur level_2
meteo work/simulate_weather.py --city Lyon --country France --scenario tempete --n 5     # ≈ 90 km/h : vent level_2
# scénarios : canicule, chaleur, tempete, coup_de_vent, froid, normal
```

---

## 5. Choix d'interprétation

- **Unités du vent** : Open-Meteo renvoie `current.wind_speed_10m` en km/h, alors que les seuils de l'énoncé sont en m/s. Spark convertit (÷ 3,6) en lisant l'unité dans `current_units`. L'archive (ex. 9) est demandée directement en m/s.
- **`event_time`** : l'heure UTC du relevé (`fetched_at`). L'heure de mesure Open-Meteo, arrondie au quart d'heure, est gardée dans `measure_time`.
- **ex. 7, `alerts.json`** : par défaut toutes les mesures transformées sont stockées, avec leur niveau d'alerte, car les graphiques de l'ex. 8 ont besoin de toute la série de températures. `--alertes-seules` ne garde que les alertes.
- **ex. 11, `alert_probability`** : la probabilité qu'une heure du mois soit en alerte level_1 ou plus, vent ou chaleur, avec les mêmes seuils que l'ex. 4.
- **ex. 12, `{year}`** : la dernière année de la période de référence (2025 pour 2016–2025). Les statistiques de dispersion sont calculées sur les valeurs horaires valides (`stddev_samp`, quantiles exacts avec `percentile`).
- **ex. 13, règle de fréquence d'alerte** : chaque mesure temps réel est comparée à la probabilité historique d'alerte du mois. On signale une alerte observée alors que la probabilité est inférieure à 10 % (`unexpected_alert`), et l'absence d'alerte alors que la probabilité dépasse 90 % (`missing_alert`).
- **Cœurs Spark** : `spark.cores.max=1` et `spark.sql.shuffle.partitions=4` permettent à deux applications de partager le worker de 2 cœurs.

## 6. Exemple de résultats (Paris et Marseille, 2016–2025)

Records (ex. 10) :

| | Paris | Marseille |
|---|---|---|
| Jour le plus chaud | 40,7 °C le 25/07/2019 | 36,9 °C le 04/07/2025 |
| Jour le plus froid | -10,2 °C le 08/02/2018 | -1,6 °C le 27/02/2018 |
| Plus forte rafale | 28,8 m/s (104 km/h) le 03/01/2018 | 32,5 m/s (117 km/h) le 04/03/2017 |
| Période la plus pluvieuse | 93,7 mm du 27/05 au 02/06/2016 | 141,8 mm du 18/10 au 24/10/2019 |

Validation (ex. 12) : pour les deux villes, les 12 mois sont présents, avec 0 valeur manquante et 0 valeur hors bornes sur 87 672 heures.

Anomalies (ex. 13) : avec un profil de décembre à Paris de `temp_mean` = 5,9 °C, une mesure réelle de 11,3 °C donne `heat_wave` (écart de +5,4 °C). Une canicule simulée à 38 °C donne `heat_wave` et `unexpected_alert`.

## 7. Contenu du dossier

| Fichier | Rôle |
|---|---|
| [docker-compose.yml](docker-compose.yml), [docker/Dockerfile](docker/Dockerfile), [hadoop.env](hadoop.env) | stack fournie, avec en plus le service `dashboard` |
| [work/commun.py](work/commun.py) | configuration (Kafka, HDFS, master Spark), seuils, geocoding, écriture HDFS, `session_spark()` qui refuse `local` |
| `work/ex01` à `work/ex13`, [work/current_weather.py](work/current_weather.py) | un script par exercice (voir ci-dessus) |
| [work/simulate_weather.py](work/simulate_weather.py) | injection de mesures simulées (démonstration) |
| [work/frontend/](work/frontend/) | dashboard web (ex. 13 bis) |
| `work/checkpoints/`, `work/logs/` | checkpoints Spark Streaming, ignorés par git |

## 8. Dépannage

| Symptôme | Solution |
|---|---|
| `Permission denied` sur `work/checkpoints` | `chmod -R a+rwX work` sur le PC |
| Un job reste en `WAITING` sur http://localhost:8080 | les 2 cœurs sont pris : arrêter un job (Ctrl+C) ou le notebook |
| Repartir de zéro sur un flux | arrêter le job, puis `rm -rf work/checkpoints/ex04_transform` (ou `ex05_*`, `ex13_anomalies`) |
| Tout réinitialiser, y compris HDFS et Kafka | `docker compose down -v`, puis `rm -rf work/checkpoints/ex*` |
| `Ville introuvable` | préciser le pays, en nom français ou en code ISO : `--country Espagne` ou `--country ES` |
