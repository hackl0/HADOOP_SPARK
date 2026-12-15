"""Paramètres et fonctions partagés par tous les scripts du TP (Kafka, HDFS, Spark, Open-Meteo).

Les adresses par défaut sont celles du réseau docker-compose. Elles peuvent être changées
par variables d'environnement (KAFKA_BOOTSTRAP, WEBHDFS_URL, HDFS_URI, SPARK_MASTER...).
"""
import json
import os
import time
import unicodedata
import urllib.parse
import urllib.request

# --- Adresses -----------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://namenode:9870")   # écritures « fichier » (hdfs / WebHDFS)
HDFS_USER = os.environ.get("HDFS_USER", "root")
HDFS_URI = os.environ.get("HDFS_URI", "hdfs://namenode:9000")         # lectures / écritures Spark
SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
HDFS_RACINE = "/hdfs-data"

WORK = os.path.dirname(os.path.abspath(__file__))
CHECKPOINTS = os.environ.get("CHECKPOINTS", os.path.join(WORK, "checkpoints"))

# --- Topics Kafka -------------------------------------------------------------------------
TOPIC_STREAM = "weather_stream"            # mesures brutes Open-Meteo (ex. 1, 3, 6)
TOPIC_TRANSFORMED = "weather_transformed"  # mesures transformées + niveaux d'alerte (ex. 4)
TOPIC_AGREGATS = "weather_aggregates"      # agrégats par fenêtre glissante (ex. 5)
TOPIC_HISTORY = "weather_history_raw"      # séries horaires sur 10 ans (ex. 9)
TOPIC_RECORDS = "weather_records"          # records climatiques par ville (ex. 10)
TOPIC_ANOMALIES = "weather_anomalies"      # anomalies temps réel vs profil historique (ex. 13)
TOUS_LES_TOPICS = [TOPIC_STREAM, TOPIC_TRANSFORMED, TOPIC_AGREGATS, TOPIC_HISTORY,
                   TOPIC_RECORDS, TOPIC_ANOMALIES]

# --- Open-Meteo -----------------------------------------------------------------------------
URL_GEOCODING = "https://geocoding-api.open-meteo.com/v1/search"
URL_FORECAST = "https://api.open-meteo.com/v1/forecast"
URL_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
USER_AGENT = "tp-kafka-meteo/1.0 (exercice pedagogique)"

# --- Seuils d'alerte (ex. 4) ----------------------------------------------------------------
#   vent    : < 10 m/s level_0 | 10-20 m/s level_1 | > 20 m/s level_2
#   chaleur : < 25 °C  level_0 | 25-35 °C  level_1 | > 35 °C  level_2
VENT_SEUIL_1, VENT_SEUIL_2 = 10.0, 20.0
CHALEUR_SEUIL_1, CHALEUR_SEUIL_2 = 25.0, 35.0


def niveau_vent(ms):
    if ms is None:
        return None
    return "level_0" if ms < VENT_SEUIL_1 else "level_1" if ms <= VENT_SEUIL_2 else "level_2"


def niveau_chaleur(celsius):
    if celsius is None:
        return None
    return "level_0" if celsius < CHALEUR_SEUIL_1 else "level_1" if celsius <= CHALEUR_SEUIL_2 else "level_2"


# --- HTTP / Open-Meteo ------------------------------------------------------------------------
def http_json(url, params, timeout=120, essais=4):
    """GET JSON avec quelques nouvelles tentatives (l'API publique peut répondre 429 / 5xx)."""
    requete = urllib.request.Request(f"{url}?{urllib.parse.urlencode(params)}", headers={"User-Agent": USER_AGENT})
    for essai in range(1, essais + 1):
        try:
            with urllib.request.urlopen(requete, timeout=timeout) as r:
                return json.load(r)
        except Exception as e:                       # noqa: BLE001 - on retente puis on remonte l'erreur
            if essai == essais:
                raise
            attente = 5 * essai
            print(f"  appel Open-Meteo en échec ({e}), nouvel essai dans {attente} s")
            time.sleep(attente)


def _sans_accents(texte):
    return "".join(c for c in unicodedata.normalize("NFD", texte) if unicodedata.category(c) != "Mn").lower()


def geocoder(ville, pays=None):
    """Ville (+ pays : nom ou code ISO, ex. 'France' ou 'FR') -> coordonnées, via l'API geocoding."""
    for langue in ("fr", "en"):
        resultats = http_json(URL_GEOCODING, {"name": ville, "count": 20, "language": langue,
                                              "format": "json"}).get("results") or []
        if pays:
            p = _sans_accents(pays)
            resultats = [r for r in resultats
                         if p in (_sans_accents(r.get("country", "")), r.get("country_code", "").lower())]
        if resultats:
            r = resultats[0]
            if langue == "en":                       # on garde les noms français si possible
                fr = [x for x in http_json(URL_GEOCODING, {"name": ville, "count": 20, "language": "fr"})
                      .get("results") or [] if x.get("id") == r.get("id")]
                r = fr[0] if fr else r
            return {"city": r["name"], "country": r.get("country", r.get("country_code")),
                    "country_code": r.get("country_code"), "latitude": r["latitude"],
                    "longitude": r["longitude"], "timezone": r.get("timezone")}
    raise SystemExit(f"Ville introuvable : {ville} ({pays or 'pays non précisé'})")


# --- Kafka --------------------------------------------------------------------------------
def producteur_kafka(**options):
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP,
                         key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                         **options)


def creer_topics(noms, partitions=1):
    """Crée les topics qui n'existent pas encore (idempotent)."""
    from kafka.admin import KafkaAdminClient, NewTopic
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="tp-meteo-admin")
    try:
        existants = set(admin.list_topics())
        nouveaux = [NewTopic(n, num_partitions=partitions, replication_factor=1) for n in noms if n not in existants]
        if nouveaux:
            admin.create_topics(nouveaux)
        return [t.name for t in nouveaux], sorted(existants & set(noms))
    finally:
        admin.close()


# --- HDFS ---------------------------------------------------------------------------------
def segment(nom):
    """Nom de ville / pays -> segment de chemin HDFS sûr : 'Saint-Étienne' -> 'Saint-Etienne'."""
    nom = unicodedata.normalize("NFD", nom or "inconnu")
    nom = "".join(c for c in nom if unicodedata.category(c) != "Mn")
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in nom.strip()) or "inconnu"


def chemin_hdfs(pays, ville, *suite):
    """/hdfs-data/{country}/{city}/..."""
    return "/".join([HDFS_RACINE, segment(pays), segment(ville), *suite])


def uri_hdfs(chemin):
    """Chemin HDFS -> URI complète pour Spark (hdfs://namenode:9000/hdfs-data/...)."""
    return HDFS_URI.rstrip("/") + chemin


def client_hdfs():
    from hdfs import InsecureClient
    return InsecureClient(WEBHDFS_URL, user=HDFS_USER)


def ajouter_lignes_json(client, chemin, enregistrements):
    """Ajoute des objets JSON (un par ligne) à un fichier HDFS, en le créant si besoin.

    Le cluster n'a qu'UN datanode : un fichier créé avec la réplication par défaut (3) ne peut pas
    recevoir d'APPEND (« Failed to replace a bad datanode on the existing pipeline… »). Les fichiers
    sont donc créés en réplication 1, et ramenés à 1 s'ils existent déjà. En dernier recours, le
    fichier est relu puis réécrit en entier.
    """
    from hdfs.util import HdfsError
    if not enregistrements:
        return 0
    donnees = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in enregistrements)
    statut = client.status(chemin, strict=False)
    if statut is None:
        # CREATE crée aussi les dossiers parents
        client.write(chemin, donnees, encoding="utf-8", replication=1)
        return len(enregistrements)
    if statut.get("replication", 1) > 1:
        client.set_replication(chemin, 1)
    try:
        client.write(chemin, donnees, encoding="utf-8", append=True)
    except HdfsError as erreur:
        print(f"  (append refusé sur {chemin} : {str(erreur)[:80]}… -> réécriture complète)", flush=True)
        with client.read(chemin, encoding="utf-8") as lecteur:
            existant = lecteur.read()
        client.write(chemin, existant + donnees, encoding="utf-8", overwrite=True, replication=1)
    return len(enregistrements)


def ecrire_json(client, chemin, objet):
    """Écrit (ou remplace) un document JSON dans HDFS."""
    client.write(chemin, json.dumps(objet, ensure_ascii=False, indent=2, default=str),
                 encoding="utf-8", overwrite=True)


# --- Spark --------------------------------------------------------------------------------
def session_spark(nom, **config):
    """Session Spark sur le cluster standalone (jamais en local).

    - master : spark://spark-master:7077 (ou --master de spark-submit / SPARK_MASTER)
    - spark.cores.max = 1 : le worker a 2 cœurs, ce qui permet de faire tourner deux applications
      en parallèle (le flux de l'ex. 4 + un autre job). Sans cette limite, la 1re application
      prend tous les cœurs et la suivante attend indéfiniment.
    - spark.sql.shuffle.partitions = 4 : petits volumes, évite 200 tâches par micro-batch.
    """
    from pyspark.sql import SparkSession
    constructeur = (SparkSession.builder.appName(nom)
                    .master(SPARK_MASTER)
                    .config("spark.cores.max", os.environ.get("SPARK_CORES_MAX", "1"))
                    .config("spark.sql.shuffle.partitions", "4")
                    .config("spark.sql.session.timeZone", "UTC")
                    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true"))
    for cle, valeur in config.items():
        constructeur = constructeur.config(cle, valeur)
    spark = constructeur.getOrCreate()
    sc = spark.sparkContext
    if sc.master.startswith("local"):
        spark.stop()
        raise SystemExit(f"master '{sc.master}' refusé : le job doit tourner sur le cluster ({SPARK_MASTER})")
    sc.setLogLevel("WARN")
    print(f"[spark] {nom} | master : {sc.master} | application : {sc.applicationId}", flush=True)
    return spark


def col_niveau_vent(colonne):
    from pyspark.sql import functions as F
    c = F.col(colonne) if isinstance(colonne, str) else colonne
    return (F.when(c.isNull(), F.lit(None)).when(c < VENT_SEUIL_1, "level_0")
            .when(c <= VENT_SEUIL_2, "level_1").otherwise("level_2"))


def col_niveau_chaleur(colonne):
    from pyspark.sql import functions as F
    c = F.col(colonne) if isinstance(colonne, str) else colonne
    return (F.when(c.isNull(), F.lit(None)).when(c < CHALEUR_SEUIL_1, "level_0")
            .when(c <= CHALEUR_SEUIL_2, "level_1").otherwise("level_2"))


def lire_kafka_batch(spark, topic):
    """Tout le contenu actuel d'un topic (lecture batch, du début à la fin)."""
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())


def schema_transforme():
    """Schéma des messages JSON du topic weather_transformed (sortie de l'ex. 4)."""
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("event_time", T.TimestampType()),
        T.StructField("measure_time", T.TimestampType()),
        T.StructField("city", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("country_code", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
        T.StructField("source", T.StringType()),
        T.StructField("temperature", T.DoubleType()),
        T.StructField("windspeed", T.DoubleType()),
        T.StructField("wind_gusts", T.DoubleType()),
        T.StructField("wind_direction", T.DoubleType()),
        T.StructField("humidity", T.DoubleType()),
        T.StructField("precipitation", T.DoubleType()),
        T.StructField("weather_code", T.IntegerType()),
        T.StructField("wind_alert_level", T.StringType()),
        T.StructField("heat_alert_level", T.StringType()),
    ])


def schema_historique():
    """Schéma d'un enregistrement horaire de weather_history_raw (ex. 9)."""
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("city", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("country_code", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
        T.StructField("timezone", T.StringType()),
        T.StructField("time", T.StringType()),            # heure locale de la ville, ex. 2016-01-01T00:00
        T.StructField("temperature_2m", T.DoubleType()),
        T.StructField("relative_humidity_2m", T.DoubleType()),
        T.StructField("precipitation", T.DoubleType()),
        T.StructField("weather_code", T.IntegerType()),
        T.StructField("wind_speed_10m", T.DoubleType()),
        T.StructField("wind_direction_10m", T.DoubleType()),
        T.StructField("wind_gusts_10m", T.DoubleType()),
    ])


def lire_historique(spark):
    """Toutes les séries horaires sauvegardées par l'ex. 9 (toutes villes), avec ts / jour / mois."""
    from pyspark.sql import functions as F
    h = spark.read.schema(schema_historique()).json(uri_hdfs(f"{HDFS_RACINE}/*/*/weather_history_raw"))
    return (h.withColumn("ts", F.to_timestamp("time"))            # heure locale de la ville
             .withColumn("jour", F.to_date("ts"))
             .withColumn("annee", F.year("ts"))
             .withColumn("mois", F.month("ts")))


# Libellés des codes météo WMO utilisés par Open-Meteo
CODES_WMO = {
    0: "Ciel dégagé", 1: "Peu nuageux", 2: "Partiellement nuageux", 3: "Couvert", 45: "Brouillard",
    48: "Brouillard givrant", 51: "Bruine légère", 53: "Bruine", 55: "Bruine dense",
    56: "Bruine verglaçante", 57: "Bruine verglaçante dense", 61: "Pluie faible", 63: "Pluie",
    65: "Pluie forte", 66: "Pluie verglaçante", 67: "Pluie verglaçante forte", 71: "Neige faible",
    73: "Neige", 75: "Neige forte", 77: "Grains de neige", 80: "Averses faibles", 81: "Averses",
    82: "Averses violentes", 85: "Averses de neige", 86: "Averses de neige fortes", 95: "Orage",
    96: "Orage avec grêle", 99: "Orage avec forte grêle",
}
