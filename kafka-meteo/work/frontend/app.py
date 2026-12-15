"""Frontend global de visualisation météo (dernier exercice) : http://localhost:8050

    python frontend/app.py            # lancé par le service « dashboard » du docker-compose

Serveur HTTP (bibliothèque standard) qui sert index.html et une API JSON :
  /api/temps-reel   derniers messages de weather_transformed (ex. 4)
  /api/agregats     derniers agrégats par fenêtre de weather_aggregates (ex. 5)
  /api/anomalies    dernières anomalies de weather_anomalies (ex. 13)
  /api/villes       villes présentes dans HDFS /hdfs-data/{country}/{city}
  /api/historique   records (ex. 10) et profil saisonnier enrichi (ex. 12) d'une ville, lus dans HDFS
"""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from commun import (HDFS_RACINE, KAFKA_BOOTSTRAP, TOPIC_AGREGATS, TOPIC_ANOMALIES,  # noqa: E402
                    TOPIC_TRANSFORMED, WEBHDFS_URL, chemin_hdfs, client_hdfs)

PORT = int(os.environ.get("PORT", "8050"))
DOSSIER = os.path.dirname(os.path.abspath(__file__))
_cache, _verrou = {}, threading.Lock()


def en_cache(cle, duree, calcul):
    """Mémorise un résultat quelques secondes (plusieurs onglets / rafraîchissements)."""
    with _verrou:
        if cle in _cache and time.time() - _cache[cle][0] < duree:
            return _cache[cle][1]
    valeur = calcul()
    with _verrou:
        _cache[cle] = (time.time(), valeur)
    return valeur


def derniers_messages(topic, n):
    """Les n derniers messages d'un topic (toutes partitions), sans groupe de consommateurs."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=None, enable_auto_commit=False,
                      value_deserializer=lambda v: json.loads(v.decode("utf-8")))
    try:
        partitions = c.partitions_for_topic(topic) or set()
        tps = [TopicPartition(topic, p) for p in partitions]
        if not tps:
            return []
        c.assign(tps)
        fins, debuts = c.end_offsets(tps), c.beginning_offsets(tps)
        restant = {}
        for tp in tps:
            depart = max(debuts[tp], fins[tp] - n)
            c.seek(tp, depart)
            restant[tp] = fins[tp] - depart
        messages, limite = [], time.time() + 10
        while any(v > 0 for v in restant.values()) and time.time() < limite:
            for tp, lot in c.poll(timeout_ms=1000).items():
                for m in lot:
                    if m.offset < fins[tp]:
                        messages.append(m.value)
                        restant[tp] -= 1
        return messages
    finally:
        c.close()


def villes_hdfs():
    hdfs, villes = client_hdfs(), []
    if hdfs.status(HDFS_RACINE, strict=False) is None:
        return villes
    for pays in hdfs.list(HDFS_RACINE):
        for ville in hdfs.list(f"{HDFS_RACINE}/{pays}"):
            contenu = hdfs.list(f"{HDFS_RACINE}/{pays}/{ville}")
            villes.append({"country_dir": pays, "city_dir": ville, "datasets": contenu})
    return villes


def lire_json(hdfs, chemin):
    with hdfs.read(chemin, encoding="utf-8") as f:
        return json.load(f)


def historique(pays_dir, ville_dir):
    hdfs = client_hdfs()
    base = f"{HDFS_RACINE}/{pays_dir}/{ville_dir}"
    resultat = {"records": None, "profile": None}
    if hdfs.status(f"{base}/weather_records/records.json", strict=False):
        resultat["records"] = lire_json(hdfs, f"{base}/weather_records/records.json")
    if hdfs.status(f"{base}/seasonal_profile_enriched", strict=False):
        annees = sorted(hdfs.list(f"{base}/seasonal_profile_enriched"))
        if annees:
            resultat["profile"] = lire_json(hdfs, f"{base}/seasonal_profile_enriched/{annees[-1]}/profile.json")
    return resultat


class Gestionnaire(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _envoyer(self, code, corps, type_mime):
        donnees = corps if isinstance(corps, bytes) else corps.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", type_mime)
        self.send_header("Content-Length", str(len(donnees)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(donnees)

    def _json(self, objet, code=200):
        self._envoyer(code, json.dumps(objet, ensure_ascii=False, default=str), "application/json; charset=utf-8")

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        n = min(int(q.get("n", 500)), 5000)
        try:
            if url.path in ("/", "/index.html"):
                with open(os.path.join(DOSSIER, "index.html"), "rb") as f:
                    return self._envoyer(200, f.read(), "text/html; charset=utf-8")
            if url.path == "/api/config":
                return self._json({"kafka": KAFKA_BOOTSTRAP, "webhdfs": WEBHDFS_URL})
            if url.path == "/api/temps-reel":
                return self._json(en_cache(("tr", n), 5, lambda: derniers_messages(TOPIC_TRANSFORMED, n)))
            if url.path == "/api/agregats":
                return self._json(en_cache(("ag", n), 5, lambda: derniers_messages(TOPIC_AGREGATS, n)))
            if url.path == "/api/anomalies":
                return self._json(en_cache(("an", n), 5, lambda: derniers_messages(TOPIC_ANOMALIES, n)))
            if url.path == "/api/villes":
                return self._json(en_cache("villes", 30, villes_hdfs))
            if url.path == "/api/historique":
                if "country" in q and "city" in q:               # noms réels -> dossiers HDFS
                    dossier = chemin_hdfs(q["country"], q["city"]).split("/")
                    pays_dir, ville_dir = dossier[2], dossier[3]
                else:
                    pays_dir, ville_dir = q["country_dir"], q["city_dir"]
                return self._json(en_cache(("hist", pays_dir, ville_dir), 30,
                                           lambda: historique(pays_dir, ville_dir)))
            return self._json({"erreur": "introuvable"}, 404)
        except Exception as e:                                   # noqa: BLE001 - l'erreur est renvoyée à la page
            return self._json({"erreur": f"{type(e).__name__}: {e}"}, 503)


if __name__ == "__main__":
    print(f"Dashboard météo sur http://0.0.0.0:{PORT} (Kafka {KAFKA_BOOTSTRAP}, WebHDFS {WEBHDFS_URL})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Gestionnaire).serve_forever()
