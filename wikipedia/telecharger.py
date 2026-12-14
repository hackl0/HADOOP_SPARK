import sys
import time
import urllib.request
from pathlib import Path

JOURS = sys.argv[1:] or ["20261101", "20261102"]
RACINE = Path(__file__).resolve().parent / "data" / "pageviews"
URL = "https://dumps.wikimedia.org/other/pageviews/{a}/{a}-{m}/pageviews-{j}-{h:02d}0000.gz"
UA = {"User-Agent": "spark-cours/1.0 (exercice crunch, telechargement pedagogique)"}

echecs = 0
for jour in JOURS:
    dossier = RACINE / jour
    dossier.mkdir(parents=True, exist_ok=True)
    for h in range(24):
        cible = dossier / f"pageviews-{jour}-{h:02d}0000.gz"
        if cible.exists() and cible.stat().st_size > 0:
            print(f"{cible.name} : déjà là")
            continue
        url = URL.format(a=jour[:4], m=jour[4:6], j=jour, h=h)
        tmp = cible.with_suffix(".part")
        t0 = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r, open(tmp, "wb") as f:
                while bloc := r.read(1 << 20):
                    f.write(bloc)
        except Exception as e:
            echecs += 1
            tmp.unlink(missing_ok=True)
            print(f"{cible.name} : échec ({e})")
            continue
        tmp.replace(cible)
        print(f"{cible.name} : {cible.stat().st_size / 1e6:.0f} Mo en {time.time() - t0:.0f} s")
        time.sleep(0.3)

if echecs:
    sys.exit(f"{echecs} fichier(s) en échec : relancer la même commande.")
