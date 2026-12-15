# Étude de cas : ventes et livraisons (PySpark)

TP Hadoop / Spark (IPSSI). Analyse d'une année (2025) de ventes en ligne et de livraisons :
journal des commandes, catalogue, traces GPS minute par minute de 72 véhicules, communes d'Île-de-France.
Le traitement utilise **PySpark (DataFrame API)** sur un **cluster Spark standalone** lancé avec Docker.
Il ne tourne jamais en `local`.

**Rendu : [`notebooks/exercice_livraisons.ipynb`](notebooks/exercice_livraisons.ipynb)**. Toutes les questions
de 1.2 à 11.2 y sont traitées, y compris la proposition de modélisation MongoDB (11.2).

## Arborescence

```
Commandes/
├── notebooks/exercice_livraisons.ipynb   # le rendu
├── docker-compose.yml                    # spark-master, spark-worker, jupyter, spark-history, mongo (fourni)
├── docker/Dockerfile                     # image Spark 3.5.7 + JupyterLab, pandas, pyarrow, plotly, pymongo (fourni)
├── conf/spark-defaults.conf              # spark.master = spark://spark-master:7077, event log (fourni)
├── data/                                 # données d'entrée, montées en lecture seule dans /work/data
├── resultats/                            # tables Parquet et treemap HTML produites (non versionné)
└── events/                               # historique Spark -> Spark History (non versionné)
```

## Lancer le TP

Prérequis : Docker avec Compose v2. Ces commandes se lancent depuis le dossier `Commandes/`.

```bash
cd Commandes

# 1. Droits d'écriture : les conteneurs tournent avec l'utilisateur « spark » (uid 185)
chmod -R a+rwX events resultats notebooks

# 2. Construire l'image et démarrer le cluster
#    (arrêter avant tout autre cluster qui utilise les ports 8080, 7077, 4040 et 18080,
#     par exemple celui du TP wikipedia : cd ../wikipedia && docker compose down)
docker compose up -d --build

# 3. Vérifier que le worker est enregistré auprès du master : http://localhost:8080 (« Alive Workers: 1 »)
```

Pour exécuter le notebook, il y a deux possibilités :

- **Dans JupyterLab** : ouvrir http://localhost:8888, puis `notebooks/exercice_livraisons.ipynb`,
  et lancer *Run → Run All Cells*.
- **En ligne de commande** : le notebook est exécuté dans le conteneur `jupyter` et ses résultats
  sont enregistrés dans le fichier.

  ```bash
  docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace \
      --ExecutePreprocessor.timeout=3600 /work/notebooks/exercice_livraisons.ipynb
  ```

```bash
# 4. Vérifier la sauvegarde MongoDB (11.1)
docker compose exec mongo mongosh livraisons --quiet --eval 'db.clients.countDocuments()'

# En cas de nouvelle exécution : vider l'historique des exécutions précédentes si besoin
rm -f events/app-*

# 5. Arrêter le cluster (ajouter -v pour supprimer aussi le volume MongoDB)
docker compose down
```

| Service | URL |
|---|---|
| JupyterLab | http://localhost:8888 |
| Spark master | http://localhost:8080 |
| Spark UI de la session ouverte | http://localhost:4040 |
| Spark History (applications terminées) | http://localhost:18080 |
| MongoDB | `mongodb://localhost:27017` (`mongodb://mongo:27017` depuis les conteneurs) |

## Exécution sur le cluster et non en local

- La session est créée avec `.master("spark://spark-master:7077")` (cellule 1.1, fournie). Le même master
  est fixé dans `conf/spark-defaults.conf`, monté dans tous les conteneurs.
- La cellule *1.1 bis* vérifie `sc.master` et **s'arrête si le master est `local`**. Elle affiche aussi le
  master et l'identifiant de l'application. Cette application est visible sur le master (port 8080)
  pendant l'exécution, puis dans Spark History (port 18080) après le `spark.stop()` final.
- Le driver tourne dans le conteneur `jupyter` et les exécuteurs sur `spark-worker` (2 cœurs, 2 Go).
  Les données sont montées au même chemin (`/work/data`) dans les deux conteneurs, et les écritures Parquet
  dans `/work/resultats` vont au même dossier de la machine hôte.

## Démarche

| Partie | Ce qui est fait |
|---|---|
| 1. Chargement | Schémas `StructType` explicites, lecture `FAILFAST` (aucune ligne mal typée acceptée en silence), GPS lu en une seule fois (`vehicules/*/*.csv`), `vehicule_id` extrait du chemin du fichier par `input_file_name()`. |
| 2. Vérification | Comptages, distribution des chargements, événement précédent par fenêtre `lag` (ordre chronologique, puis ordre logique des étapes en cas d'égalité), commandes non livrées réparties entre abandonnées et en cours. |
| 3. Lignes | `split` et `explode` du champ `detail`, puis `regexp_extract` du produit et de la quantité. Jointure *broadcast* avec le catalogue, puis agrégation par commande. |
| 4. Entrepôts | `min_by` et `max_by` donnent le premier et le dernier point de chaque véhicule-jour. On trouve 3 positions arrondies, donc **3 entrepôts** (E1 à E3 par longitude croissante), chacun avec 24 véhicules. |
| 5. Livraisons | `changement` (descente du véhicule) par `lag`, puis `numero_livraison` par somme cumulée sur une fenêtre (livreur, jour). Les événements sont rattachés par jointure d'intervalle `[début − 1 min, fin + 1 min]` sur la même clé (livreur, jour). On vérifie qu'aucun événement n'est orphelin ni rattaché deux fois. Le type `entrepot` repose sur une distance haversine inférieure à 300 m. |
| 6. Distances | Haversine entre deux points consécutifs du même livreur et du même jour. |
| 7 à 9. Ventes, qualité, clients | Agrégations, `median` exacte, fenêtres pour la catégorie dominante. Commune du client : centre de commune le plus proche (`crossJoin` broadcast sur les 142 communes, puis `min_by`). |
| 10. Visualisation | Heatmaps seaborn, carte choroplèthe matplotlib : chaque signature est placée dans un polygone du GeoJSON (`Path.contains_points`). Treemap plotly, aussi exportée dans `resultats/treemap_ca.html`. |
| Mémoire du driver | Les tables dérivées (`lignes`, `commandes`, `livraisons_ev`, `suivi`, `clients`…) sont figées avec `localCheckpoint()` et non `cache()`. Le checkpoint coupe la lignée. Avec `cache()`, chaque plan recopiait les plans de toutes les tables en cache dont il dépend, ce qui donnait des plans de taille exponentielle : le journal d'événements dépassait 2,5 Go et le driver (3 Go) manquait de mémoire. Avec le checkpoint, l'exécution complète produit un journal d'environ 35 Mo. |
| 11. Sauvegarde et modélisation | Tables construites écrites en Parquet dans `resultats/`, table `clients` écrite dans MongoDB (`livraisons.clients`, index `2dsphere` sur la position). Proposition de 5 collections : `commandes`, `tournees`, `clients`, `produits`, `entrepots`. |

Choix d'interprétation, indiqués en commentaire dans le notebook :

- **7.1 (chiffre d'affaires)** : il porte sur toutes les commandes passées, quelle que soit leur issue.
- **8.2 (livraison le lendemain)** : la part est calculée sur toutes les commandes du mois.
- **9.3 (position du client)** : une livraison ne compte qu'une fois par client, même si celui-ci y a signé plusieurs commandes.

## Principaux résultats

| Indicateur | Valeur |
|---|---|
| Commandes / clients / livreurs / véhicules | 271 617 / 8 000 / 90 / 72 |
| Points GPS | 5 174 905 |
| Commandes non livrées au 31/12/2025 | 2 935, dont 1 194 abandonnées (retour) et 1 741 en cours |
| Entrepôts | 3, avec 24 véhicules chacun |
| Périodes à pied | 273 593 : 246 258 livraisons, 22 368 à l'entrepôt, 4 967 pauses |
| Événements `livree` ou `echec` non rattachés à une livraison | 0 |
| Durée moyenne d'une remise signée / d'un échec | 4,2 min / 2,0 min |
| Kilomètres de la flotte sur l'année | 521 789 km (environ 12 % de sous-estimation, à cause de l'échantillonnage à la minute) |
| Distance entre deux livraisons (moyenne / médiane) | 1,57 km / 0,84 km |
| Panier moyen / médian | 207,36 € / 122,80 € |
| Livrées le lendemain | 198 280 commandes, soit le délai le plus fréquent |
| Motifs d'échec | absent 77,5 %, accès impossible 12,2 %, refus 10,3 % |
