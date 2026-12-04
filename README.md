# FastFood.ma : jalon 1 uniquement

BAGHDAD Mohamed et BAAKKA Monssef · EMSI · Écosystème Big Data 2.

Cette version couvre les parties 1 à 4 du sujet. Le broker Kafka et le topic `orders` font partie de l’installation demandée en partie 1 ; aucun producteur Kafka ni job Structured Streaming (jalon 2) n’est lancé ici.

## Reproduire la recette

Démarrer Docker Desktop avec les conteneurs Linux. Prévoir une connexion Internet au premier build et environ 6 à 8 Go de mémoire disponible pour Docker. Depuis ce dossier, dans PowerShell :

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\run-jalon1.ps1
```

Le script démarre le cluster avec deux Workers, prépare Kafka et exécute les quatre scripts. Les sorties sont enregistrées dans `evidence/`. Le jeu de données est synthétique et reproductible : 50 000 lignes JSONL et 200 restaurants. Aucun jeu officiel n’était présent dans la version locale de départ ; `producer.py --mode file --n 50000` reproduit l’entrée au schéma demandé.

| Partie | Script | Résultat |
| --- | --- | --- |
| 1 | `partie1_cluster.py` | Bucket lake, historique et référentiel dans MinIO, SparkSession standalone. Le script PowerShell contrôle les deux Workers et les trois partitions Kafka. |
| 2 | `partie2_rdd.py` | CA, panier moyen, top 5 par volume, lineage et durée RDD. |
| 3 | `partie3_sql.py` | CA par ville et catégorie, jointure et explain, comparaison SQL/DataFrame et UDF/when, Parquet Silver partitionné. |
| 4 | `partie4_graphframes.py` | Degrés, PageRank, composantes, motifs, recommandation et validation du CA par restaurant. |

## Interfaces et preuves

- Spark Master : http://127.0.0.1:8080/ (deux Workers actifs).
- Spark History Server : http://127.0.0.1:18080/ (applications P2 et P3, puis onglets Jobs, Stages et SQL).
- MinIO : http://127.0.0.1:9001/ ; identifiants locaux de démo `fastfoodlocal` / `fastfood-local-demo`.
- JupyterLab : http://127.0.0.1:8888/lab?token=fastfood-jalon1 (ouvrir jalon1.ipynb apres la recette ; les scripts s’exécutent via `spark-submit`).

Les chronos sont des mesures d’une exécution sur un poste local. Ils n’isolent pas l’effet du cache, du démarrage des exécuteurs ou de la lecture S3. Utiliser les vrais résultats de `evidence/` pour le rapport.

Pour arrêter les services **de cette version** en conservant les données et l’historique : `docker compose down` sans `-v`. Le projet streaming d’origine se trouve dans un autre dossier et n’est pas modifié.
