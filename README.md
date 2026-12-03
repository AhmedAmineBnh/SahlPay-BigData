# SahlPay — Écosystème Big Data 2

EMSI — 5e année — 2026–2027. Jalon 1 : infrastructure, SparkCore et Spark SQL.

## Prérequis

Docker Desktop avec WSL 2, Docker Compose, accès Internet pour les images et les dépendances Maven. Le déploiement testé utilise Docker 29.9.2, Compose 5.6.1, Spark/PySpark 3.5.3, Kafka 3.8.1 (KRaft), Hadoop AWS 3.3.4, Jupyter Notebook 6.5.7 et MinIO (`cgr.dev/chainguard/minio:latest`). Pour figer l'image MinIO testée, utiliser le digest `sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7`.

## Lancement (PowerShell)

Depuis la racine du dépôt :

```powershell
New-Item -ItemType Directory -Force data,notebooks,captures | Out-Null
docker compose up -d --build
docker compose ps
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic transactions --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic transactions --bootstrap-server kafka:29092
docker cp producer.py jupyter:/workspace/producer.py
docker exec jupyter python3 /workspace/producer.py --mode file --n 50000
```

Interfaces locales : Spark Master http://localhost:8080 ; MinIO http://localhost:9001 ; Jupyter http://localhost:8888/?token=sahlpay ; Spark UI http://localhost:4040 pendant une session active.

Identifiants de démonstration MinIO : `minioadmin` / `minioadmin`. Ces identifiants et le token Jupyter sont réservés à un environnement local de développement. Ne pas exposer les services sur Internet.

## Exécution des notebooks

1. `notebooks/01_cluster.ipynb` : exécuter les cellules dans l'ordre, y compris la création du bucket `lake` et l'envoi des deux fichiers vers `bronze/history/transactions_history.jsonl` et `bronze/reference/merchants.json`. Fermer le kernel (Close and Halt) avant le notebook suivant.
2. `notebooks/02_rdd.ipynb` : exécuter toutes les cellules ; vérifier les 50 000 événements, les agrégations, le top 5 et le lineage. Capturer le DAG et les stages dans Spark UI avant de fermer le kernel.
3. `notebooks/03_spark_sql.ipynb` : exécuter toutes les cellules ; vérifier les schémas, agrégations, jointure, UDF, export Parquet et `explain(True)`. La dernière cellule reprend la mesure RDD de l'expérimentation du 3 décembre ; actualiser cette valeur si les mesures sont refaites.

## Résultats observés

50 000 événements, 37 507 événements COMPLETED, 300 commerçants ; export Silver de 50 000 lignes partitionnées par 8 villes. Les agrégations RDD/DataFrame/SQL concordent. Le plan de jointure utilise BroadcastHashJoin. Les mesures ponctuelles figurent dans le rapport et ne sont pas des garanties de performance.

## Stockage

- `s3a://lake/bronze/history/transactions_history.jsonl`
- `s3a://lake/bronze/reference/merchants.json`
- `s3a://lake/silver/transactions_history/` (Parquet, partitionnement `city`)

## Arrêt

```powershell
docker compose down
```

Ne pas ajouter `-v` sauf si la suppression des données MinIO et Kafka est souhaitée.

## Périmètre et limites

Le générateur est une version synthétique de substitution pour le batch, avec graine 42, retards et doublons simulés. Les changements d'état successifs, la publication Kafka et les scénarios de fraude ne sont pas encore implémentés. Les doublons sont conservés dans ce premier jalon. Structured Streaming, Delta Lake, GraphX et GraphFrames relèvent du deuxième jalon.
