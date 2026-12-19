# SahlPay — Big Data

Plateforme pédagogique de traitement distribué de transactions de paiement synthétiques : batch, streaming, architecture Bronze/Silver/Gold et détection de motifs inhabituels par graphes.

**Réalisé par :** Ahmed Amine Benhmammouche  
**Groupe :** 5DDSIR3  
**Encadrante :** Qanoune Samiya  
**Dépôt :** https://github.com/AhmedAmineBnh/SahlPay-BigData

## 1. Architecture

```mermaid
flowchart LR
    H[Historique JSONL + référentiel JSON] --> B[MinIO Bronze]
    P[Producteur Python] --> K[Kafka : transactions]
    K --> S[Spark Structured Streaming]
    S --> B
    B --> R[Spark RDD / DataFrames / SQL]
    R --> SH[Silver historique Parquet]
    S --> SC[Silver streaming Parquet]
    SC --> G[Gold Delta : KPI]
    SH --> GF[GraphFrames / GraphX]
    SC --> GF
    GF --> A[Gold : anomalies et graphes]
```

Docker Compose démarre six services : Kafka 3.8.1 (KRaft), MinIO, Spark 3.5.3 master, deux workers et Jupyter. Le master utilise `spark://spark-master:7077`. Le topic `transactions` contient trois partitions avec facteur de réplication 1. MinIO utilise le bucket `lake`.

## 2. Prérequis et démarrage

- Docker Desktop avec Compose ; mémoire suffisante (16 Go disponibles sur la machine de test).
- Git ; accès réseau pour les images Docker et les dépendances Maven/Python.
- Windows PowerShell pour les exemples ci-dessous.

```powershell
git clone https://github.com/AhmedAmineBnh/SahlPay-BigData.git
cd SahlPay-BigData
docker compose up -d --build
docker compose ps
```

Interfaces locales :

| Service | URL |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark application UI (si une session active utilise ce port) | http://localhost:4040 |
| Jupyter | http://localhost:8888 |
| Console MinIO | http://localhost:9001 |
| Kafka (depuis l'hôte) | localhost:9092 |

Dans les conteneurs, utiliser `kafka:29092` et `minio:9000`. Les identifiants MinIO de développement sont ceux de Compose ; ne pas les utiliser en production.

Vérifier le topic (le créer seulement s'il n'existe pas) :

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic transactions --bootstrap-server kafka:29092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1 --bootstrap-server kafka:29092
```

Le bucket `lake` doit exister avant les écritures S3A. Pour une installation vierge, le créer dans la console MinIO et exécuter les cellules d'initialisation/chargement Bronze des notebooks. Les fichiers sources sont `data/transactions_history.jsonl` et `data/merchants.json`.

## 3. Ordre d'exécution

| Partie | Notebook / traitement | Objectif |
|---|---|---|
| 1 | `notebooks/01_cluster.ipynb` | Vérification du cluster, SparkContext et SparkSession |
| 2 | `notebooks/02_rdd.ipynb` | RDD : lecture, filtrage et agrégations |
| 3 | `notebooks/03_spark_sql.ipynb` | DataFrames, SQL, Catalyst, comparaison UDF/native, Parquet |
| 4 | `notebooks/04_streaming.ipynb` | Kafka, console, Bronze, agrégations, watermark |
| 5 | `notebooks/05_production_pipeline.ipynb` | Silver, checkpoint, reprise, fenêtres et Gold Delta |
| 6 | Notebook GraphFrames et traitement Scala GraphX | Motifs, degrés, composantes, PageRank, export |

Pour la partie 6, utiliser les noms de fichiers effectivement enregistrés dans le dépôt (le nom local du notebook et du script Scala n'a pas été confirmé dans les sorties transmises). Vérifier avec `Get-ChildItem notebooks` et `git ls-files`.

Exécuter les notebooks dans l'ordre depuis Jupyter. Éviter plusieurs SparkContext actifs en concurrence : arrêter les requêtes streaming et le kernel précédent avant de changer de notebook quand nécessaire.

Lancer le producteur dans une fenêtre PowerShell séparée :

```powershell
docker exec -it jupyter python3 -u /workspace/producer.py --mode kafka --rate 20
```

Tester la réception :

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic transactions --max-messages 3 --timeout-ms 15000
```

Les résultats console Spark sont visibles dans `docker logs --tail 150 jupyter`. Arrêter le producteur avec Ctrl+C à la fin du test.

## 4. Dépendances des notebooks

Versions utilisées pendant les tests : Spark 3.5.3 / Scala 2.12 ; Hadoop AWS 3.3.4 ; connecteur Kafka et Delta Lake compatibles.

| Fonction | Dépendance JVM |
|---|---|
| S3A | `org.apache.hadoop:hadoop-aws:3.3.4` |
| Structured Streaming Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.1` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` |

Le dépôt Maven supplémentaire GraphFrames est `https://repos.spark-packages.org/`. Le wrapper Python utilisé est `graphframes==0.6` (la tentative d'installation de graphframes-py 0.9.3 a échoué dans l'environnement de test). Pour remettre les dépendances Python de visualisation dans un conteneur recréé :

```powershell
docker exec -u root jupyter python3 -m pip install graphframes==0.6 networkx matplotlib
```

Cette installation est locale au conteneur courant. Pour une reconstruction reproductible, reporter les dépendances validées dans le Dockerfile et conserver les configurations Spark des notebooks. Ne pas changer les versions au milieu d'une reprise de checkpoint.

## 5. Stockage MinIO

| Couche | Chemin S3A |
|---|---|
| Historique brut | `s3a://lake/bronze/history/transactions_history.jsonl` |
| Référentiel | `s3a://lake/bronze/reference/merchants.json` |
| Flux brut | `s3a://lake/bronze/transactions_raw/` |
| Silver batch | `s3a://lake/silver/transactions_history/` |
| Silver streaming | `s3a://lake/silver/transactions_clean/` |
| KPI Delta | `s3a://lake/gold/kpi_city_10min/` |
| Alertes | `s3a://lake/gold/graph_analysis/` |
| Tables de graphes | `s3a://lake/gold/graph_tables/` |

Vérifier les fichiers sans dépendre de la console :

```powershell
docker exec jupyter python3 -c "from minio import Minio; c=Minio('minio:9000',access_key='minioadmin',secret_key='minioadmin',secure=False); print(*[x.object_name for x in c.list_objects('lake',recursive=True)],sep='\n')"
```

Si le client MinIO `mc` est installé et configuré avec l'alias `local` :

```sh
mc ls --recursive local/lake/
```

Ne jamais supprimer les checkpoints ou les volumes pour une reprise normale. `docker compose stop` préserve les conteneurs ; éviter `docker compose down -v` si les données doivent être conservées. Les chemins de checkpoint doivent être propres à chaque requête.

## 6. Résultats observés

### Batch

- 50 000 événements ; 37 507 COMPLETED ; référentiel de 300 commerçants.
- Écritures Parquet partitionnées sur huit villes.
- Temps ponctuels : RDD 0,7743 s ; DataFrame 1,4745 s ; SQL 0,6192 s ; UDF 0,9529 s ; native 0,4805 s.

### Streaming et production

- Ingestion Kafka et JSON bruts dans Bronze.
- Watermark de 10 min ; compteur de lignes rejetées par watermark : 10 sur les batches illustrés.
- Silver enrichi par jointure stream-static et dédupliqué avec la clé (tx_id, status) dans l'horizon du watermark.
- Test de reprise : 72 900 → 107 439 lignes ; 34 539 nouvelles lignes, 0 clé dupliquée et 0 ancienne ligne manquante dans ce contrôle.
- Batch 120 → 121 ; offsets identiques : partition 0 = 37120, 1 = 37040, 2 = 37114.
- Comptage Silver final observé : 113 520 ; le nombre évolue lorsque le producteur tourne.
- Gold Delta : 88 lignes de KPI finalisées ; agrégations de 10 min, fenêtre glissante 10 min / 5 min et sessions avec inactivité de 5 min.

### Graphes

| Indicateur | Résultat |
|---|---:|
| Sommets / arêtes du graphe complet | 11 755 / 66 090 |
| Sources / destinations orphelines | 0 / 0 |
| Arêtes P2P du sous-graphe | 11 347 |
| Wallets du sous-graphe | 6 956 |
| Wallets avec degré non nul | 6 832 |
| Différences de degrés GraphFrames / GraphX | 0 |
| Composantes connexes | 130 |
| Appareil injecté D-SHARED-001 | 31 wallets |
| Cycle injecté | W-RING-A → W-RING-B → W-RING-C → W-RING-A |
| Collecteur injecté | 1 925 expéditeurs, 1 985 transferts |

Trois scénarios injectés retrouvés parmi 37 alertes principales. Les alertes non injectées sont des candidats à examiner, pas des fraudes confirmées. Les mesures de temps sont indicatives et les résultats peuvent varier selon le flux, les données et le cluster.

## 7. Captures et rapport

Les captures documentent le cluster, les DAG, les plans Catalyst, le stockage, les micro-batches, le watermark, la reprise, l'historique Delta et les résultats GraphFrames/GraphX. Le rapport réunit ces éléments dans 10 pages.

## 8. Arrêt

Arrêter les requêtes Spark actives (ex. `query.stop()`), fermer les kernels qui ne sont plus utilisés, puis arrêter le producteur, et enfin :

```powershell
docker compose stop
```

Les données synthétiques et les identifiants de développement ne doivent pas être confondus avec des données ou secrets de production.
