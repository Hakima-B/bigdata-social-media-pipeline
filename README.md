# Pipeline Big Data : analyse des interactions sur les réseaux sociaux

Architecture distribuée conteneurisée qui traite **3 millions d'événements** (janvier à juillet 2024) en **batch** et en **temps réel**.

**Stack :** Docker Compose · HDFS (Hadoop 3) · Apache Spark 3.4 (PySpark, Structured Streaming) · Apache Kafka · Python

## Architecture

```mermaid
flowchart LR
    CSV[(CSV<br/>3 M événements)]

    subgraph HDFS["HDFS : stockage distribué (réplication 2)"]
        NN[NameNode] --- SNN[Secondary NameNode]
        NN --- DN1[DataNode 1]
        NN --- DN2[DataNode 2]
    end

    subgraph SPARK["Spark : calcul distribué"]
        SM[Spark Master] --- WA[Worker A]
        SM --- WB[Worker B]
    end

    GEN[Data generator<br/>Python] -->|topic social_media_events| K[Kafka + Zookeeper]

    CSV -->|init_hdfs.sh| HDFS
    HDFS -->|3 jobs batch| SPARK
    K -->|3 jobs streaming| SPARK
    SPARK -->|résultats Parquet| HDFS
    SPARK -->|agrégats temps réel| OUT[Console]
```

10 conteneurs sur un réseau Docker commun, lancés avec une seule commande.

## Jobs

| Type | Job | Ce qu'il calcule |
|---|---|---|
| Batch | `batch_engagement.py` | Activité par utilisateur : interactions, temps total, sessions, plateformes |
| Batch | `batch_preferences_age.py` | Classement des plateformes et thématiques par tranche d'âge (fonction de fenêtre `rank`) |
| Batch | `batch_sentiment.py` | Sentiment moyen par pays et plateforme |
| Streaming | `stream_activity_spike.py` | Détection de pics d'activité sur fenêtres glissantes de 5 min |
| Streaming | `stream_sentiment.py` | Évolution du sentiment par thématique, avec label de tendance |
| Streaming | `stream_sessions.py` | Sessions actives, utilisateurs et actions par fenêtre |

Points techniques :
- **Batch** : lecture depuis HDFS avec un **schéma explicite**, sans `inferSchema`, ce qui évite une deuxième lecture du fichier. Écriture des résultats en **Parquet** dans HDFS.
- **Streaming** : lecture Kafka, parsing JSON, **fenêtres glissantes** et **watermark** pour gérer les événements en retard.

## Résultats (jeu complet, 3 M événements)

- **498 750 utilisateurs uniques**. Le plus actif cumule 20 interactions sur les 5 plateformes.
- Durée moyenne d'une interaction : environ **300 s**, quels que soient la plateforme et l'âge.
- Sentiment moyen proche de **0** dans tous les pays (entre -0,006 et +0,006).

Les écarts entre plateformes, âges et pays sont très faibles. Le jeu de données est **synthétique**, avec des valeurs réparties de façon homogène. Le projet vise surtout à mettre en place l'architecture de traitement, plus qu'à produire des conclusions métier.

## Lancer le projet

Prérequis : Docker et Docker Compose. Les 2 workers Spark réservent 2 Go de RAM chacun.

```bash
# 1. Lancer l'architecture (10 conteneurs)
docker compose up -d

# 2. Charger les données dans HDFS
docker exec namenode bash /opt/spark-data/init_hdfs.sh

# 3. Jobs batch
docker exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch_engagement.py
docker exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch_preferences_age.py
docker exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch_sentiment.py

# 4. Streaming (le data-generator envoie les événements dans Kafka automatiquement)
docker exec spark-master spark-submit --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
    /opt/spark-apps/stream_activity_spike.py
# (même commande pour stream_sentiment.py et stream_sessions.py)

# 5. Arrêt
docker compose down -v
```

**Données :** le dépôt contient un échantillon de 10 000 lignes (`data/sample_social_media_events.csv`), utilisé automatiquement. Pour le jeu complet (246 Mo), place `social_media_events.csv` dans `data/`. Il est alors utilisé à la place de l'échantillon.

## Interfaces web

| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Workers | http://localhost:8081 · http://localhost:8082 |

## Structure

```
├── docker-compose.yml      # les 10 services
├── init_hdfs.sh            # chargement du CSV dans HDFS
├── apps/                   # jobs Spark (batch + streaming)
├── data-generator/         # producteur Kafka (Python)
├── data/                   # échantillon de données
```

---
Projet réalisé par **Hakima Bakraoui** dans le cadre du cours « Données massives et architectures distribuées » (Université de Lorraine, 2025-2026).
