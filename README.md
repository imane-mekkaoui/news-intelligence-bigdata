# Projet Big Data — ingestion et lakehouse

Deux volets : alimenter la plateforme en flux, puis stocker et contrôler les données.

**Où en est le projet :** ce qui est déjà fait et ce qui reste est dans [`docs/avancement.md`](docs/avancement.md).

Corpus : archives CSV et JSON NewsData.io (CC BY 4.0), 6 rubriques dont Sports. Voir `data/newsdata/CITATION.txt`.

## Ingestion

| Chemin | Source | Sortie |
|---|---|---|
| Batch | Archives CSV/JSON NewsData.io, 6 rubriques dont Sports | Delta `lakehouse/bronze/batch` |
| Flux | API NewsData.io → table `source_articles` → Debezium/Kafka | Delta `lakehouse/bronze/speed` |

```bash
docker compose up -d
python -m jobs.download_newsdata
python -m jobs.bronze_delta
python -m jobs.load_source
python -m jobs.register_debezium
python -m jobs.cdc_to_bronze
```

PostgreSQL doit démarrer avec `wal_level=logical`. Kafka est joignable en `kafka:9092` dans Compose et en `localhost:29092` depuis l’hôte. Connect répond sur `http://localhost:8083`.

## Lakehouse et qualité

```bash
python -m jobs.build_lakehouse
```

Cette commande écrit Bronze batch, Bronze speed (lignes captées par Debezium), passe Great Expectations, écrit Silver, puis copie les tables dans MinIO.

Le rapport est écrit dans `lakehouse/quality/latest.json`. Une règle en échec bloque Silver.

## Analytics

```bash
python -m jobs.gold_cube
```

Spark SQL construit le cube, la réconciliation batch/speed et les indicateurs, puis les dépose dans `gold/` et dans MinIO.

```bash
python -m jobs.gold_olap
```

Cette commande écrit le schéma en étoile et les opérations OLAP (slice, dice, drill-down, roll-up, classement, agrégation).

| Service | Accès | Identifiants |
|---|---|---|
| Kafka | localhost:29092 | — |
| Kafka Connect | http://localhost:8083 | — |
| PostgreSQL | localhost:5432, base `news_dw` | admin / admin |
| MinIO | http://localhost:9001 | admin / password123 |

Les tables Delta du médaillon sont dans le bucket `news-lakehouse`.
