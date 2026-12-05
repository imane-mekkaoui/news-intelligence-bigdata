# Données et architecture — NewsData.io

Deux volets seulement : l’ingestion en flux, puis le lakehouse et le contrôle de qualité.

## Données

CSV publiés par NewsData.io, licence CC BY 4.0.

[https://github.com/newsdataapi/newsdata.io-free-datasets](https://github.com/newsdataapi/newsdata.io-free-datasets)

| Élément | Valeur |
|---|---|
| Fichiers locaux | `data/newsdata/**/*.csv` |
| Rubriques | Business, Entertainment, Health, Science & Technology, World Politics |
| Volume | environ 28 000 articles |
| Médias | colonne `source_id` |
| Date | colonne `pubDate` (24 au 26 octobre 2021 dans ces extraits) |
| Accès | archives publiées, `jobs/download_newsdata.py` |

Aucun scrape. Les 80 % les plus anciens partent en batch. Les 20 % les plus récents passent par PostgreSQL et Debezium.

## 1. Ingestion

Alimenter la plateforme en flux avec **Kafka Connect** et **Debezium**.

```
CSV historiques ──────────────────────────► Bronze batch
CSV récents ──► PostgreSQL source_articles
                      │
                      └── Debezium (Kafka Connect) ──► Kafka ──► Bronze speed
```

Connecteur : `connect/news-cdc.json`, base `news_dw`, table `public.source_articles`. Kafka : `kafka:9092` dans Compose, `localhost:29092` sur l’hôte.

Scripts : `jobs/bronze_delta.py`, `jobs/load_source.py`, `jobs/register_debezium.py`, `jobs/cdc_to_bronze.py`.

## 2. Lakehouse et qualité

MinIO est le stockage objet du médaillon. Le format des tables reste **Delta Lake** (Parquet et journal `_delta_log`). Spark écrit ces tables, puis elles sont déposées dans le bucket `news-lakehouse`.

| Couche | Bucket MinIO |
|---|---|
| Bronze batch | `news-lakehouse/bronze/batch` |
| Bronze speed | `news-lakehouse/bronze/speed` |
| Silver | `news-lakehouse/silver/articles` |
| Gold | `news-lakehouse/gold` |

Bronze conserve les champs du CSV tels qu’ils ont été lus. Silver choisit le texte dans cet ordre : `description`, puis `content`, puis `full_description`, chacun devant faire au moins 20 caractères. L’identifiant est le hash du lien normalisé. Les lignes sans titre, sans lien, sans média, sans date lisible ou sans texte, ainsi que les liens en double, sont écrites dans `rejects` et n’entrent pas dans Silver.

**Great Expectations** contrôle Silver avant l’écriture.

Le contrôle refuse une ligne sans titre, sans chapô, sans média, sans date, ou dont la rubrique n’est pas l’une des cinq. Le dédoublonnage se fait sur `article_id`. Le rapport est `lakehouse/quality/latest.json`.

## 3. Analytics

Cube Spark SQL sur Silver, écrit en Delta dans Gold puis copié dans MinIO. L’architecture est Lambda : la table `gold/reconciliation` compare le chemin batch et le chemin speed pour chaque rubrique.

| Table | Grain |
|---|---|
| `gold/cube` | rubrique, média, jour, chemin (batch ou speed), avec les totaux |
| `gold/reconciliation` | rubrique, nombre batch, nombre speed |
| `gold/indicateurs` | une ligne : volume, médias, période |
| `gold/fact_news` et `gold/dim_*` | schéma en étoile : date, média, rubrique, mot-clé |
| `gold/olap_*` | slice, dice, drill-down, roll-up, classement, agrégation |

Le pays du média et le sentiment restent `non disponible` : les CSV n’ont pas de pays, et le sentiment relève du modèle.
