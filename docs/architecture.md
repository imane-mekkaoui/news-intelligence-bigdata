# Architecture du projet

Plateforme de veille sur l'actualité en architecture **Lambda** : un chemin **batch** (archives CSV) et un chemin **speed** (articles récupérés en temps réel par l'API NewsData.io, captés par Debezium). Les deux se rejoignent dans un lakehouse **Delta Lake** en médaillon (Bronze, Silver, Gold), contrôlé par **Great Expectations**, puis exploité par Spark SQL (OLAP) et Spark MLlib (classification de rubrique, sentiment). **Airflow** enchaîne le tout toutes les 6 heures.

> État d'avancement et problèmes connus : [`avancement.md`](avancement.md). Installation et commandes : [`execution.md`](execution.md). Journal `_delta_log`, time travel, VACUUM et Iceberg : [`delta_iceberg.md`](delta_iceberg.md). Gouvernance et RGPD : [`GOUVERNANCE_RGPD.md`](GOUVERNANCE_RGPD.md).

## Vue d'ensemble

```
                         CHEMIN BATCH
CSV/JSON NewsData.io (2021–2026, 6 rubriques) ───────────────────────► Bronze batch ─┐
(data/newsdata)                                                                      │
                                                                                     │
                         CHEMIN SPEED                                                │
API NewsData.io ──► fetch_news_api ──► PostgreSQL ──► Debezium ──► Kafka ──► cdc_to_bronze ──► Bronze speed ─┤
(/api/1/latest)                       source_articles  (Connect)   topic                         (append)    │
                                                                                                             ▼
                                                    Silver (nettoyage + Great Expectations) ──► rejets
                                                                         │
                                  ┌──────────────────────┬───────────────┴──────────────┐
                                  ▼                      ▼                              ▼
                          Gold cube / réconciliation   Gold étoile + OLAP        ML : rubrique (MLflow)
                                                                                 ML : sentiment (VADER + MLlib)

Toutes les tables Delta sont écrites en local dans lakehouse/ puis copiées dans MinIO (bucket news-lakehouse).
Airflow (DAG news_lakehouse_pipeline) lance les étapes toutes les 6 h.
```

## Composants techniques

| Composant | Rôle | Où |
|---|---|---|
| PostgreSQL 15 (`news_dw`) | Table source `source_articles`, alimentée par l'API, en `wal_level=logical` | `docker-compose.yml` |
| Debezium 2.5 (Kafka Connect) | Capture des changements (CDC) de `source_articles` | `connect/news-cdc.json` |
| Kafka 7.5 + Zookeeper | Transport des événements CDC, topic `news.public.source_articles` | `docker-compose.yml` |
| Spark 4 (PySpark local) + Delta Lake 4 | Écriture des couches, SQL, MLlib | `jobs/spark_session.py` |
| Great Expectations 1.x | Contrôle qualité à l'entrée de Silver | `jobs/quality_expectations.py` |
| MinIO | Stockage objet S3 des tables Delta | bucket `news-lakehouse` |
| MLflow (base SQLite `mlflow.db`) | Suivi des expériences et registre de modèles | `jobs/ml_train.py`, `jobs/ml_sentiment.py` |
| Airflow 2.10 (LocalExecutor) | Orchestration du pipeline | `docker-compose.airflow.yml`, `dags/` |
| Apache Superset 4.1.2 | Dashboards, à partir du schéma PostgreSQL `gold` | `docker-compose.superset.yml`, `Dockerfile.superset` |
| Gouvernance (Python, pyarrow) | Catalogue, lignage, audit des données personnelles, droit à l'effacement | `jobs/governance_rgpd.py` |

## 1. Sources de données

### Archives CSV (chemin batch)

Archives CSV et JSON publiées par NewsData.io, licence CC BY 4.0 : <https://github.com/newsdataapi/newsdata.io-free-datasets>. Téléchargées par `jobs/download_newsdata.py` (appelé automatiquement si les archives manquent). Aucun scraping.

| Élément | Valeur |
|---|---|
| Fichiers | `data/newsdata/**/*.csv` et `*.json`, un dossier par archive |
| Volume brut | archives 2021 d'origine + archives publiques jusqu'en 2026, dont Sports |
| Période | 24–26 octobre 2021, 24 février–1er mars 2022, octobre–décembre 2025, janvier–juillet 2026 |
| Colonnes utiles | `title`, `link`, `description`, `content`, `full_description`, `pubDate`, `source_id`, `keywords`, `creator`, `country`, `language` |

Les archives hors 2021 d'origine sont toutes marquées `batch`. Sur les archives 2021 d'origine, `load_articles()` marque encore les 20 % les plus récents comme `speed` : ces lignes historiques restent visibles dans Bronze speed via le CDC déjà capté. Le flux courant vient de l'API NewsData.io.

### API NewsData.io (chemin speed)

`jobs/fetch_news_api.py` interroge `https://newsdata.io/api/1/latest` avec la clé `NEWSDATA_API_KEY` du fichier `.env`.

- Deux requêtes par exécution, car le plan gratuit limite à 5 catégories par requête : `business,entertainment,health,science,technology` puis `politics,world,sports`.
- Pagination par `nextPage`, limitée par `NEWSDATA_MAX_PAGES` (1 par défaut), avec protection contre les boucles.
- Les catégories de l'API sont ramenées aux 6 rubriques du projet :

| Catégorie API | Rubrique |
|---|---|
| business | Business |
| entertainment | Entertainment |
| health | Health |
| science, technology | Science & Technology |
| politics, world | World Politics |
| sports | Sports |

- Un article est ignoré s'il n'a pas d'`article_id`, de titre, de lien, de média, de rubrique reconnue, de date lisible, ou de texte d'au moins 20 caractères (`description`, sinon `content`, en excluant le texte « ONLY AVAILABLE IN PAID PLANS »).
- Insertion dans `source_articles` avec `corpus = 'newsdata_api'`, `split = 'test'`, et `ON CONFLICT (article_id) DO NOTHING` : relancer la collecte ne crée pas de doublon.
- La clé API est masquée dans les messages d'erreur. Les erreurs HTTP 429/401/403, les délais dépassés et les JSON invalides sont gérés sans faire planter le job.

Table `source_articles` (créée par `jobs/common.py:ensure_schema`) :

| Colonne | Type | Remarque |
|---|---|---|
| `article_id` | TEXT, clé primaire | identifiant fourni par l'API |
| `title`, `description` | TEXT | |
| `theme_label` | TEXT | une des 6 rubriques |
| `split` | TEXT | `test` pour l'API |
| `source_name` | TEXT | `source_id` de l'API |
| `corpus` | TEXT | `newsdata_api` (API) ou `newsdata` (ancien chargement CSV) |
| `link`, `published_at` | TEXT | lien normalisé, date ISO UTC |
| `inserted_at` | TIMESTAMP | `NOW()` |

Deux façons de lancer la collecte :

- par **Airflow**, tâche `fetch_news_api`, toutes les 6 heures ;
- en **quasi temps réel** avec `python -m jobs.stream_scheduler`, qui appelle la collecte en boucle toutes les `API_POLL_INTERVAL_SECONDS` secondes (600 par défaut, 30 minimum). Un verrou `lakehouse/.collector.lock` empêche deux collecteurs de tourner en même temps.

## 2. Ingestion CDC : Debezium et Kafka

Connecteur `news-cdc` (`connect/news-cdc.json`), enregistré par `jobs/register_debezium.py` sur `http://localhost:8083` :

- plugin `pgoutput`, slot `news_cdc`, publication créée pour la seule table `public.source_articles` ;
- `snapshot.mode = initial` : au premier démarrage, Debezium envoie toute la table, puis chaque nouvelle insertion ;
- topic produit : `news.public.source_articles` (préfixe `news`). Messages JSON sans schéma.

`jobs/cdc_to_bronze.py` consomme ce topic :

1. Consommateur Kafka, groupe `bronze-speed`, lecture depuis `earliest`, **commit manuel**, arrêt après 20 s sans message.
2. Chaque événement est converti en ligne Bronze (`parse_cdc_event`) à partir du bloc `after`. Les suppressions (sans `after`) sont ignorées.
3. Filtre `CDC_SOURCE_FILTER` : `api` (défaut) ne garde que `corpus = 'newsdata_api'` ; `all` garde aussi les anciennes lignes CSV.
4. Dédoublonnage sur le lien normalisé, dans le lot et contre ce qui existe déjà dans Bronze speed.
5. Écriture **en ajout** dans Bronze speed, puis commit des offsets Kafka. Si l'écriture Delta échoue, les offsets ne sont pas commités et les messages seront relus au prochain passage.

## 3. Lakehouse Delta : Bronze, Silver, Gold

Spark écrit les tables Delta (Parquet + journal `_delta_log`) dans le dossier local `lakehouse/`. À la fin de `build_lakehouse`, `gold_cube` et `gold_olap`, `publish_to_minio()` copie ces dossiers dans le bucket MinIO `news-lakehouse` avec boto3 (copie complète, pas incrémentale).

| Couche | Dossier local | Préfixe MinIO | Mode d'écriture |
|---|---|---|---|
| Bronze batch | `lakehouse/bronze/batch` | `bronze/batch` | écrasé à chaque `build_lakehouse` |
| Bronze speed | `lakehouse/bronze/speed` | `bronze/speed` | ajout seulement (jamais écrasé) |
| Silver | `lakehouse/silver/articles` | `silver/articles` | écrasé, reconstruit depuis tout le Bronze |
| Rejets | `lakehouse/rejects` | `rejects` | écrasé |
| Gold | `lakehouse/gold/<table>` | `gold/<table>` | écrasé |
| Modèles ML | `lakehouse/models` | non copié | |
| Rapport qualité | `lakehouse/quality/latest.json` | non copié | |
| Démonstration Iceberg | `lakehouse/iceberg` | non copié | recréé à chaque lancement |

Chaque écriture crée une nouvelle version dans le journal `_delta_log` de la table. Les anciennes versions restent lisibles (time travel) jusqu'à ce qu'un `VACUUM` supprime leurs fichiers. Le détail, avec l'historique réel des tables, est dans [`delta_iceberg.md`](delta_iceberg.md).

### Bronze

Données telles que lues, sans suppression. Colonnes communes aux deux chemins (`BRONZE_COLUMNS` dans `jobs/bronze_delta.py`) :

`source_file`, `source_category`, `title`, `link`, `keywords`, `creator`, `description`, `content`, `pubDate`, `full_description`, `source_id`, `ingest_ts`, `ingest_path` (`batch` / `speed`), `source_system` (`batch_file` / `newsdata_api_cdc` / `debezium_cdc`), `split` (`train` / `test`).

Toutes les colonnes sont stockées en texte.

### Silver

`jobs/transforms.py` lit Bronze batch et Bronze speed, les unit, puis applique `jobs/cleaning.py:clean_records` :

- **Texte retenu** : le premier champ d'au moins 20 caractères parmi `description`, `content`, `full_description` ; le champ d'origine est noté dans `description_source`.
- **Identifiant** : `article_id = "nd-" + sha1(lien normalisé)[:16]`. Il est recalculé pour toutes les lignes, y compris celles de l'API (l'`article_id` de l'API n'est pas repris).
- **Lien normalisé** : schéma et domaine en minuscules, `/` final et fragment `#...` retirés.
- **Rejets** (table `rejects`, colonne `reason`) : `titre_absent`, `lien_absent`, `media_absent`, `date_illisible`, `texte_absent`, `lien_doublon`. Pour les doublons, on garde la ligne au texte le plus long, puis la plus récemment ingérée.

Colonnes Silver : `article_id`, `title`, `description`, `description_source`, `text` (titre + texte), `theme`, `source_category`, `source_name`, `link`, `published_at`, `ingestion_timestamp`, `language` (toujours `unknown`), `split`, `ingest_path`, `source_system`, `ingest_ts`, `title_length`, `description_length`, `word_count`, `corpus`.

À noter : `corpus` vaut `newsdata` pour toutes les lignes, y compris l'API. Pour distinguer l'origine, il faut utiliser `ingest_path` ou `source_system`.

### Contrôle qualité Great Expectations

`jobs/quality_expectations.py` valide Silver **avant** son écriture. 15 règles :

| Règle | Colonne |
|---|---|
| au moins 1 ligne | table |
| jeu de colonnes identique à `SILVER_COLUMNS` | table |
| non nul | `title`, `description`, `source_name`, `link`, `published_at` |
| unique | `article_id` |
| dans les 6 rubriques | `theme` |
| dans {description, content, full_description} | `description_source` |
| dans {batch, speed} | `ingest_path` |
| dans {train, test} | `split` |
| entre 20 et 50 000 | `description_length` |
| entre 2 et 400 | `title_length` |
| égal à `newsdata` | `corpus` |

Le rapport est écrit dans `lakehouse/quality/latest.json`. **Une seule règle en échec arrête le job** (code de sortie 1) et Silver n'est pas réécrit.

### Gold : cube et réconciliation (`jobs/gold_cube.py`)

| Table | Contenu |
|---|---|
| `gold/cube` | `GROUP BY CUBE(rubrique, média, jour, chemin)` : nombre d'articles, mots, moyennes, nombre de médias. Les totaux portent les valeurs `toutes` / `tous` |
| `gold/reconciliation` | par rubrique : nombre batch, nombre speed, total (contrôle de l'architecture Lambda) |
| `gold/indicateurs` | une ligne : articles, médias, rubriques, batch, speed, premier et dernier jour |

### Gold : schéma en étoile et OLAP (`jobs/gold_olap.py`)

```
                 dim_date (grain : heure, date_id = yyyyMMddHH)
                        │
dim_source ──── fact_news ──── dim_category
                 │      │
         dim_country   dim_sentiment        (`non disponible` seulement si le pays reste inconnu / `non classe`)
                 │
        bridge_news_keyword ──── dim_keyword
```

| Table | Contenu |
|---|---|
| `fact_news` | un article par ligne : `news_id`, clés de dimension, `article_count = 1`, `word_count`, `ingest_path` |
| `dim_date` | date, jour, mois, trimestre, année, heure |
| `dim_source` | médias, avec `source_country` résolu depuis NewsData, l'extension du lien, le nom du média, ou le pays majoritaire du média |
| `dim_category` | les 6 rubriques |
| `dim_country` | pays réellement observés, plus `non disponible` quand aucune source ne permet de le déduire |
| `dim_sentiment` | `non classe`, `positive`, `neutral`, `negative` ; `fact_news.sentiment_id` est relié aux prédictions de `articles_sentiment` quand elles existent |
| `dim_keyword` + `bridge_news_keyword` | jusqu'à 5 mots-clés par article : les mots les plus longs du titre (4 lettres ou plus, hors mots vides) |

Requêtes OLAP enregistrées en tables Gold :

| Table | Opération |
|---|---|
| `olap_slice` | slice : rubrique Business, par média |
| `olap_dice` | dice : Entertainment, le 25/10/2021, par média |
| `olap_drilldown` | drill-down année → mois → jour |
| `olap_rollup` | `ROLLUP(année, mois, jour)` avec sous-totaux |
| `olap_ranking_sources` | top 15 des médias, avec pourcentage |
| `olap_ranking_categories` | classement des rubriques, avec pourcentage |
| `olap_agregation` | articles et mots par rubrique et par jour |
| `olap_heures` | articles par heure de publication |
| `olap_ranking_keywords` | top 20 des mots-clés |

## 4. Machine Learning

### Classification de la rubrique (`jobs/ml_train.py`)

Objectif : prédire la rubrique d'un article à partir de son titre et de son texte.

- **Données** : Silver. Texte = titre + description, en minuscules, sans URL ni caractères non alphabétiques, au moins 10 caractères.
- **Découpage** : les articles **batch** sont coupés au hasard en 80 % entraînement / 20 % test (graine 42). Les articles **speed** servent de second jeu de test. Dans l'état actuel, ce jeu speed mélange surtout le reliquat CDC des archives 2021 et quelques articles API du 20 décembre 2026.
- **Pipeline Spark MLlib** : `StringIndexer` (rubrique → label) → `RegexTokenizer` (mots de 3 lettres ou plus) → `StopWordsRemover` (anglais + français + `http`, `news`, `said`…) → `HashingTF` (10 000 dimensions) → `IDF` (`minDocFreq = 2`) → classifieur.
- **Deux modèles comparés** : régression logistique multinomiale (`maxIter = 30`, `regParam = 0.1`) et Naive Bayes multinomial (`smoothing = 1.0`).
- **Métriques** : accuracy, précision, rappel et F1 pondérés, détail par rubrique, matrice de confusion, plus accuracy et F1 sur les articles speed.
- **MLflow** : expérience `news-topic-classification`. Pour chaque modèle : paramètres, métriques, `classification_report.json`, `confusion_matrix.csv` et le modèle Spark. Le meilleur (F1) est enregistré dans le registre sous `news-topic-classifier` et sauvegardé dans `lakehouse/models/best_topic_model`. Résumé : `lakehouse/models/latest_ml_report.json`.
- Réglages : `ML_NUM_FEATURES`, `ML_MIN_DOC_FREQ`.

### Analyse de sentiment (`jobs/ml_sentiment.py`)

Les données n'ont pas de sentiment : le script crée des étiquettes par **supervision faible**.

1. Étiquetage de chaque article (titre + description) par **VADER** : score `compound` ≥ 0,05 → `positive`, ≤ −0,05 → `negative`, sinon `neutral`. Si une colonne `sentiment` avec au moins 200 valeurs valides existait dans Silver, elle serait utilisée à la place.
2. Entraînement TF-IDF (10 000 dimensions, `minDocFreq = 3`) + régression logistique (`maxIter = 50`, `regParam = 0.05`) et Naive Bayes, 80/20, suivi dans l'expérience MLflow `news-sentiment-analysis`.
3. Le meilleur modèle (F1) note les articles textuellement exploitables ; résultat dans `lakehouse/gold/articles_sentiment` avec `article_id`, `title`, `theme`, `source_name`, `published_at`, `source_system`, `reference_sentiment` et `predicted_sentiment`.
4. Exemple d'analyse par entité : répartition des sentiments pour les titres contenant « apple » et « ai ».

Ce script crée sa propre session Spark et utilise des chemins relatifs : il doit être lancé depuis la racine du projet. Il ne copie pas son résultat dans MinIO. Le modèle apprend à imiter VADER : ses métriques mesurent l'accord avec VADER, pas avec un jugement humain.

## 5. Orchestration Airflow

`docker-compose.airflow.yml` lance quatre services : `airflow-postgres` (base de métadonnées), `airflow-init` (migration de la base et création du compte `admin`), `airflow-webserver` (port 8080) et `airflow-scheduler`. L'image est construite par `Dockerfile.airflow` : Airflow 2.10.4, Python 3.11, OpenJDK 17 (pour Spark), `requirements.txt` et `vaderSentiment`.

Le projet est monté dans le conteneur sous `/opt/airflow/project`. Les jobs y écrivent donc dans les **mêmes** dossiers `lakehouse/` et `mlflow.db` que sur la machine hôte. Les journaux sont dans `airflow_logs/`.

Cas particulier de MLflow : `mlflow.db` enregistre pour chaque expérience un dossier d'artefacts sous forme de chemin absolu. Ce chemin ne peut pas être valable à la fois sous Windows (`C:/…`) et dans le conteneur Linux. Depuis le 8 décembre, les trois expériences pointent vers `/opt/airflow/project/mlruns/<id>`, ce qui correspond au dossier `mlruns/` du projet vu depuis le conteneur. Le ML est donc prévu pour tourner dans Airflow.

Les deux fichiers Compose sont dans le même dossier : Docker leur donne le même nom de projet et donc le même réseau. C'est ce qui permet aux tâches Airflow de joindre `postgres`, `kafka`, `connect` et `minio` par leur nom (détection automatique par `jobs/common.py:in_docker()`).

DAG `news_lakehouse_pipeline` (`dags/news_lakehouse_dag.py`) :

```
fetch_news_api → cdc_to_bronze → build_lakehouse → [gold_cube, ml_train → ml_sentiment] → gold_olap
```

| Paramètre | Valeur |
|---|---|
| Planification | `0 */6 * * *` (toutes les 6 h), sans rattrapage |
| Parallélisme | `max_active_tasks = 1`, pour ne jamais lancer deux JVM Spark ensemble |
| Reprise | 1 nouvelle tentative après 2 minutes |
| État initial | en pause à la création : il faut l'activer dans l'interface |

Chaque tâche est un `BashOperator` qui lance `python -m jobs.<module>`. Le DAG ne démarre ni Kafka, ni PostgreSQL, ni MinIO, et n'enregistre pas le connecteur Debezium : ces éléments doivent déjà tourner.

## 6. Restitution : PostgreSQL `gold` et Superset

Superset ne sait pas lire les tables Delta du dossier `lakehouse/`. Les tables Gold sont donc recopiées dans PostgreSQL :

```
lakehouse/gold/* (Delta) ──► export_gold_to_postgres.py ──► PostgreSQL news_dw, schéma gold ──► Superset (port 8088)
```

- `jobs/export_gold_to_postgres.py` lit les tables Gold Delta avec Spark, les passe en pandas et les écrit dans `gold.<table>`. Les tables existantes sont rafraîchies par `TRUNCATE/INSERT`, afin de préserver les vues, droits et dépendances ; un changement de colonnes exige une migration explicite. Sont exportés le cube, la réconciliation, les indicateurs, toutes les dimensions et tables OLAP (y compris les sentiments), ainsi que `articles_sentiment` quand elle existe.
- Superset tourne dans le conteneur `bigdata-superset` (image `apache/superset:4.1.2` + pilote `psycopg2-binary`). Ses propres métadonnées (utilisateurs, graphiques, dashboards) sont dans une base SQLite, sur le volume Docker `superset_home`. Au démarrage, le conteneur met à jour cette base, crée le compte `admin` s'il n'existe pas, puis lance le serveur web (gunicorn, 2 workers).
- `docker-compose.superset.yml` est dans le même dossier que les autres fichiers Compose : même projet, donc même réseau. Superset joint PostgreSQL à l'adresse `bigdata-postgres:5432` (nom du conteneur ; `postgres:5432` marche aussi).
- Contenu actuel de Superset : 1 connexion (`PostgreSQL`, base `news_dw`), 8 datasets sur le schéma `gold`, 8 graphiques regroupés dans le dashboard « News Intelligence - Lakehouse BI » (indicateurs, réconciliation Lambda, cube, répartition par rubrique, top médias, nuage de mots-clés, évolution quotidienne, volume par heure).
- `export_gold_to_postgres` **n'est pas dans le DAG** : après un passage du pipeline, il faut le lancer à la main, après `gold_cube` **et** `gold_olap`. Sinon PostgreSQL mélange deux versions de Gold.

## 7. Gouvernance des données et RGPD (`jobs/governance_rgpd.py`)

Présentation pour la soutenance : [`GOUVERNANCE_RGPD.md`](GOUVERNANCE_RGPD.md). Ce script est lancé à la main : il ne fait pas partie du DAG. Il lit les tables directement depuis leur `_delta_log` et les fichiers Parquet, avec pyarrow et pandas, sans Spark. Seul l'effacement réel (`--execute`) démarre Spark.

| Fonction | Ce qu'elle fait | Sortie |
|---|---|---|
| Catalogue de métadonnées | parcourt toutes les tables Delta de `lakehouse/` et donne pour chacune : couche, classification, base légale, durée de conservation, nombre de versions, fichiers actifs, lignes (statistiques du journal), colonnes et types, colonnes personnelles repérées par leur nom | `lakehouse/governance/data_catalog.json` |
| Lignage | 6 étapes décrites dans le code (`DATA_LINEAGE`) : CSV → Bronze batch, API → PostgreSQL → Kafka → Bronze speed, Bronze → Silver + rejets, Silver → Gold + Iceberg, Gold → PostgreSQL → Superset, Silver → MLflow + Gold sentiment | dans le catalogue |
| Audit des données personnelles | sur Silver et Bronze speed : colonnes au nom sensible (`creator`, `author`, `email`, `phone`…), puis recherche par expressions régulières d'emails, de téléphones et d'adresses IPv4 dans `title`, `description`, `text`, `content` | `lakehouse/governance/rgpd_audit_report.json` |
| Droit à l'effacement (art. 17) | compte les articles d'un média (`--erase-source`) ou d'un article (`--erase-article`) dans Silver. Par défaut c'est une **simulation** ; avec `--execute`, le `DELETE` Delta ne concerne que Silver. L'effacement multi-systèmes reste une opération manuelle à orchestrer. | `lakehouse/governance/erasure_audit.jsonl` |
| Pseudonymisation et masquage | fonctions `pseudonymize_value` (HMAC-SHA256, sel secret `RGPD_SALT`, résultat `pseudo_` + 16 caractères), `mask_pii_text` et `anonymize_dataframe`. Le nettoyage masque titre, description et texte avant la publication Silver. | `jobs/cleaning.py`, `jobs/governance_rgpd.py` |
| Rétention | le dry-run compte les lignes Delta expirées avec leur date métier ; `--execute` supprime ces lignes puis applique le délai VACUUM de la couche. Les tables sans timestamp exploitable sont explicitement ignorées. | `--enforce-retention` |

Politique de conservation par couche (`RETENTION_POLICY`) : Bronze 90 jours, rejets 30 jours, Silver 365 jours, Gold 1 095 jours, Iceberg 365 jours. Toute table qui n'est pas sous `bronze/`, `rejects/`, `silver/` ou `iceberg/` est classée Gold. La purge est explicite (dry-run par défaut) ; elle ne synchronise pas automatiquement PostgreSQL ni MinIO. Les tables non-Delta ou sans colonne de date exploitable sont rapportées comme ignorées, jamais supprimées selon leur date de fichier.

Ce que contiennent vraiment les couches :

- **Bronze batch** garde la colonne `creator` des CSV : 9 913 lignes sur 22 611 portent un nom d'auteur.
- **Bronze speed** n'en a pas : `creator` y est toujours vide.
- **Silver et Gold** n'ont aucune colonne nominative : la minimisation se fait dans `cleaning.py`, qui ne garde pas `creator`.
- Les textes de Silver sont masqués avant écriture. L'audit du 20 décembre 2026 sur 116 855 articles Silver trouve 0 email, 0 téléphone et 0 IP.

Contrôle d'accès : le rôle PostgreSQL `bi_reader` lit uniquement le schéma `gold`. Grafana utilise ce rôle. Commandes : [`execution.md`](execution.md#9-gouvernance-et-rgpd).

## 8. Organisation du code

| Fichier | Rôle |
|---|---|
| `jobs/common.py` | chemins du lakehouse, lecture de `.env`, connexions PostgreSQL / Kafka / Connect / MinIO, schéma `source_articles`, copie vers MinIO |
| `jobs/spark_session.py` | session Spark locale avec Delta ; `run_cli` pour les jobs autonomes |
| `jobs/text_features.py` | fonctions pures : rubriques, nettoyage de texte, normalisation de lien, `article_id`, choix du texte |
| `jobs/download_newsdata.py` | téléchargement des archives CSV |
| `jobs/fetch_news_api.py` | collecteur API → PostgreSQL |
| `jobs/stream_scheduler.py` | collecte en boucle (quasi temps réel) |
| `jobs/register_debezium.py` | création ou mise à jour du connecteur Debezium |
| `jobs/cdc_to_bronze.py` | Kafka → Bronze speed |
| `jobs/bronze_delta.py` | lecture des CSV, découpage 80/20, écriture Bronze |
| `jobs/cleaning.py` | règles Silver et rejets |
| `jobs/quality_expectations.py` | règles Great Expectations |
| `jobs/transforms.py` | union Bronze → Silver + contrôle + écriture |
| `jobs/build_lakehouse.py` | Bronze batch + Silver + copie MinIO |
| `jobs/silver_delta.py` | Silver seul (sans réécrire Bronze) |
| `jobs/gold_cube.py`, `jobs/gold_olap.py` | couche Gold |
| `jobs/ml_train.py`, `jobs/ml_sentiment.py` | Machine Learning |
| `jobs/export_gold_to_postgres.py` | copie 13 tables Gold (Delta) dans le schéma PostgreSQL `gold` de `news_dw`, pour les outils de restitution (Superset) |
| `jobs/delta_log_audit.py` | audit Delta : journal `_delta_log`, historique, time travel, VACUUM de Silver |
| `jobs/iceberg_lakehouse.py` | démonstration Apache Iceberg : copie de Silver, snapshots, évolution de schéma, time travel |
| `jobs/governance_rgpd.py` | gouvernance : catalogue de métadonnées, lignage, audit des données personnelles, droit à l'effacement, pseudonymisation |
| `jobs/load_source.py` | ancien chemin : charge les 20 % de CSV récents dans PostgreSQL |
| `dags/news_lakehouse_dag.py` | DAG Airflow |
| `tests/` | tests unitaires et de non-régression |
| `backups/` | instantané du lakehouse initial (version 26 621 articles) et export SQL de `source_articles` |

### Ancien chemin speed (conservé mais inactif)

Dans la première version, les 20 % de CSV les plus récents étaient insérés dans PostgreSQL par `jobs/load_source.py`, puis captés par Debezium (`corpus = 'newsdata'`). Ce chemin est remplacé par l'API. Le code reste disponible : `load_source.py`, et dans `bronze_delta.py` les fonctions `write_speed_file`, `load_speed_from_postgres` et `write_speed_postgres`, qui ne sont plus appelées. Pour le réactiver, il faut lancer `load_source.py` et mettre `CDC_SOURCE_FILTER=all`. Un test de non-régression vérifie que `build_lakehouse` n'écrase jamais Bronze speed avec les CSV.
