# Installer et lancer le projet

Ce guide explique comment faire tourner la plateforme, à la main ou avec Airflow. Le fonctionnement de chaque étape est décrit dans [`architecture.md`](architecture.md).

## Prérequis

| Outil | Pourquoi |
|---|---|
| Docker Desktop | Kafka, Zookeeper, PostgreSQL, Debezium, MinIO, Airflow |
| Python 3.11 | jobs lancés depuis la machine hôte (le conteneur Airflow utilise aussi 3.11) |
| Java 17 | Spark, uniquement pour lancer les jobs Spark hors Docker |
| Windows : `winutils.exe` dans `C:\hadoop\bin` | Spark sous Windows (`HADOOP_HOME` pour un autre dossier) |
| Clé API NewsData.io (gratuite) | chemin speed |

Au premier lancement, Spark télécharge les JAR Delta Lake dans `.ivy2/` : il faut un accès Internet.

## 1. Installation

```bash
python -m venv venv
venv\Scripts\activate            # Windows  (Linux/Mac : source venv/bin/activate)
pip install -r requirements.txt
pip install boto3 vaderSentiment "pyiceberg[sql-sqlite]"   # utilisés par le code mais absents de requirements.txt
```

Copier `.env.example` en `.env` et remplir la clé :

```env
NEWSDATA_API_KEY=votre_cle
NEWSDATA_LANGUAGE=en
NEWSDATA_MAX_PAGES=1
NEWSDATA_TIMEOUT_S=15
API_POLL_INTERVAL_SECONDS=600
CDC_SOURCE_FILTER=api
```

`.env` est ignoré par Git : ne jamais y mettre de clé dans un fichier versionné.

## 2. Démarrer l'infrastructure

Depuis la racine du projet :

```bash
docker compose up -d
```

Cela démarre Zookeeper, Kafka, PostgreSQL (avec `wal_level=logical`), MinIO et Kafka Connect (Debezium).

## 3. Première initialisation (une seule fois)

```bash
python -m jobs.download_newsdata     # télécharge les 5 archives CSV dans data/newsdata
python -m jobs.fetch_news_api        # crée la table source_articles et insère les premiers articles API
python -m jobs.register_debezium     # crée le connecteur news-cdc (attendre que Connect réponde sur :8083)
```

La table `source_articles` doit exister avant d'enregistrer le connecteur : c'est pour cela que la collecte API passe en premier.

Vérifier le connecteur : <http://localhost:8083/connectors/news-cdc/status> doit afficher `RUNNING`.

## 4. Lancer le pipeline à la main

Dans cet ordre, depuis la racine du projet :

```bash
python -m jobs.fetch_news_api    # API -> PostgreSQL
python -m jobs.cdc_to_bronze     # Kafka -> Bronze speed
python -m jobs.build_lakehouse   # Bronze batch + Silver + Great Expectations + MinIO
python -m jobs.gold_cube         # cube, réconciliation, indicateurs
python -m jobs.ml_train          # classification de rubrique + MLflow
python -m jobs.ml_sentiment      # sentiment (VADER + MLlib)
python -m jobs.gold_olap         # schéma en étoile + requêtes OLAP, avec les sentiments
```

**ML : à lancer de préférence depuis Airflow.** Depuis le 8 décembre, `mlflow.db` enregistre les dossiers d'artefacts avec le chemin du conteneur (`file:///opt/airflow/project/mlruns/<id>`). C'est ce qui permet à `ml_train` de réussir sous Airflow. Lancés sous Windows, `ml_train` et `ml_sentiment` n'écriraient plus leurs artefacts dans le dossier `mlruns/` du projet. Et si une expérience est supprimée puis recréée sous Windows, elle reprend un chemin `C:/…` qui refait échouer Airflow (`PermissionError: '/C:'`).

Autres commandes utiles :

| Commande | Effet |
|---|---|
| `python -m jobs.stream_scheduler` | collecte API en boucle toutes les `API_POLL_INTERVAL_SECONDS` secondes (Ctrl+C pour arrêter) |
| `python -m jobs.silver_delta` | reconstruit Silver sans réécrire Bronze batch |
| `python -m jobs.bronze_delta` | réécrit uniquement Bronze batch |
| `python -m jobs.delta_log_audit` | audit du journal `_delta_log`, historique, time travel, puis **VACUUM de Silver** (modifie la table) |
| `python -m jobs.iceberg_lakehouse` | démonstration Apache Iceberg dans `lakehouse/iceberg` (demande `pip install "pyiceberg[sql-sqlite]"`) |
| `python -m jobs.export_gold_to_postgres` | copie les tables Gold dans PostgreSQL, schéma `gold` (tables rafraîchies à chaque lancement) |
| `python -m jobs.governance_rgpd` | catalogue de métadonnées, lignage, audit des données personnelles ; options `--erase-source`, `--erase-article`, `--execute` (voir section 9) |

Ces quatre derniers scripts ne sont pas dans le DAG Airflow. `iceberg_lakehouse` utilise des chemins relatifs : il faut le lancer depuis la racine du projet. L'exporteur Gold résout ses chemins Delta à partir de son propre fichier.

`export_gold_to_postgres` lit ses propres variables `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD` (par défaut `localhost`, `5432`, `news_dw`, `admin`, `admin`), et non les variables `POSTGRES_*` des autres jobs. Dans le conteneur Airflow, utiliser `PG_HOST=host.docker.internal` pour joindre le PostgreSQL exposé sur l'hôte. Explications : [`delta_iceberg.md`](delta_iceberg.md).

## 5. Lancer avec Airflow

Toujours depuis la racine du projet, pour que les conteneurs Airflow partagent le réseau de `docker-compose.yml` :

```bash
docker compose -f docker-compose.airflow.yml up -d --build
```

1. Ouvrir <http://localhost:8080> (identifiant `admin`, mot de passe `admin`).
2. Le DAG `news_lakehouse_pipeline` est en pause à la création : l'activer.
3. Il tourne ensuite toutes les 6 heures. Pour un passage immédiat : bouton « Trigger DAG ».

Les journaux de chaque tâche sont dans `airflow_logs/dag_id=news_lakehouse_pipeline/`.

L'infrastructure de l'étape 2 doit tourner et le connecteur Debezium doit être enregistré : Airflow ne s'en charge pas.

## 6. Dashboards avec Superset

Prérequis : l'infrastructure de l'étape 2 tourne, et la couche Gold a été construite.

```bash
python -m jobs.export_gold_to_postgres                          # Gold (Delta) -> PostgreSQL, schéma gold
Get-Content sql\gold_bi.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1
docker compose -f docker-compose.superset.yml up -d --build     # depuis la racine du projet
```

Depuis Docker/Airflow, lancer l'export sans l'entrypoint Airflow (utile lorsque sa base de métadonnées n'est pas démarrée) :

```powershell
docker compose -f docker-compose.airflow.yml run --rm --no-deps --entrypoint python -e PG_HOST=host.docker.internal airflow-webserver -m jobs.export_gold_to_postgres
```

L'exporteur ajoute les colonnes manquantes de façon nullable sans supprimer les colonnes existantes, puis rafraîchit les lignes dans une transaction. Il préserve ainsi les vues et droits ; une colonne existante obligatoire absente du Delta reste une erreur explicite à migrer manuellement.

Le premier `--build` télécharge l'image Superset, qui est volumineuse : prévoir plusieurs Go libres sur le disque. Au premier démarrage, le conteneur prépare sa base et crée le compte admin, ce qui prend une à deux minutes. Pour suivre l'avancement : `docker logs -f bigdata-superset`.

1. Ouvrir <http://localhost:8088> (identifiant `admin`, mot de passe `admin`).
2. Créer d'abord le rôle de lecture seule (section 9), puis *Settings → Database Connections → + Database → PostgreSQL* :
   ```
   postgresql+psycopg2://bi_reader:<mot_de_passe>@bigdata-postgres:5432/news_dw
   ```
   `bigdata-postgres` est le nom du conteneur, et `postgres` (nom du service) fonctionne aussi. Si aucun des deux n'est trouvé, essayer `host.docker.internal:5432`. Ne pas conserver le compte `admin` pour les outils BI.
3. *Datasets → + Dataset* : choisir le schéma `gold`, puis une table (par exemple `reconciliation`, `cube`, `fact_news`).
4. Construire les graphiques et les dashboards à partir de ces datasets.

Historique vérifié : une configuration précédente contenait une base `admin`, 8 datasets (`indicateurs`, `reconciliation`, `cube`, `olap_ranking_categories`, `olap_ranking_sources`, `olap_ranking_keywords`, `olap_rollup`, `olap_heures`) et un dashboard brouillon « News Intelligence - Lakehouse BI » de 8 graphiques (détail dans [`avancement.md`](avancement.md)). Ces éléments n'ont pas été confirmés comme actifs à la passation du 13 décembre : Superset n'est pas démarré. Toute configuration retrouvée dans `superset_home` doit être vérifiée avant publication.

Après chaque passage du pipeline, relancer `export_gold_to_postgres` pour rafraîchir les données vues par Superset, **après** `gold_cube` et `gold_olap`. Sinon le dashboard mélange des tables de deux versions différentes. Ensuite, rafraîchir le dashboard (menu ⋯ → *Refresh dashboard*), car Superset garde les résultats en cache.

Les vues `gold.v_sentiment_by_theme`, `gold.v_sentiment_daily`, `gold.v_daily_trends`, `gold.v_speed_hourly` et `gold.v_media_by_country` sont définies dans `sql/gold_bi.sql`. Exécuter ce fichier après l'export ; les vues restent attachées aux tables lors des exports suivants.

Dans Superset, créer un dataset sur chacune des vues nécessaires, puis les graphiques correspondants (sentiment par rubrique/jour, tendance par jour, volume Speed horaire, médias/pays). Ajouter les graphiques au dashboard existant, enregistrer, puis activer l'interrupteur **Published** dans les propriétés du dashboard. L'interface n'étant pas démarrée dans la session, cette publication reste une étape manuelle.

### Grafana (optionnel)

Le dépôt ne comporte pas de service Grafana dans la stack principale. Une stack facultative et provisionnée est préparée :

1. Copier `.env.example` vers `.env` et renseigner les secrets réels :
   ```env
   RGPD_SALT=<sel-long-aleatoire>
   BI_READER_PASSWORD=<mot-de-passe-bi-reader>
   GRAFANA_ADMIN_PASSWORD=<mot-de-passe-grafana>
   ```
2. Appliquer la configuration PostgreSQL et finaliser `bi_reader` :
   ```powershell
   Get-Content sql\gold_bi.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1
   Get-Content sql\bi_reader.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1
   docker exec -it bigdata-postgres psql -U admin -d news_dw
   ```
   Dans le prompt `psql`, saisir `\password bi_reader`, puis confirmer la même valeur que `BI_READER_PASSWORD`.
3. Vérifier les droits et les vues :
   ```powershell
   docker exec bigdata-postgres psql -U admin -d news_dw -c "SELECT count(*) FROM gold.fact_news;"
   docker exec bigdata-postgres psql -U bi_reader -d news_dw -c "SELECT count(*) FROM gold.v_sentiment_by_theme;"
   docker exec bigdata-postgres psql -U admin -d news_dw -c "SELECT count(*) FROM information_schema.views WHERE table_schema='gold';"
   ```
4. Démarrer PostgreSQL et Grafana :
   ```powershell
   docker compose up -d postgres
   docker compose -f docker-compose.grafana.yml up -d
   ```
5. Ouvrir <http://localhost:3000>. Le datasource PostgreSQL `News DW (bi_reader)` et le dashboard « News Intelligence - Monitoring » sont provisionnés depuis `grafana/`.

La dimension pays vaut actuellement « non disponible » dans les données ; le panneau médias par pays sert de point d'extension, pas de mesure géographique fiable.

## 7. Consulter les résultats

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |
| MinIO (console) | http://localhost:9001 | admin / password123 |
| MinIO (API S3) | http://localhost:9000 | admin / password123 |
| Kafka Connect | http://localhost:8083 | — |
| Kafka | localhost:29092 (hôte), kafka:9092 (Docker) | — |
| PostgreSQL | localhost:5432, base `news_dw` | admin / admin |
| MLflow | http://localhost:5000 après `mlflow ui --backend-store-uri sqlite:///mlflow.db` | — (sous Windows, les runs et métriques s'affichent, mais pas les artefacts des runs faits dans Airflow : leur chemin est celui du conteneur) |

Fichiers produits :

| Fichier | Contenu |
|---|---|
| `lakehouse/quality/latest.json` | résultat Great Expectations |
| `lakehouse/models/latest_ml_report.json` | résumé du dernier entraînement de rubrique |
| `lakehouse/models/artifacts_*/` | rapport de classification et matrice de confusion par modèle |
| `lakehouse/models/best_topic_model/` | meilleur modèle Spark |

Les tables Delta, `mlflow.db` et `mlruns/` ne sont pas dans Git : on les reconstruit avec le pipeline.

## 8. Lancer les tests

```bash
python -m unittest discover -s tests -t .
```

Les tests n'appellent ni l'API, ni PostgreSQL, ni Kafka (tout est simulé). `test_ml_pipeline` démarre une session Spark locale et demande Java. `test_batch_csv_loader_still_works` est ignoré si les CSV ne sont pas téléchargés. `test_governance_rgpd` (13 tests, sans Spark) fabrique de petites tables Delta dans un dossier temporaire : il ne touche jamais au vrai `lakehouse/`. Pour le lancer seul : `python -m pytest -v tests/test_governance_rgpd.py`.

## 9. Gouvernance et RGPD

Présentation : [`GOUVERNANCE_RGPD.md`](GOUVERNANCE_RGPD.md). Le script n'a pas besoin de Spark, sauf pour un effacement réel, et peut être lancé de n'importe quel dossier.

```bash
python -m jobs.governance_rgpd                                   # catalogue + lignage + audit des données personnelles
python -m jobs.governance_rgpd --erase-source "bbc"              # droit à l'effacement : SIMULATION (rien n'est supprimé)
python -m jobs.governance_rgpd --erase-article "<article_id>"    # idem pour un seul article
```

Résultats dans `lakehouse/governance/` : `data_catalog.json`, `rgpd_audit_report.json`, et `erasure_audit.jsonl` (journal en ajout : une ligne par demande, cible pseudonymisée). Sous Windows CMD : `type lakehouse\governance\erasure_audit.jsonl`.

`--execute` lance un vrai `DELETE` dans Silver. **À éviter pour une démonstration** :

- la table Silver est entièrement réécrite au `build_lakehouse` suivant, donc les articles supprimés reviennent ;
- ils restent lisibles par time travel jusqu'au VACUUM ;
- ils restent aussi dans Bronze, Gold, PostgreSQL et MinIO.

Pour la soutenance, la simulation suffit.

Pseudonymisation : définir un sel secret dans `.env` (`RGPD_SALT=...`) ou dans l'environnement. Aucun sel de repli n'est codé en dur ; le programme échoue explicitement s'il doit pseudonymiser sans sel.

### Rôle PostgreSQL en lecture seule (`bi_reader`)

Créer le rôle et lui accorder uniquement la lecture du schéma `gold` :

```bash
Get-Content sql\bi_reader.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1
docker exec -it bigdata-postgres psql -U admin -d news_dw
```

- Dans le prompt `psql`, définir le secret sans l'inscrire dans le dépôt : `\password bi_reader`.
- Le script révoque explicitement les droits de `bi_reader` et de `PUBLIC` sur `public.source_articles` si cette table existe.
- `ALTER DEFAULT PRIVILEGES` est **indispensable** pour les futures tables Gold. L'exporteur met à jour les tables existantes par `TRUNCATE/INSERT`, ce qui préserve les droits et les vues ; il ajoute les colonnes entrantes manquantes et refuse une colonne obligatoire incompatible sans migration explicite.
- Vérifier :
  - `docker exec -it bigdata-postgres psql -U admin -d news_dw -c "\du"` pour la liste des rôles ;
  - `docker exec -it bigdata-postgres psql -U bi_reader -d news_dw -c "SELECT count(*) FROM gold.fact_news;"`, qui doit marcher ;
  - la même requête sur `public.source_articles`, qui doit répondre `permission denied`.
- Pour que Superset en profite, remplacer `admin:admin` par `bi_reader:<mot_de_passe>` dans l'URI de la connexion (Settings → Database Connections → Edit).

L'exporteur conserve désormais les tables PostgreSQL en place (TRUNCATE/INSERT) pour préserver les vues, droits et dépendances. Il s'arrête explicitement si le schéma d'une table Gold a changé : une migration est alors nécessaire.

Les options `--mask-silver` et `--enforce-retention` s'exécutent indépendamment des options d'effacement. La rétention en dry-run ne supprime rien ; avec `--execute`, seules les lignes Delta dont la date de référence dépasse la durée configurée sont supprimées, puis VACUUM respecte le délai de grâce défini. Après une purge, reconstruire Gold, réexporter PostgreSQL et republier MinIO. Le droit à l'effacement réel reste à traiter comme une opération multi-systèmes : l'option actuelle ne supprime pas automatiquement les données de Bronze, PostgreSQL, MinIO ni les sauvegardes.

## Variables d'environnement

Toutes sont facultatives sauf la clé API. Les adresses changent seules selon qu'on est dans Docker ou sur l'hôte.

| Variable | Défaut | Rôle |
|---|---|---|
| `NEWSDATA_API_KEY` | — | clé de l'API NewsData.io |
| `NEWSDATA_LANGUAGE` | `en` | langue des articles API |
| `NEWSDATA_MAX_PAGES` | `1` | pages par groupe de catégories |
| `NEWSDATA_TIMEOUT_S` | `15` | délai d'attente HTTP |
| `API_POLL_INTERVAL_SECONDS` | `600` | intervalle de `stream_scheduler` |
| `CDC_SOURCE_FILTER` | `api` | `api` : articles API seulement ; `all` : aussi les anciennes lignes CSV |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `localhost` ou `postgres`, `5432`, `news_dw`, `admin`, `admin` | connexion PostgreSQL |
| `KAFKA_BOOTSTRAP` | `localhost:29092` ou `kafka:9092` | Kafka |
| `CONNECT_URL` | `http://localhost:8083` ou `http://connect:8083` | Kafka Connect |
| `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET` | `http://localhost:9000` ou `http://minio:9000`, `admin`, `password123`, `news-lakehouse` | MinIO |
| `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS` | `local[*]`, `2g`, `8` | Spark |
| `HADOOP_HOME` | `C:\hadoop` | dossier de `winutils.exe` sous Windows |
| `ML_NUM_FEATURES`, `ML_MIN_DOC_FREQ` | `10000`, `2` | TF-IDF du modèle de rubrique |
| `MLFLOW_ARTIFACTS_DIR` | `mlruns/` (ou `C:/news_mlruns` si le chemin Windows est trop long) | dossier des artefacts MLflow, utilisé seulement à la création de l'expérience. Les expériences existantes pointent vers `/opt/airflow/project/mlruns` : ne pas les recréer depuis Windows |
| `QUALITY_DIR` | `lakehouse/quality` | dossier du rapport Great Expectations |
| `RGPD_SALT` | sel écrit dans `governance_rgpd.py` (public) | sel secret de la pseudonymisation HMAC-SHA256 ; à définir dans `.env` |

## Dépannage

| Symptôme | Cause probable |
|---|---|
| `NEWSDATA_API_KEY manquante ou invalide` | `.env` absent ou clé laissée à `YOUR_API_KEY` |
| `HTTP 429` / quota atteint | limite du plan gratuit NewsData.io : attendre ou réduire la fréquence |
| `Aucun nouvel evenement pertinent` dans `cdc_to_bronze` | normal s'il n'y a pas de nouvel article API ; sinon vérifier le statut du connecteur |
| `Great Expectations : ECHEC` puis arrêt | une règle qualité a échoué : voir `failed_expectations` dans `lakehouse/quality/latest.json` |
| `PermissionError: '/C:'` dans `ml_train` sous Airflow | expérience MLflow (re)créée sous Windows : son dossier d'artefacts est un chemin `C:/…` que le conteneur ne peut pas créer. Corrigé le 8 décembre en réécrivant `artifact_location` dans la table `experiments` de `mlflow.db` (ancienne base gardée dans `mlflow.db.win.bak`) |
| `ModuleNotFoundError: vaderSentiment` ou `boto3` | `pip install vaderSentiment boto3` |
| `Bronze vide` | lancer `build_lakehouse` (ou `bronze_delta`) avant Silver |
| Conteneurs Airflow en `Exited (137)` | conteneurs tués, souvent par manque de mémoire ou un redémarrage de Docker : `docker compose -f docker-compose.airflow.yml up -d` |
| Tables OLAP avec moins d'articles que `fact_news` | `gold_olap` s'est arrêté en cours de route : le relancer, puis relancer `export_gold_to_postgres` |
| Graphiques Superset qui ne tombent pas sur le même total | l'export PostgreSQL a été fait entre `gold_cube` et `gold_olap`, ou avant le dernier `gold_olap` : relancer `export_gold_to_postgres`, puis rafraîchir le dashboard |
| Silver plus récent que Gold | `gold_cube` ou `gold_olap` n'a pas tourné après `build_lakehouse` (tâche arrêtée ou marquée en échec) : « Clear » sur ces tâches dans Airflow, ou les lancer à la main |
| `permission denied for table ...` pour `bi_reader` après un export | les tables `gold` ont été recréées sans droits : lancer le `ALTER DEFAULT PRIVILEGES` de la section 9, puis refaire le `GRANT SELECT ON ALL TABLES` |
| Superset vide après connexion | créer les datasets sur le schéma `gold` ; si le schéma est absent, lancer d'abord `export_gold_to_postgres` |
| Avertissements pandas 3 et `BlockManagerId ... is null` dans les journaux | bruit connu, sans effet sur le résultat |

## Repartir de l'état initial

`backups/lakehouse_initial/` contient le lakehouse de la première version (26 621 articles, speed issu des CSV) et `backups/source_articles_backup.sql` un export de la table PostgreSQL. Attention avant de supprimer `lakehouse/` : Bronze batch, Silver et Gold se reconstruisent à partir des CSV, mais **Bronze speed n'existe que là**. `cdc_to_bronze` ne lit que les messages Kafka pas encore validés : pour le reconstruire, il faut réinitialiser les offsets du groupe `bronze-speed`, et seuls les messages encore conservés par Kafka seront relus. Les articles restent aussi dans la table PostgreSQL `source_articles`.
