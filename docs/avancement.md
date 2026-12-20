# Avancement du projet

Plateforme de veille sur l'actualité. Architecture **Lambda**. Données NewsData.io (archives CSV sous licence CC BY 4.0, et API en temps réel). Livraison du cahier des charges : **13 décembre 2026**.

Dépôt : https://github.com/imane-mekkaoui/news-intelligence-bigdata

Mise à jour : **20 décembre 2026, 21:45**. Cette section fait foi pour l'état vérifié aujourd'hui. L'historique du 13 décembre est conservé plus bas.

## Vérification du 20 décembre 2026

Le projet a été reconstruit sur **6 rubriques**, archives 2026 comprises, puis Gold, PostgreSQL et les dashboards ont été réalignés. Les chiffres ci-dessous ont été relus dans les tables Delta, PostgreSQL, les rapports de jobs et les interfaces.

### Données et lakehouse

- Bronze batch : **120 384** lignes. Bronze speed : **5 653** lignes CDC CSV 2021 + **37** articles API du 20 décembre.
- Silver : **116 855** articles. Rejets : **9 219**. Great Expectations : **15/15**, `row_count` 116 855.
- Gold `fact_news` : **116 855** lignes, **3 170** médias, **6** rubriques, du **24 octobre 2021 au 20 décembre 2026**. Réconciliation : batch **111 689**, speed **5 166**.
- Rubriques : Business **32 902**, Sports **32 206**, World Politics **28 549**, Entertainment **9 593**, Science & Technology **7 179**, Health **6 426**.
- Années présentes : **2021** (24–26 octobre), **2022** (24 février–1er mars), **2025** (octobre–décembre), **2026** (archives sportives et géopolitiques, plus 37 articles API du 20 décembre).
- Pays : **129** modalités dans `dim_country`. **2 754** médias sur **3 170** ont un pays renseigné. Les sources `.com` sans pays NewsData restent `non disponible`.
- MinIO : bucket `news-lakehouse` présent, **2 104** fichiers après `gold_olap`.
- Collecte API : **37** articles dans `public.source_articles`, déjà passés par `cdc_to_bronze` et visibles dans Silver / Gold.

### Machine Learning

- Rubrique, régression logistique : accuracy 0,8422, F1 **0,8327**. Naive Bayes : F1 0,8082. Le modèle est entraîné sur les 6 rubriques, Sports compris.
- Sentiment : **114 815** prédictions. Régression logistique F1 **0,7980**. Naive Bayes F1 **0,7008**.
- `fact_news.sentiment_id` : 0 non classé **2 040** ; 1 positive **62 526** ; 2 neutral **17 776** ; 3 negative **34 513**.

### PostgreSQL, BI et orchestration

- Schéma `gold` : tables Gold exportées et **5 vues**. `gold.fact_news = 116 855`, `gold.articles_sentiment = 114 815`.
- `dim_date` : **2021-10-24** → **2026-12-20**.
- `v_media_by_country` affiche des pays réels (`india`, `united states of america`, `united kingdom`, `germany`, …) et encore `non disponible` pour une partie des médias.
- `v_speed_hourly` contient **13** heures : 12 heures du Speed CSV 2021, plus **37** articles API le 20 décembre 2026 à 7 h.
- Rôle `bi_reader` : lecture de `gold.fact_news` et des 6 rubriques autorisée.
- Superset http://localhost:8088 : dashboard **News Intelligence - Lakehouse BI** publié, total affiché **117k**, réconciliation avec Sports.
- Grafana http://localhost:3000 : dashboard **News Intelligence - Monitoring**, fenêtre 23 octobre 2021 – 21 décembre 2026, légende des tendances avec les 6 rubriques, Sports compris.
- Airflow http://localhost:8080 : DAG `news_lakehouse_pipeline` présent et **en pause**.
- Debezium `news-cdc` : connecteur et tâche **RUNNING**.

### Gouvernance et Iceberg

- Catalogue : **49** tables. Silver **116 855** lignes : 0 email, 0 téléphone, 0 IP. Bronze speed **5 690** lignes, conserve `creator` et encore 26 emails, 1 téléphone, 4 IP.
- Simulation d'effacement `bbc` : dry-run uniquement, **95** articles identifiés. Aucune purge ni rétention `--execute`.
- Iceberg `articles_iceberg` : snapshot 1 = **111 689** (batch), snapshot 2 = **116 855** (après speed). Colonnes `theme` et `source_name` présentes.

### Correctifs de cette remise en route

- `jobs/iceberg_lakehouse.py` lit `theme` et `source_name`.
- `jobs/export_gold_to_postgres.py` exporte les colonnes `decimal` en flottants.
- `Dockerfile.airflow` réépingle SQLAlchemy 1.4 pour Airflow 2.10.
- Dashboard Grafana : fenêtre octobre 2021 et cast `heure::int` pour le flux Speed.
- `requirements.txt` déclare `sqlalchemy`, `boto3`, `vaderSentiment` et `pyiceberg[sql-sqlite]`.
- Image MinIO : `minio/minio`.

## Vérification complète de l'existant & mise à jour du 13 décembre 2026

Cette section décrit l'état vérifié le 13 décembre 2026. Elle est conservée comme historique. L'état courant est celui du 20 décembre, en tête de document.

### Synchronisation Gold & PostgreSQL

- **Silver** : `lakehouse/silver/articles` contient **21 315 articles**.
- **Gold** : `lakehouse/gold/fact_news` contient **21 315 lignes**, `lakehouse/gold/dim_sentiment` contient **4 modalités** et `lakehouse/gold/articles_sentiment` contient **19 809 prédictions**.
- **PostgreSQL `news_dw`** : le schéma `gold` contient actuellement **27 objets**, dont les tables Gold et les cinq vues de restitution définies dans `sql/gold_bi.sql`.
- Comptages vérifiés directement dans PostgreSQL : `gold.fact_news = 21 315`, `gold.dim_sentiment = 4`, `gold.articles_sentiment = 19 809`.
- [jobs/export_gold_to_postgres.py](jobs/export_gold_to_postgres.py) résout désormais les chemins Delta depuis la racine du dépôt, rafraîchit les tables existantes par `TRUNCATE/INSERT`, préserve les vues et permissions, ajoute les nouvelles colonnes entrantes de façon nullable et refuse explicitement une migration de schéma incompatible.
- Les premières tentatives d'export ont permis de contrôler les premières tables présentes, puis le premier export complet a été confirmé dans PostgreSQL. Le réexport du 13 décembre a aussi été terminé : les tables finales `dim_sentiment`, `fact_news` et `articles_sentiment` sont présentes et synchronisées.
- Les cinq vues SQL sont créées : `v_sentiment_by_theme`, `v_sentiment_daily`, `v_daily_trends`, `v_speed_hourly` et `v_media_by_country`.
- Les vues `v_sentiment_by_theme` et `v_daily_trends` totalisent chacune les 21 315 faits Gold. `v_speed_hourly` est vide avec les données actuelles : aucun article Speed actif n'est présent dans les lignes vérifiées.

### Machine Learning, sentiment et modèle en étoile

- [jobs/ml_sentiment.py](jobs/ml_sentiment.py) utilise les colonnes réelles de Silver `theme`, `source_name` et `published_at`. Les anciennes références `category`, `source_id` et `pubDate` ne sont plus utilisées pour la sélection des colonnes finales.
- [jobs/gold_olap.py](jobs/gold_olap.py) charge les prédictions de `gold/articles_sentiment`, joint `article_id` à Silver, puis associe le libellé du sentiment à `dim_sentiment` avant d'alimenter `fact_news.sentiment_id`.
- Répartition vérifiée dans `fact_news.sentiment_id` :
  - `0` — non classé : **1 506 articles** ;
  - `1` — positive : **5 563 articles** ;
  - `2` — neutral : **8 566 articles** ;
  - `3` — negative : **5 680 articles**.
- Les 21 315 articles sont donc comptés une fois dans la répartition, même si 1 506 restent associés au statut `non classe`.

### Gouvernance, RGPD et sécurité PostgreSQL

- [jobs/governance_rgpd.py](jobs/governance_rgpd.py) a été lancé pour générer le catalogue de données `lakehouse/governance/data_catalog.json` (25 tables), le rapport PII `lakehouse/governance/rgpd_audit_report.json` et le journal d'effacement `lakehouse/governance/erasure_audit.jsonl`.
- Le premier lancement du script a produit les artefacts RGPD plus tôt dans la journée. La génération a ensuite été confirmée avec le catalogue, le rapport PII et le journal de simulation.
- Le masquage PII est intégré à [jobs/cleaning.py](jobs/cleaning.py) avant l'écriture Silver. Sur les 21 315 lignes Silver vérifiées après masquage : **0 email, 0 téléphone, 0 adresse IP détectés** ; aucune colonne PII directe n'est présente dans les colonnes Silver.
- Le script prend désormais `RGPD_SALT` depuis l'environnement ou `.env`, sans sel de repli codé en dur. La rétention Delta propose dry-run et exécution, lit les dates des lignes, applique le délai VACUUM configuré et signale les tables sans timestamp exploitable.
- La simulation `--erase-source "bbc"` identifie **21 articles** dans Silver, sans suppression. Aucun `--execute` n'a été lancé pour l'effacement ou la rétention.
- Le dry-run de rétention indique que les données Gold datées de 2021 dépassent la limite déclarée de 3 ans. Cette observation ne vaut pas autorisation de purge.
- Le rôle `bi_reader` existe dans PostgreSQL. Il peut utiliser le schéma `gold` et lire `gold.fact_news` ; il n'a pas le droit d'insérer dans cette table. `public.source_articles` n'existe pas dans la base actuelle, mais le script `sql/bi_reader.sql` prévoit sa révocation explicite si la table est créée.
- Les tests ciblés RGPD et de non-régression passent : **18 tests**.

### Préparation BI Superset & Grafana

- [sql/gold_bi.sql](../sql/gold_bi.sql) contient les cinq vues SQL nécessaires aux sentiments, tendances quotidiennes, Speed horaire et médias par pays. Elles sont créées dans PostgreSQL.
- [sql/bi_reader.sql](../sql/bi_reader.sql) contient les commandes exactes de création du rôle, des droits `USAGE/SELECT` et des privilèges par défaut.
- [docker-compose.grafana.yml](../docker-compose.grafana.yml), [grafana/](../grafana/) et le dashboard JSON sont ajoutés. Le datasource provisionné utilise `news_dw` avec `bi_reader`.
- Superset n'est pas démarré actuellement. PostgreSQL est seul démarré parmi les conteneurs BI vérifiés à la passation. La publication, les datasets des nouvelles vues et le passage de la connexion de `admin` à `bi_reader` restent manuels.
- MinIO n'est pas démarré actuellement ; la copie distante des données Lakehouse n'est donc pas vérifiée.

## Ce qui a changé depuis la version précédente

| Avant | Maintenant |
|---|---|
| Speed = les 20 % de CSV les plus récents, rejoués par PostgreSQL et Debezium | Speed = **articles réels de l'API NewsData.io**, insérés dans PostgreSQL puis captés par Debezium |
| Silver : 26 621 articles, du 24 au 26 octobre 2021 | Silver : **21 583 articles** (21 315 batch + 268 API), de 2021 à 2026 |
| Pas de Machine Learning | Classification de rubrique (Spark MLlib + MLflow) et analyse de sentiment (VADER + MLlib) |
| Pas d'orchestration | **DAG Airflow** toutes les 6 heures, dans Docker |
| Pas de tests | 31 tests unitaires et de non-régression |
| Pas de gouvernance | Catalogue, lignage, audit des données personnelles, droit à l'effacement (`governance_rgpd.py`) |
| Delta seulement | Audit du journal Delta, time travel, VACUUM, et démonstration **Apache Iceberg** |
| Pas de restitution | Tables Gold copiées dans PostgreSQL (schéma `gold`), **dashboard Superset** de 8 graphiques |

## Déjà fait

### Données

Archives CSV : cinq fichiers, **28 264** lignes brutes, cinq rubriques, du **24 au 26 octobre 2021**.

| Fichier | Lignes |
|---|---|
| Business | 8 829 |
| Entertainment | 8 532 |
| Science & Technology | 5 437 |
| World Politics | 2 933 |
| Health | 2 533 |

Les **80 % les plus anciens (22 611 lignes)** alimentent Bronze batch.

API : `jobs/fetch_news_api.py` récupère les derniers articles en anglais sur les cinq rubriques (deux requêtes par passage, environ 20 articles reçus). Les articles déjà présents sont ignorés. Exemples de passages : 20 reçus, 1 ignoré, 17 doublons, 0 inséré (8 décembre, 00:00) ; 20 reçus, 18 ignorés, 2 insérés (8 décembre, 06:00) ; 20 reçus, 1 ignoré, 0 doublon, 18 insérés (8 décembre, 21:01). Bronze speed contient désormais **268 articles API**.

### Ingestion

- PostgreSQL (`source_articles`), Debezium (connecteur `news-cdc`) et Kafka (topic `news.public.source_articles`) fonctionnent.
- `jobs/cdc_to_bronze.py` lit le topic, ne garde que les articles API, dédoublonne sur le lien et ajoute les nouveaux à Bronze speed. Les offsets Kafka ne sont validés qu'après une écriture Delta réussie.
- Bronze speed contient **268 articles API** : 17 publiés le 6 décembre 2026, 85 le 7 décembre, 166 le 8 décembre. Par rubrique : World Politics 131, Business 77, Entertainment 24, Science & Technology 23, Health 13.
- Collecte quasi temps réel possible hors Airflow avec `jobs/stream_scheduler.py`.

### Lakehouse et qualité

- **Bronze** : 22 611 lignes batch + 268 lignes speed, telles que lues.
- **Silver** (version 12) : **21 583 articles**, **781 médias**. Texte retenu : `description` (20 471), `content` (689), `full_description` (423).
- **Rejets** : **1 296 lignes** (912 sans texte exploitable, 383 liens en double, 1 sans titre). 21 583 + 1 296 = 22 879 = 22 611 + 268.
- **Great Expectations** : 15 règles sur 15 respectées sur les 21 583 lignes (`lakehouse/quality/latest.json`).
- Les tables sont copiées dans MinIO, bucket `news-lakehouse`.

### Analytics (Gold)

Toutes les tables Gold sont cohérentes entre elles et construites sur Silver version 11 (21 565 articles, dont 250 API). Le prochain `gold_cube` + `gold_olap` intégrera les 18 articles API arrivés à 21:01.

Réconciliation batch / speed (`gold/reconciliation`) :

| Rubrique | Batch | Speed | Total | Part |
|---|---|---|---|---|
| Entertainment | 6 778 | 22 | 6 800 | 31,5 % |
| Business | 6 344 | 70 | 6 414 | 29,7 % |
| Science & Technology | 4 334 | 23 | 4 357 | 20,2 % |
| World Politics | 2 296 | 123 | 2 419 | 11,2 % |
| Health | 1 563 | 12 | 1 575 | 7,3 % |
| Toutes | 21 315 | 250 | 21 565 | 100 % |

Indicateurs : 21 565 articles, **770 médias**, 5 rubriques, du 24/10/2021 au 08/12/2026.

Volume par jour : 24 octobre 2021 : 5 592 ; 25 octobre 2021 : 15 723 ; 6 décembre 2026 : 17 ; 7 décembre 2026 : 85 ; 8 décembre 2026 : 148.

Schéma en étoile : `fact_news` (21 565 lignes), `dim_date` (45 heures distinctes), `dim_source` (770), `dim_category` (5), `dim_keyword` (46 606), `bridge_news_keyword` (101 656). Le cube compte 11 355 lignes. Les 9 tables OLAP (slice, dice, drill-down, roll-up, classements de médias, de rubriques et de mots-clés, agrégation, heures) ont toutes été réécrites par le `gold_olap` de 20:16-20:24 : `olap_ranking_categories`, `olap_heures`, `olap_agregation` et `olap_drilldown` totalisent bien 21 565 articles.

- Médias les plus présents : google (1 405), t-online (379), detik (362), news_de (282), thaifrx (256), cheatsheet (252), finanzen (242), ltn (241).
- Mots-clés les plus fréquents dans les titres : facebook (316), inzidenz (278), baldwin (257), covid (224), aktuell (220), michael (194), friends (168), landkreis (164).

### Machine Learning : classification de rubrique

Pipeline Spark MLlib TF-IDF (HashingTF 10 000 dimensions + IDF), deux modèles comparés, suivi MLflow (expérience `news-topic-classification`). Dernier run réussi : **8 décembre 2026, 21:14 UTC**, dans Airflow (run planifié de 12:00, 3ᵉ tentative), sur Silver version 12. Entraînement sur 17 172 articles batch, test sur 4 143 articles batch, puis évaluation séparée sur les **268 articles API** de 2026.

| Modèle | Accuracy | Précision | Rappel | F1 | Accuracy API | F1 API | Durée |
|---|---|---|---|---|---|---|---|
| **Régression logistique** (retenue) | 0,683 | 0,691 | 0,683 | **0,677** | 0,362 | 0,306 | 25 s |
| Naive Bayes | 0,628 | 0,637 | 0,628 | 0,631 | 0,317 | 0,270 | 9 s |

F1 par rubrique (régression logistique, jeu de test batch) :

| Rubrique | Précision | Rappel | F1 | Articles de test |
|---|---|---|---|---|
| Entertainment | 0,71 | 0,81 | 0,75 | 1 277 |
| Business | 0,63 | 0,75 | 0,69 | 1 236 |
| Science & Technology | 0,68 | 0,59 | 0,63 | 894 |
| World Politics | 0,75 | 0,50 | 0,60 | 437 |
| Health | 0,81 | 0,41 | 0,54 | 299 |

Health et World Politics ont un bon taux de précision mais un rappel faible : beaucoup de leurs articles sont classés dans une autre rubrique.

Le modèle retenu est enregistré dans MLflow sous `news-topic-classifier` (**version 2**, du 8 décembre à 21:18 ; la version 1 date du 7 décembre) et sauvegardé dans `lakehouse/models/best_topic_model`. Les artefacts (rapport `classification_report.json`, matrice de confusion, modèle) sont dans `mlruns/1/<run_id>/artifacts/`.

Rappel du run précédent (7 décembre, 12:42) : F1 0,666 sur le test batch et 0,396 sur l'API, mais mesuré sur 17 articles API seulement. Le nouveau chiffre (0,306 sur 268 articles) est plus fiable.

### Machine Learning : sentiment

**Premier run réussi le 8 décembre 2026 à 21:24 UTC**, dans Airflow, juste après `ml_train` (Silver version 12). Étiquettes de référence données par VADER (supervision faible), puis TF-IDF et deux modèles comparés dans l'expérience MLflow `news-sentiment-analysis`.

- **20 077 articles** analysés sur 21 583. Le script garde un article seulement si son titre + description contient plus de 10 caractères après suppression de tout ce qui n'est pas une lettre a-z : les 1 506 articles écartés sont des titres en écriture non latine : chinois (`ltn`, `ettoday`, `mingpao`), coréen (`segye`, `mk`), arabe (`shorouknews`, `arabic.rt`)…
- Étiquettes VADER : neutral 8 253 (41 %), negative 5 981 (30 %), positive 5 843 (29 %).
- Apprentissage sur 16 192 articles, test sur 3 885.

| Modèle | Accuracy | Précision | Rappel | F1 |
|---|---|---|---|---|
| **Régression logistique** (retenue) | 0,711 | 0,711 | 0,711 | **0,710** |
| Naive Bayes | 0,643 | 0,657 | 0,643 | 0,644 |

Ces métriques mesurent l'accord avec VADER, pas avec un jugement humain.

Le modèle retenu note ensuite les 20 077 articles. Il est d'accord avec VADER pour 92 % d'entre eux. Résultat : table `gold/articles_sentiment` (version 0) avec 8 617 neutral, 5 758 negative et 5 702 positive. Sur les 268 articles API : 154 positifs, 74 négatifs et 40 neutres. Le modèle n'est pas enregistré dans le registre MLflow, seuls les runs sont suivis.

Analyse par entité, sur les titres contenant le mot :

- « apple » (271 titres) : 48 % positifs, 35 % neutres, 17 % négatifs ;
- « ai » (2 541 titres) : 41 % neutres, 34 % positifs, 25 % négatifs. Ce chiffre est trompeur, car le filtre cherche la suite de lettres « ai » partout dans le titre (« s**ai**d », « ag**ai**n »…), pas le mot AI.

### Versionnement des tables : Delta Lake et Iceberg

Détail complet : [`delta_iceberg.md`](delta_iceberg.md).

- **Journal `_delta_log`** : chaque table a son historique. Silver et Bronze batch en sont à la version 12 (avec un checkpoint à la version 10), Bronze speed à la version 8, les rejets à la version 10, les tables Gold à la version 7 ou 8.
- **Time travel** : la version 0 de Silver (26 621 articles, ancien speed issu des CSV) est toujours lisible à côté de la version actuelle (21 583 articles).
- **VACUUM** : lancé sur Silver le 8 décembre par `jobs/delta_log_audit.py`. 0 fichier supprimé, car aucun fichier retiré n'a encore 7 jours.
- **Apache Iceberg** : `jobs/iceberg_lakehouse.py` a tourné avec succès le 8 décembre à 18:04, à partir de Silver version 8. Snapshot 1 : 21 315 articles batch. Évolution de schéma : ajout de la colonne `iceberg_ingest_tag`. Snapshot 2 : +152 articles speed, soit 21 467. Le time travel entre les deux snapshots fonctionne. La table Iceberg n'a pas été recréée depuis : elle ne contient pas les 116 articles API arrivés ensuite (Silver version 12 : 21 583).

### Restitution : PostgreSQL `gold` et Superset

- `jobs/export_gold_to_postgres.py` a été lancé vers 19:58 : **12 tables** sont dans le schéma `gold` de `news_dw` (`indicateurs`, `reconciliation`, `cube`, `fact_news`, `dim_date`, `dim_source`, `dim_category`, et 5 tables OLAP : `olap_heures`, `olap_rollup`, `olap_ranking_categories`, `olap_ranking_sources`, `olap_ranking_keywords`). **Cet export a eu lieu avant le `gold_olap` de 20:16** : les 5 tables OLAP de PostgreSQL contiennent donc encore l'ancienne version (21 417 articles), alors que `indicateurs`, `fact_news` et `reconciliation` en comptent 21 565 (voir « Problèmes connus »).
- **Superset 4.1.2** tourne (conteneur `bigdata-superset`, http://localhost:8088). La base PostgreSQL est connectée (`postgresql+psycopg2://admin:…@bigdata-postgres:5432/news_dw`), 8 datasets sont créés sur le schéma `gold`, et un dashboard **« News Intelligence - Lakehouse BI »** regroupe 8 graphiques. Le dashboard n'est pas publié (brouillon).

| Graphique | Type | Dataset (`gold.`) |
|---|---|---|
| Total Articles Validés | Grand nombre | `indicateurs` |
| Réconciliation Lambda (Batch vs Speed) | Tableau | `reconciliation` |
| Articles par Rubrique et Ingestion | Barres | `cube` |
| Répartition en % par Rubrique | Camembert | `olap_ranking_categories` |
| Top 15 Médias | Barres | `olap_ranking_sources` |
| Top Mots-Clés Actualités | Nuage de mots | `olap_ranking_keywords` |
| Évolution Quotidienne (OLAP Rollup) | Barres | `olap_rollup` |
| Volume d'Articles par Heure | Courbe | `olap_heures` |

### MLOps : Airflow

DAG `news_lakehouse_pipeline`, toutes les 6 heures : `fetch_news_api` → `cdc_to_bronze` → `build_lakehouse` → ([`gold_cube`, `ml_train`] → `ml_sentiment` → `gold_olap`). Cette dépendance permet de faire précéder la construction OLAP par les prédictions de sentiment.

Airflow a été **redémarré vers 20:10** après son arrêt de 18:10 (code 137). Depuis :

- **Run planifié de 12:00** (repris à 20:14) : `gold_olap` réussi (20:14-20:26), `ml_train` en échec aux tentatives 1 et 2 (20:29 et 20:34, toujours l'erreur `/C:`), puis **réussi à la tentative 3** (21:13-21:18), après la correction de `mlflow.db`. **`ml_sentiment` a ensuite réussi** (21:18-21:24). C'est la première fois que le DAG va jusqu'au bout.
- **Run manuel de 21:01** : `fetch_news_api` (18 articles insérés), `cdc_to_bronze` et `build_lakehouse` réussis (Silver version 12) ; `gold_cube` a été **marqué en échec à la main** à 21:13 (« State of this instance has been externally set to failed »), sans doute pour laisser passer le `ml_train` du run de 12:00 (une seule tâche à la fois). Gold n'a donc pas été reconstruit avec Silver 12.

**Correction MLflow** : avant la 3ᵉ tentative, les dossiers d'artefacts des trois expériences ont été réécrits dans `mlflow.db` avec le chemin du conteneur (`file:///opt/airflow/project/mlruns/<id>`). L'ancienne base est gardée dans `mlflow.db.win.bak`. Conséquence : MLflow est maintenant prévu pour Airflow. Lancé en local sous Windows, `ml_train` n'écrirait plus ses artefacts dans le dossier `mlruns/` du projet.

**Synchronisation du 13 décembre 2026** : Silver et Gold ont chacun 21 315 articles. `gold_olap` a reconstruit toutes les dimensions et agrégats, dont `fact_news` (21 315 faits) et `dim_sentiment` (4 modalités). L'export PostgreSQL a mis à jour les 22 tables Gold ; `articles_sentiment` contient 19 809 prédictions (1 506 articles non classés). Les cinq vues BI sont créées et lisibles par `bi_reader`. MinIO était indisponible : la publication distante n'est pas vérifiée.

### Gouvernance et RGPD

Présentation : [`GOUVERNANCE_RGPD.md`](GOUVERNANCE_RGPD.md). Détail technique : [`architecture.md`](architecture.md), section 7.

- `jobs/governance_rgpd.py` est **écrit, testé** (13 tests) et exécuté en lecture seule. Le catalogue des 25 tables Delta, le rapport d'audit PII et le journal de simulation d'effacement sont générés dans `lakehouse/governance/`.
- Audit après masquage : 0 email, 0 téléphone et 0 adresse IP détectés dans Silver. La simulation `--erase-source bbc` identifie 21 articles sans les supprimer. Les chiffres précédents (54 emails et faux positifs) sont historiques.
- Le dry-run de rétention indique que les données 2021 dépassent la limite déclarée de 3 ans en Gold (dont 21 315 faits). **Aucune purge n'a été exécutée** : l'effacement effectif supprimerait ces données analytiques et doit être approuvé après validation de la politique.
- Minimisation vérifiée : Bronze batch garde 9 913 noms d'auteurs (`creator`), qui ne passent ni dans Silver ni dans Gold.
- **Rôle PostgreSQL `bi_reader`** : créé et testé en lecture sur `gold.fact_news` et les vues BI. Son mot de passe n'est pas défini. `public.source_articles` n'existe pas dans cette base ; le script révoquera explicitement ses droits si la table est créée.

### Tests

Les tests ciblés RGPD et non-régression passent : 18 tests le 13 décembre 2026. Avertissement restant : PySpark ne prend pas encore entièrement en charge pandas 3.

## Problèmes connus

### Vérification des anciens points « Pas encore fait » et des problèmes connus

| Ancien point | État vérifié le 13 décembre 2026 |
|---|---|
| 1 — mélange de versions Gold dans Superset | **Corrigé sur les données** : Silver, Gold `fact_news` et PostgreSQL `gold.fact_news` comptent chacun 21 315 articles. |
| 2 — Gold en retard sur Silver | **Corrigé** : Gold a été reconstruit sur le Silver courant et réexporté vers PostgreSQL. |
| 3 — MLflow partagé entre Docker et Windows | **Partiellement résolu** : MLflow est prévu pour le conteneur. Le partage de `mlflow.db` reste une limite ; lancer le ML depuis Airflow reste recommandé. |
| 4 — 26 octobre disparu de Silver | **Non corrigé** : les archives sont arrêtées au modèle actuel et le chemin Speed vient désormais de l'API. |
| 5 — colonnes ML sentiment absentes | **Corrigé** : le script utilise `theme`, `source_name` et `published_at` ; le lien étoile est en place avec `dim_sentiment` et `fact_news.sentiment_id`. |
| 6 — dépendances ML non listées | **Non corrigé** : `vaderSentiment`, `boto3` et `pyiceberg` ne sont pas tous déclarés dans `requirements.txt`. |
| 7 — articles API déséquilibrés | **Non corrigé** : les données API restent déséquilibrées et la performance du modèle de rubrique reste limitée. |
| 8 — journaux Spark bruyants | **Limite sans blocage vérifiée** : les avertissements pandas et erreurs BlockManager ont été observés, mais les tâches OLAP concernées se sont terminées avec des résultats écrits. |
| 9 — copie MinIO complète | **Non corrigé** : MinIO n'est pas démarré dans l'état actuel ; aucune publication distante n'est vérifiée. |
| 10 — place disque et VACUUM | **Non corrigé** : la conservation physique du time travel reste une question d'exploitation et de place disque. |
| 11 — références Iceberg incorrectes | **Non corrigé** : `jobs/iceberg_lakehouse.py` nécessite une vérification avec les colonnes réelles de Silver avant une nouvelle reconstruction. |
| 12 — identifiants en clair | **Partiellement corrigé** : `.env.example` contient les nouvelles variables BI/RGPD, mais les secrets réels restent à définir et les identifiants de démonstration existants restent à sécuriser. |
| 13 — gouvernance incomplète | **Très avancé** : masquage actif, audit, catalogue, retenue dry-run, simulation d'effacement et rôle `bi_reader` sont en place. L'effacement multi-couches reste à finaliser. |

1. **Versions Silver/Gold/PostgreSQL** : corrigé le 13 décembre 2026. Silver, Gold `fact_news` et PostgreSQL `gold.fact_news` comptent chacun 21 315 articles ; les tables OLAP ont été reconstruites et réexportées.
3. **MLflow est réglé pour le conteneur seulement.** `ml_train` réussit de nouveau dans Airflow depuis que `mlflow.db` pointe vers `/opt/airflow/project/mlruns`. Mais la base reste partagée entre Windows et Docker : un run lancé en local sous Windows enregistrerait ses artefacts hors du projet, et une expérience recréée sous Windows remettrait un chemin `C:/…` qui casserait Airflow. Il faut lancer le ML uniquement depuis Airflow, ou séparer les bases (serveur MLflow dans Docker Compose). Les 9 anciens runs `FAILED` restent visibles dans MLflow.
4. **Le 26 octobre 2021 a disparu de Silver.** Les 20 % de CSV les plus récents (5 653 lignes, essentiellement le 26 octobre) passaient autrefois par le chemin speed. Ils ne sont plus chargés nulle part depuis que le speed vient de l'API.
5. **Sentiment et modèle en étoile** : les prédictions utilisent les colonnes Silver `theme`, `source_name` et `published_at`. `gold.dim_sentiment` contient quatre modalités, `fact_news.sentiment_id` les relie aux faits et PostgreSQL reçoit aussi les 19 809 lignes de `articles_sentiment`. Les 1 506 articles non scorés gardent la modalité `non classe`. MinIO reste indisponible ; les limites linguistiques du corpus subsistent.
6. **Dépendances** : `vaderSentiment` n'est installé que dans l'image Airflow. `boto3` et `pyiceberg` sont utilisés sans être listés. Aucun des trois n'est dans `requirements.txt`.
7. **Articles API déséquilibrés** : sur 268, 131 sont en World Politics et 13 seulement en Health. Le modèle de rubrique, entraîné sur 2021, n'obtient qu'un F1 de 0,31 sur ces articles.
8. **Journaux Airflow bruyants** : avertissements pandas 3 et erreurs Spark `BlockManagerId ... is null`. Ils ne font pas échouer les tâches.
9. **Copie MinIO complète** à chaque job (environ 1 250 fichiers), et les anciens fichiers Delta ne sont jamais supprimés du bucket.
10. **Place disque** : chaque `Overwrite` garde les anciens fichiers pour le time travel. Bronze batch occupe 513 Mo sur disque pour 38 Mo de données actives. Le VACUUM ne nettoie aujourd'hui que Silver, et seulement les fichiers de plus de 7 jours. Le disque C: a déjà été plein le 8 décembre, et l'image Superset occupe 1,35 Go.
11. **`jobs/iceberg_lakehouse.py`** sélectionne `category` et `source_id`, qui n'existent pas dans Silver : la table Iceberg produite n'a que 4 colonnes, sans rubrique ni média.
12. **Identifiants en clair** dans les fichiers Compose (`admin/admin`, `password123`, clé secrète Superset). La clé API reste dans `.env`, qui est exclu de Git.
13. **Gouvernance** : le masquage Silver est actif et vérifié ; `RGPD_SALT` est lu depuis l'environnement ; la rétention Delta prend en charge dry-run et exécution avec délai VACUUM ; les chemins Spark passent par `spark_path()` ; le lignage et les sources ont été corrigés. **Limite restante** : l'effacement complet multi-couches et anti-réingestion n'est pas implémenté. Le rôle `bi_reader` existe, mais il reste à définir son mot de passe et à reconfigurer Superset.

## Pas encore fait — 20 décembre 2026

### Données live et orchestration

- Réactiver le DAG `news_lakehouse_pipeline` seulement si la clé API est disponible, sinon le run planifié échouera sur l'API.

### Sécurité et RGPD

- Toute purge effective doit rester approuvée : le dry-run de rétention signale déjà les données Gold 2021 comme hors délai.
- Finaliser une procédure d'effacement multi-couches : le script actuel n'efface pas automatiquement Bronze, Gold, PostgreSQL, MinIO, les historiques Delta ou les données réingérées.
- Bronze speed contient encore `creator` et des emails / téléphones / IP détectés dans le texte.

### Finalisation du dépôt

- Le rapport du projet est dans `docs/rapport.html`. Restent les **diapositives de soutenance de 10 à 15 slides** et la **fiche de contribution**, sauf autre répartition.

## Limites à dire

- Les archives publiques chargées couvrent octobre 2021, fin février 2022, octobre–décembre 2025 et plusieurs jeux 2026, dont Sports. Il n'y a pas de série continue 2023–2024 dans les jeux GitHub gratuits utilisés.
- Le sentiment vient de VADER (règles, en anglais) : les modèles apprennent à l'imiter, et une partie du corpus n'est pas en anglais.
- Le pays du média vient du champ NewsData, sinon de l'extension nationale du lien, sinon du pays majoritaire déjà connu pour le même média. Les sources `.com` jamais vues avec un pays restent `non disponible`. Le pays de l'événement n'est pas mesuré.
- Les mots-clés viennent d'un simple découpage des titres, sans traitement linguistique.
