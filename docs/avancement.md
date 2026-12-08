# Avancement du projet

Plateforme de veille sur l'actualité. Architecture **Lambda**. Données NewsData.io (archives CSV sous licence CC BY 4.0, et API en temps réel). Livraison du cahier des charges : **13 décembre 2026**.

Dépôt : https://github.com/imane-mekkaoui/news-intelligence-bigdata

Mise à jour : **8 décembre 2026, 21:40**. Deux niveaux de fraîcheur coexistent en ce moment :

- **Bronze et Silver** viennent du run manuel de 21:01 (Silver version 12, **21 583 articles**).
- **Gold** (cube, réconciliation, schéma en étoile et les 9 tables OLAP) a été construit sur Silver version 11 (**21 565 articles**). Le `gold_cube` du run de 21:01 a été arrêté à la main ; les 18 derniers articles API ne sont donc pas encore dans Gold.

Les chiffres Gold ci-dessous sont donc à 21 565, ceux de Silver à 21 583.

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

DAG `news_lakehouse_pipeline`, toutes les 6 heures : `fetch_news_api` → `cdc_to_bronze` → `build_lakehouse` → (`gold_cube`, `gold_olap`) → `gold_ready` → `ml_train` → `ml_sentiment`.

Airflow a été **redémarré vers 20:10** après son arrêt de 18:10 (code 137). Depuis :

- **Run planifié de 12:00** (repris à 20:14) : `gold_olap` réussi (20:14-20:26), `ml_train` en échec aux tentatives 1 et 2 (20:29 et 20:34, toujours l'erreur `/C:`), puis **réussi à la tentative 3** (21:13-21:18), après la correction de `mlflow.db`. **`ml_sentiment` a ensuite réussi** (21:18-21:24). C'est la première fois que le DAG va jusqu'au bout.
- **Run manuel de 21:01** : `fetch_news_api` (18 articles insérés), `cdc_to_bronze` et `build_lakehouse` réussis (Silver version 12) ; `gold_cube` a été **marqué en échec à la main** à 21:13 (« State of this instance has been externally set to failed »), sans doute pour laisser passer le `ml_train` du run de 12:00 (une seule tâche à la fois). Gold n'a donc pas été reconstruit avec Silver 12.

**Correction MLflow** : avant la 3ᵉ tentative, les dossiers d'artefacts des trois expériences ont été réécrits dans `mlflow.db` avec le chemin du conteneur (`file:///opt/airflow/project/mlruns/<id>`). L'ancienne base est gardée dans `mlflow.db.win.bak`. Conséquence : MLflow est maintenant prévu pour Airflow. Lancé en local sous Windows, `ml_train` n'écrirait plus ses artefacts dans le dossier `mlruns/` du projet.

### Gouvernance et RGPD

Présentation : [`GOUVERNANCE_RGPD.md`](GOUVERNANCE_RGPD.md). Détail technique : [`architecture.md`](architecture.md), section 7.

- `jobs/governance_rgpd.py` est **écrit et testé** (13 tests passent), mais **n'a pas encore été lancé** : le dossier `lakehouse/governance/` n'existe pas encore.
- Ce qu'il produira : un catalogue de toutes les tables Delta (couche, classification, base légale, durée de conservation, versions, lignes, colonnes) avec le lignage en 5 étapes, un rapport d'audit des données personnelles, et un journal des demandes d'effacement.
- Résultat attendu, d'après une simulation en lecture seule du 8 décembre :
  - aucune colonne nominative dans Silver ;
  - 54 adresses email dans les textes de Silver ;
  - 40 « téléphones » et 20 « IP », qui sont tous des faux positifs ;
  - l'effacement simulé `--erase-source "bbc"` touchera 21 articles.
- Minimisation vérifiée : Bronze batch garde 9 913 noms d'auteurs (`creator`), qui ne passent ni dans Silver ni dans Gold.
- **Rôle PostgreSQL `bi_reader`** (lecture seule sur `gold`) : pas encore créé. La commande corrigée est dans [`execution.md`](execution.md), section 9. Elle a été vérifiée dans une transaction annulée : lecture de `gold` autorisée, droits conservés quand une table est recréée, `public.source_articles` refusé.

### Tests

6 fichiers, 31 tests dans `tests/` : collecteur API (réponses simulées, erreurs HTTP, pagination), insertion PostgreSQL, consommateur CDC (commit uniquement après écriture), non-régression batch / Silver / qualité, pipeline ML, gouvernance et RGPD (13 tests). Le 8 décembre, les 17 tests « historiques » hors ML passent, ainsi que les 13 tests de gouvernance (`test_ml_pipeline` demande Spark et n'a pas été relancé).

## Problèmes connus

1. **Le dashboard Superset mélange deux versions de Gold.** Dans le lakehouse, les 9 tables OLAP sont à jour depuis 20:24. Mais l'export vers PostgreSQL date de 19:58 : les 5 tables OLAP de `gold` comptent encore 21 417 articles (`olap_rollup` a 9 lignes au lieu de 10), alors que `indicateurs` et `reconciliation` en comptent 21 565. Sur le dashboard, le camembert par rubrique ne tombe donc pas sur le même total que « Total Articles Validés ». **Solution** : relancer `python -m jobs.export_gold_to_postgres`, puis rafraîchir le dashboard.
2. **Gold est en retard d'une version sur Silver.** Le `gold_cube` du run manuel de 21:01 a été marqué en échec à la main : Silver version 12 (21 583 articles) n'est pas encore dans Gold (21 565). **Solution** : relancer `gold_cube` et `gold_olap` (bouton « Clear » sur ces tâches dans Airflow, ou `python -m jobs.gold_cube` puis `python -m jobs.gold_olap`), puis l'export PostgreSQL. Le prochain run planifié le fera aussi.
3. **MLflow est réglé pour le conteneur seulement.** `ml_train` réussit de nouveau dans Airflow depuis que `mlflow.db` pointe vers `/opt/airflow/project/mlruns`. Mais la base reste partagée entre Windows et Docker : un run lancé en local sous Windows enregistrerait ses artefacts hors du projet, et une expérience recréée sous Windows remettrait un chemin `C:/…` qui casserait Airflow. Il faut lancer le ML uniquement depuis Airflow, ou séparer les bases (serveur MLflow dans Docker Compose). Les 9 anciens runs `FAILED` restent visibles dans MLflow.
4. **Le 26 octobre 2021 a disparu de Silver.** Les 20 % de CSV les plus récents (5 653 lignes, essentiellement le 26 octobre) passaient autrefois par le chemin speed. Ils ne sont plus chargés nulle part depuis que le speed vient de l'API.
5. **`ml_sentiment.py`** : il cherche les colonnes `category`, `source_id` et `pubDate`, qui n'existent pas dans Silver (`theme`, `source_name`, `published_at`). La table `gold/articles_sentiment` produite le 8 décembre le confirme : elle n'a que 5 colonnes (`article_id`, `title`, `source_system`, `reference_sentiment`, `predicted_sentiment`), sans rubrique, média ni date. Le script n'alimente pas `dim_sentiment` (toujours 1 ligne), ne copie rien dans MinIO, écarte 1 506 articles en écriture non latine, et son analyse « ai » compte les titres qui contiennent ces deux lettres n'importe où. La table n'est pas encore dans PostgreSQL : il faut relancer `export_gold_to_postgres`.
6. **Dépendances** : `vaderSentiment` n'est installé que dans l'image Airflow. `boto3` et `pyiceberg` sont utilisés sans être listés. Aucun des trois n'est dans `requirements.txt`.
7. **Articles API déséquilibrés** : sur 268, 131 sont en World Politics et 13 seulement en Health. Le modèle de rubrique, entraîné sur 2021, n'obtient qu'un F1 de 0,31 sur ces articles.
8. **Journaux Airflow bruyants** : avertissements pandas 3 et erreurs Spark `BlockManagerId ... is null`. Ils ne font pas échouer les tâches.
9. **Copie MinIO complète** à chaque job (environ 1 250 fichiers), et les anciens fichiers Delta ne sont jamais supprimés du bucket.
10. **Place disque** : chaque `Overwrite` garde les anciens fichiers pour le time travel. Bronze batch occupe 513 Mo sur disque pour 38 Mo de données actives. Le VACUUM ne nettoie aujourd'hui que Silver, et seulement les fichiers de plus de 7 jours. Le disque C: a déjà été plein le 8 décembre, et l'image Superset occupe 1,35 Go.
11. **`jobs/iceberg_lakehouse.py`** sélectionne `category` et `source_id`, qui n'existent pas dans Silver : la table Iceberg produite n'a que 4 colonnes, sans rubrique ni média.
12. **Identifiants en clair** dans les fichiers Compose (`admin/admin`, `password123`, clé secrète Superset). La clé API reste dans `.env`, qui est exclu de Git.
13. **Gouvernance : ce que le code ne fait pas encore.**
    - Le masquage (`mask_pii_text`, `anonymize_dataframe`) n'est appelé par aucun job : les 54 emails restent dans Silver, alors que la classification de Silver dit « pseudonymisée ».
    - Les durées de conservation sont déclarées, mais rien ne supprime les données une fois le délai passé.
    - L'effacement réel (`--execute`) ne touche que Silver : il est annulé au `build_lakehouse` suivant, et les données restent dans Bronze, Gold, PostgreSQL, MinIO et l'historique Delta. Sous Windows, il passe aussi un chemin `C:\…` brut à Spark, sans `spark_path()`.
    - Le sel de pseudonymisation par défaut est écrit dans le code : il faut définir `RGPD_SALT` dans `.env`.
    - Le lignage du code indique `data/raw` (en réalité `data/newsdata`), et fait partir MLflow de Gold alors que le ML lit Silver.
    - Superset se connecte encore avec `admin`, pas avec `bi_reader`.

## Pas encore fait

- Reconstruire Gold sur Silver 12, puis relancer l'export PostgreSQL (problèmes 1 et 2). Cet export ajoutera aussi `articles_sentiment` dans PostgreSQL.
- Corriger les colonnes de `ml_sentiment.py` (problème 5), puis ajouter un graphique de sentiment dans Superset.
- Relier le sentiment au schéma en étoile (`dim_sentiment`, `fact_news.sentiment_id`).
- **Restitution** :
  - dans Superset : publier le dashboard actuel, puis ajouter les vues manquantes (sentiments, médias par pays, temps réel / speed, tendances par jour) ;
  - monitoring Grafana : rien pour l'instant.
- **Gouvernance** : lancer `python -m jobs.governance_rgpd` et une simulation d'effacement ; créer le rôle `bi_reader` et y passer Superset ; définir `RGPD_SALT` ; corriger les points du problème 13.
- **Rapport** (15 à 20 pages), **soutenance** (10 à 15 diapositives) et **fiche de contribution**.

## Limites à dire

- Les archives chargées couvrent deux jours (24 et 25 octobre 2021) et l'API quelques jours de décembre 2026 : il y a un trou de cinq ans entre les deux, donc les analyses par mois ou par année n'apportent presque rien.
- Le modèle de rubrique est entraîné sur 2021 et testé sur 2026 : la chute de F1 (0,68 → 0,31) vient en partie de ce décalage de sujets et de vocabulaire.
- Le sentiment vient de VADER (règles, en anglais) : les modèles apprennent à l'imiter, et une partie du corpus 2021 n'est pas en anglais (médias allemands, indonésiens, thaïlandais…), et les titres en écriture non latine (chinois, coréen, arabe) sont tout simplement écartés. La colonne `language` vaut toujours `unknown`.
- Le pays du média et le pays de l'événement ne sont dans aucune source (« non disponible »).
- Les mots-clés viennent d'un simple découpage des titres, sans traitement linguistique.
