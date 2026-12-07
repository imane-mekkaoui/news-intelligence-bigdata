# Avancement du projet

Plateforme de veille sur l’actualité. Architecture **Lambda**. Données NewsData.io, licence CC BY 4.0. Livraison du cahier des charges : **13 décembre 2026**.

Dépôt : https://github.com/imane-mekkaoui/news-intelligence-bigdata

## Déjà fait

### Données

Cinq CSV, **28 264** articles bruts, **617** médias, cinq rubriques. Les dates vont du **24 au 26 octobre 2021**.

| Fichier | Lignes |
|---|---|
| Business | 8 829 |
| Entertainment | 8 532 |
| Science & Technology | 5 437 |
| World Politics | 2 933 |
| Health | 2 533 |

### Ingestion

Kafka, Kafka Connect et Debezium sont configurés dans `docker-compose.yml`. Les articles récents sont prévus pour passer par PostgreSQL (`source_articles`) puis le connecteur `news-cdc`, topic `news.public.source_articles`.

Le partage Lambda retenu :

- **Batch** : 22 611 articles, les plus anciens, lus dans les CSV.
- **Speed** : 5 653 articles, les plus récents.

### Lakehouse et qualité

Les tables sont en **Delta Lake**, puis copiées dans MinIO, bucket `news-lakehouse`.

- **Bronze** : les CSV tels qu’ils ont été lus, avec la date d’ingestion et la source. Rien n’est supprimé dans cette couche.
- **Silver** : **26 621** articles. Le texte retenu est le premier champ d’au moins 20 caractères parmi `description` (25 271), `content` (835) et `full_description` (515). L’identifiant est le hash du lien normalisé. Les doublons sont écartés sur ce lien.
- **Rejets** : **1 643** lignes conservées. 1 141 sans texte exploitable, 501 liens en double, 1 titre absent. 26 621 + 1 643 = 28 264.
- **Great Expectations** a validé Silver avant l’écriture.

### Analytics

Spark SQL a produit la couche Gold.

Réconciliation des deux chemins :

| Rubrique | Batch | Speed | Total | Part |
|---|---|---|---|---|
| Entertainment | 6 778 | 1 401 | 8 179 | 30,7 % |
| Business | 6 349 | 1 713 | 8 062 | 30,3 % |
| Science & Technology | 4 126 | 1 007 | 5 133 | 19,3 % |
| World Politics | 2 291 | 589 | 2 880 | 10,8 % |
| Health | 1 770 | 597 | 2 367 | 8,9 % |
| Toutes | 21 314 | 5 307 | 26 621 | 100 % |

Volume par jour : 24 octobre 5 592, 25 octobre 16 352, 26 octobre 4 677.

Le schéma en étoile est écrit : `fact_news` (26 621 lignes), dimensions date, média, rubrique et mot-clé, plus les requêtes OLAP (slice, dice, drill-down, roll-up, classements). Les dix médias les plus présents sont google, news_de, t-online, detik, finanzen, thaifrx, ltn, cheatsheet, ettoday et szon. Les mots-clés les plus fréquents dans les titres sont inzidenz, aktuell, facebook, landkreis, baldwin, covid et corona.

Le pays et le sentiment existent dans le schéma, avec la valeur « non disponible » : les CSV n’ont pas de pays, et le sentiment dépend du modèle.

Les tables Delta ne sont pas dans Git. Elles se reconstruisent avec :

```bash
python -m jobs.build_lakehouse
python -m jobs.gold_cube
python -m jobs.gold_olap
```

### Machine Learning

Le module est le notebook `notebooks/machine_learning_mllib.ipynb`, noyau **Python (explodata)**. Il prédit la rubrique à partir du titre et du chapô : tokenisation, mots vides, TF-IDF, Logistic Regression, Naive Bayes et Random Forest. Le modèle retenu est celui au meilleur F1. MLflow conserve les paramètres et les métriques. Le notebook ajoute un KMeans et une prévision du volume horaire (RMSE, MAE).

## Pas encore fait

- **MLOps** : le DAG Airflow qui enchaîne la collecte, Bronze, Silver, le contrôle qualité, Gold et l’entraînement.
- **Restitution** : les dashboards Superset (vue globale, tendances, sentiments, médias, géographie, temps réel) et le monitoring Grafana.
- **Gouvernance** : catalogue de métadonnées, sécurité des accès, et note RGPD.
- **Rapport** (15 à 20 pages), **soutenance** (10 à 15 diapositives) et **fiche de contribution**.

## Limites à dire

Les extraits ne couvrent que trois jours, donc un découpage par mois ou par année n’apporte presque rien. Le sentiment et le pays de l’événement ne sont pas dans les fichiers. Les mots-clés viennent d’un découpage des titres, sans traitement linguistique.