# Formats de table : Delta Lake (`_delta_log`, time travel, VACUUM) et Apache Iceberg

Ce document explique comment nos tables sont stockées et versionnées. Les exemples viennent des vraies tables du projet (`lakehouse/`), relevées le **8 décembre 2026 vers 21:20** (Silver en version 12). Les chiffres changent à chaque passage du pipeline.

Scripts concernés : [`jobs/delta_log_audit.py`](../jobs/delta_log_audit.py) (Delta) et [`jobs/iceberg_lakehouse.py`](../jobs/iceberg_lakehouse.py) (Iceberg).

## 1. Pourquoi un « format de table » ?

Un dossier de fichiers Parquet seul ne sait pas quels fichiers forment la version actuelle. Si un job plante au milieu d'une écriture, le lecteur voit un mélange d'anciens et de nouveaux fichiers. Il n'y a ni historique, ni retour en arrière.

Delta Lake et Iceberg ajoutent au-dessus des Parquet une **couche de métadonnées** qui liste, pour chaque version, les fichiers valides. Cela donne :

- des **transactions ACID** : une écriture est visible entièrement ou pas du tout ;
- un **historique** des opérations ;
- le **time travel** : relire la table telle qu'elle était à une version ou une date passée ;
- l'**évolution de schéma** contrôlée.

Dans le projet, **toutes les couches (Bronze, Silver, Gold) sont en Delta Lake**. Iceberg n'est utilisé que dans une démonstration (section 5).

## 2. Delta Lake : le journal `_delta_log`

### Contenu d'une table Delta

Exemple : `lakehouse/silver/articles/`

```
silver/articles/
├── part-00000-....snappy.parquet        ← fichiers de données (actuels ET anciens)
├── part-00001-....snappy.parquet
├── ...                                  (78 fichiers Parquet, 177 Mo)
└── _delta_log/
    ├── 00000000000000000000.json        ← commit de la version 0
    ├── 00000000000000000001.json        ← commit de la version 1
    ├── ...
    ├── 00000000000000000010.json
    ├── 00000000000000000010.checkpoint.parquet   ← état complet à la version 10
    ├── 00000000000000000011.json
    ├── 00000000000000000012.json        ← commit de la version 12 (actuelle)
    ├── _last_checkpoint                 ← pointe vers le dernier checkpoint
    ├── _last_vacuum_info                ← trace du dernier VACUUM
    ├── 000...N.crc                      ← résumé de l'état à la version N (nb de fichiers, taille)
    └── _staged_commits/                 ← dossier technique de Delta 4, vide chez nous
```

Les fichiers cachés `.xxx.crc` sont des sommes de contrôle écrites par Hadoop sur disque local. Ils ne font pas partie du format Delta.

### Un commit = un fichier JSON

Chaque écriture crée le fichier suivant, numéroté sur 20 chiffres. Chaque ligne du fichier est une **action** :

| Action | Rôle |
|---|---|
| `commitInfo` | qui, quand, quelle opération (`WRITE`, `VACUUM START`…), mode, métriques |
| `protocol` | version minimale du lecteur et de l'écrivain |
| `metaData` | identifiant de la table, schéma, colonnes de partition, options |
| `add` | un fichier Parquet **entre** dans la table, avec ses statistiques |
| `remove` | un fichier Parquet **sort** de la table (il reste sur disque jusqu'au VACUUM) |

Version 0 réelle de Silver (extraits, simplifiés) :

```json
{"commitInfo": {"timestamp": 1796595033598, "operation": "WRITE",
                "operationParameters": {"mode": "Overwrite", "partitionBy": "[]"},
                "isolationLevel": "Serializable",
                "operationMetrics": {"numFiles": "2", "numOutputRows": "26621", "numOutputBytes": "19422072"},
                "engineInfo": "Apache-Spark/4.2.0 Delta-Lake/4.4.1"}}
{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}
{"metaData": {"id": "fde712e9-8ff4-4a31-b464-c03d46a40aaa", "format": {"provider": "parquet"},
              "partitionColumns": [], "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"article_id\", ...}"}}
{"add": {"path": "part-00000-b30b409f-....snappy.parquet", "size": 9229087, "dataChange": true,
         "stats": "{\"numRecords\":13310, \"minValues\":{\"published_at\":\"2021-10-24T09:23:53\", ...},
                   \"maxValues\":{\"published_at\":\"2021-10-26T09:23:27\", ...}, \"nullCount\":{\"title\":0, ...}}"}}
```

Version 1 (réécriture de Silver) : les anciens fichiers sont retirés par des actions `remove` :

```json
{"remove": {"path": "part-00001-d9fdc10b-....snappy.parquet", "deletionTimestamp": 1796596917477,
            "dataChange": true, "size": 10192985}}
```

Les **statistiques** (`numRecords`, min, max, nombre de nuls par colonne) servent à Spark pour sauter les fichiers qui ne peuvent pas contenir le résultat d'un filtre (*data skipping*).

### Comment Spark lit la version actuelle

1. Lire `_last_checkpoint`, qui pointe ici vers la version 10.
2. Charger `00000000000000000010.checkpoint.parquet` : c'est la liste complète des fichiers actifs à la version 10.
3. Rejouer les JSON plus récents, s'il y en a (`add` ajoute un fichier, `remove` le retire).
4. Lire uniquement les Parquet restants.

Delta écrit un **checkpoint tous les 10 commits**. C'est pourquoi Bronze batch, Silver et les rejets en ont un à la version 10, et pas Bronze speed (version 8). Pour Silver (version 12), Spark lit donc le checkpoint 10 puis rejoue seulement `00000000000000000011.json` et `00000000000000000012.json`.

### Garanties ACID dans notre pipeline

- **Atomicité** : un commit n'existe que quand son fichier JSON est écrit en entier. Si `build_lakehouse` plante avant, la version précédente reste intacte.
- **Isolation** : contrôle optimiste. Deux écrivains ne peuvent pas créer la même version : le second échoue et doit recommencer. Les commits indiquent `Serializable` pour les écritures et `SnapshotIsolation` pour le VACUUM.
- **Point d'attention** : Airflow (dans Docker) et les lancements manuels (sous Windows) écrivent dans le **même** dossier `lakehouse/`. `max_active_tasks = 1` évite les conflits à l'intérieur d'Airflow, mais pas entre Airflow et un lancement manuel simultané.

### Historique réel des tables

Les deux modes d'écriture du projet sont bien visibles :

- **Silver**, Bronze batch, Gold et les rejets : `Overwrite`. Chaque version remplace tout le contenu.
- **Bronze speed** : `Append`. Chaque version ajoute uniquement les nouveaux articles API.

**Silver** (`lakehouse/silver/articles`) :

| Version | Date (UTC) | Opération | Lignes écrites | Ce qui s'est passé |
|---|---|---|---|---|
| 0 | 06/12 22:10 | WRITE Overwrite | 26 621 | ancienne version : speed issu des CSV |
| 1 | 06/12 22:41 | WRITE Overwrite | 21 315 | passage à l'API, speed encore vide |
| 2 | 06/12 23:00 | WRITE Overwrite | 21 332 | + 17 articles API |
| 3 | 07/12 13:52 | WRITE Overwrite | 21 384 | + 52 |
| 4 à 6 | 08/12 09:30–09:42 | WRITE Overwrite | 21 417 | |
| 7 | 08/12 16:54 | WRITE Overwrite | 21 419 | |
| 8 | 08/12 17:36 | WRITE Overwrite | 21 467 | source de la table Iceberg |
| 9 | 08/12 17:42 | VACUUM START | — | lancé par `delta_log_audit.py` |
| 10 | 08/12 17:42 | VACUUM END | — | 0 fichier supprimé ; checkpoint |
| 11 | 08/12 18:09 | WRITE Overwrite | 21 565 | + 98 articles API ; base de la couche Gold actuelle |
| 12 | 08/12 21:08 | WRITE Overwrite | 21 583 | + 18 articles API (run Airflow manuel de 21:01) ; **version actuelle** |

**Bronze speed** (`lakehouse/bronze/speed`), en ajout seulement :

| Version | Date (UTC) | Lignes ajoutées | Total cumulé |
|---|---|---|---|
| 0 | 06/12 22:58 | 17 | 17 |
| 1 | 07/12 13:46 | 52 | 69 |
| 2 | 08/12 09:21 | 16 | 85 |
| 3 | 08/12 09:24 | 17 | 102 |
| 4 | 08/12 12:03 | 2 | 104 |
| 5 | 08/12 17:07 | 16 | 120 |
| 6 | 08/12 17:10 | 32 | 152 |
| 7 | 08/12 18:03 | 98 | 250 |
| 8 | 08/12 21:03 | 18 | 268 |

On vérifie la cohérence Lambda : Silver v12 = 21 315 (batch) + 268 (speed) = **21 583**. De même, Silver v11 = 21 315 + 250 = 21 565 et Silver v8 = 21 315 + 152 = 21 467.

**Bronze batch** : 13 versions (0 à 12), toutes en `Overwrite` des mêmes 22 611 lignes. Seuls 8 fichiers (38 Mo) sont actifs, mais **92 fichiers (513 Mo)** sont sur le disque : les anciennes versions sont gardées pour le time travel, jusqu'au VACUUM. Chaque passage de `build_lakehouse` ajoute environ 38 Mo.

| Table | Versions | Mode | Fichiers Parquet sur disque |
|---|---|---|---|
| `bronze/batch` | 13 | Overwrite | 92 (513 Mo) |
| `bronze/speed` | 9 | Append | 61 (0,5 Mo) |
| `silver/articles` | 13 (dont 2 VACUUM) | Overwrite | 78 (177 Mo) |
| `rejects` | 11 | Overwrite | 70 (1,9 Mo) |
| `gold/fact_news` | 9 | Overwrite | 54 (3,9 Mo) |

## 3. Time travel (Delta)

Comme les anciens fichiers restent sur disque et que le journal garde chaque version, on peut relire une table **telle qu'elle était** :

```python
from delta.tables import DeltaTable

path = "lakehouse/silver/articles"

# Par numéro de version
v0 = spark.read.format("delta").option("versionAsOf", 0).load(path)          # 26 621 articles (ancienne version)
actuelle = spark.read.format("delta").load(path)                             # 21 583 articles (v12)

# Par date
hier = spark.read.format("delta").option("timestampAsOf", "2026-12-07 14:00:00").load(path)
# -> version 3 si la session Spark est en UTC (l'heure est lue dans le fuseau de la session)

# Historique
DeltaTable.forPath(spark, path).history().select("version", "timestamp", "operation", "operationMetrics").show()

# Revenir en arrière (crée une NOUVELLE version identique à la version 3)
DeltaTable.forPath(spark, path).restoreToVersion(3)
```

Équivalent SQL :

```sql
SELECT COUNT(*) FROM delta.`lakehouse/silver/articles` VERSION AS OF 0;
SELECT COUNT(*) FROM delta.`lakehouse/silver/articles` TIMESTAMP AS OF '2026-12-07 14:00:00';
DESCRIBE HISTORY delta.`lakehouse/silver/articles`;
```

Utilisations possibles dans le projet :

- **Comparer avant / après** un changement de règle de nettoyage : v0 (speed issu des CSV) contre v12 (speed issu de l'API).
- **Auditer** l'arrivée des articles API, version par version, dans Bronze speed.
- **Réparer** : si un job écrit une Silver fausse, `restoreToVersion` remet la version précédente sans relancer tout le pipeline.
- **Reproduire un entraînement ML** sur la Silver exacte d'une date donnée.

Limite : le time travel ne marche que si les fichiers de la version demandée **existent encore**. Après un VACUUM, les versions dont les fichiers ont été supprimés ne sont plus lisibles.

## 4. VACUUM (Delta)

### Ce que fait VACUUM

`VACUUM` supprime du disque les fichiers Parquet qui remplissent **deux conditions** à la fois :

1. ils ne font plus partie de la version actuelle (ils ont reçu un `remove`) ;
2. ils ont été retirés depuis plus longtemps que la **période de rétention** (168 heures = 7 jours par défaut).

Il **ne touche pas** au journal : l'historique (`DESCRIBE HISTORY`) reste visible. Mais les versions dont les fichiers ont disparu ne peuvent plus être lues. Les anciens fichiers JSON du journal sont nettoyés à part, lors des checkpoints (`delta.logRetentionDuration`, 30 jours par défaut).

```python
dt = DeltaTable.forPath(spark, "lakehouse/silver/articles")
dt.vacuum(168)        # rétention de 7 jours (ce que fait delta_log_audit.py)
dt.vacuum()           # même chose : 7 jours par défaut
```

```sql
VACUUM delta.`lakehouse/silver/articles` RETAIN 168 HOURS DRY RUN;  -- liste sans supprimer
VACUUM delta.`lakehouse/silver/articles` RETAIN 168 HOURS;
```

### Ce qui s'est passé chez nous

`delta_log_audit.py` a lancé un VACUUM sur Silver le 8 décembre à 17:42. Résultat dans le journal (versions 9 et 10) :

```json
{"operation": "VACUUM END", "operationParameters": {"status": "COMPLETED"},
 "operationMetrics": {"numDeletedFiles": "0", "numVacuumedDirectories": "1"}}
```

**0 fichier supprimé**, ce qui est normal : la table a été créée le 6 décembre, donc aucun fichier retiré n'a encore 7 jours. Les premiers fichiers seront supprimables à partir du 13 décembre. Le VACUUM ajoute quand même deux versions (`VACUUM START` et `VACUUM END`) à l'historique.

### Règles de prudence

- **Ne pas descendre sous 7 jours.** Delta refuse `vacuum(0)` sauf si on désactive `spark.databricks.delta.retentionDurationCheck.enabled`. Un VACUUM trop court peut supprimer des fichiers qu'un job en cours est encore en train de lire, et casse le time travel récent.
- **Après un VACUUM, on perd le time travel** sur les versions concernées : par exemple, Silver v0 (26 621 articles) ne sera plus lisible après le 13 décembre si on lance VACUUM.
- **Faire un `DRY RUN` d'abord** pour voir ce qui sera supprimé.
- La table qui en profiterait le plus est **Bronze batch** (500 Mo sur disque pour 38 Mo utiles), mais l'audit ne la nettoie pas aujourd'hui : il ne traite que Silver.
- Le VACUUM agit sur le dossier local `lakehouse/`. Il ne nettoie pas le bucket MinIO, où `publish_to_minio()` recopie tous les fichiers, anciens compris.

## 5. Apache Iceberg

### Comment Iceberg organise une table

Iceberg remplace le journal unique de Delta par une **arborescence de métadonnées** :

```
Catalogue (SQLite chez nous)  →  pointe vers le metadata.json courant
        │
        ▼
metadata/00001-<uuid>.metadata.json   ← schéma (colonnes avec identifiants), partitions, liste des snapshots
        │
        ▼
metadata/snap-<id>-<uuid>.avro        ← « manifest list » : les manifestes d'un snapshot
        │
        ▼
metadata/<uuid>-m0.avro               ← manifeste : liste de fichiers de données + statistiques
        │
        ▼
data/<fichier>.parquet                ← données
```

- Chaque écriture crée un **snapshot** (l'équivalent d'une version Delta) et un **nouveau fichier `metadata.json`**. Le catalogue change de pointeur de façon atomique.
- Les colonnes sont suivies par **identifiant**, pas par nom. On peut donc ajouter, renommer ou supprimer une colonne sans réécrire les données (évolution de schéma).

### Delta Lake et Iceberg comparés

| | Delta Lake (nos couches) | Apache Iceberg (démonstration) |
|---|---|---|
| Métadonnées | `_delta_log/` : JSON par commit + checkpoints Parquet | `metadata.json` + manifest lists + manifestes Avro |
| Unité de version | version (0, 1, 2…) | snapshot (identifiant long) |
| Point d'entrée | le dossier de la table | un **catalogue** (SQLite, Hive, REST, Glue…) |
| Time travel | `versionAsOf`, `timestampAsOf` | `snapshot_id`, `as-of-timestamp` |
| Nettoyage | `VACUUM` | `expire_snapshots` puis suppression des fichiers orphelins |
| Évolution de schéma | `mergeSchema` / `overwriteSchema` | `update_schema()`, colonnes suivies par identifiant |
| Outil dans le projet | Spark + `delta-spark` | PyIceberg (Python pur, sans Spark pour l'écriture) |

### Le script `jobs/iceberg_lakehouse.py`

Il copie Silver dans une table Iceberg pour montrer snapshots, évolution de schéma et time travel :

1. **Catalogue** : PyIceberg `SqlCatalog` stocké dans `lakehouse/iceberg/pyiceberg_catalog.db` (SQLite), et entrepôt dans `lakehouse/iceberg/warehouse/`. Le namespace est `news_lakehouse` et la table `news_lakehouse.articles_iceberg`.
2. **Réinitialisation** : l'entrepôt est vidé et la table supprimée du catalogue (`drop_table`) : le job peut être relancé.
3. **Lecture** de Silver (Delta) avec Spark, puis passage en PyArrow : une table pour le batch, une pour le speed. Les timestamps sont convertis en microsecondes, car Iceberg n'accepte pas les nanosecondes.
4. **Snapshot 1** : création de la table avec le schéma du batch, puis ajout des articles batch.
5. **Évolution de schéma + snapshot 2** : ajout d'une colonne `iceberg_ingest_tag` (`near_realtime_cdc`) avec `update_schema().union_by_name(...)`, puis ajout des articles speed. Les lignes batch déjà écrites ont `null` dans cette colonne, sans réécriture.
6. **Time travel** : comptage de la table à chaque snapshot avec `table.scan(snapshot_id=...)`.
7. **Liste** des fichiers de métadonnées générés.

### Résultat réel (exécution du 8 décembre 2026, 18:04 UTC)

| Snapshot | Identifiant | Parent | Schéma | Lignes ajoutées | Total | Fichiers de données |
|---|---|---|---|---|---|---|
| 1 | 4547667945568790945 | aucun | 0 | 21 315 (batch) | **21 315** | 1 (1,25 Mo) |
| 2 (actuel) | 3546607156812116724 | snapshot 1 | 1 | 152 (speed) | **21 467** | 2 (1,26 Mo) |

Ce sont les mêmes chiffres que Silver v8 en Delta, la version utilisée au moment du lancement. La Silver actuelle (v12) contient 116 articles API de plus : il faut relancer le script pour qu'Iceberg les contienne. On remarque que la même table fait **1,26 Mo en Iceberg** alors qu'une version complète de Silver pèse environ 19 Mo en Delta (version 0), parce qu'Iceberg ne reçoit que 4 colonnes au lieu de 20 et que tout tient dans un seul fichier Parquet.

Évolution de schéma : chaque colonne garde son identifiant, la nouvelle reçoit le numéro 5.

| Schéma | Colonnes (identifiant) |
|---|---|
| 0 (snapshot 1) | `article_id` (1), `title` (2), `ingest_path` (3), `source_system` (4) |
| 1 (snapshot 2) | les mêmes + `iceberg_ingest_tag` (5) |

Fichiers produits dans `lakehouse/iceberg/warehouse/news_lakehouse/articles_iceberg/` :

```
data/
├── 00000-0-fa85c0a3-....parquet          ← articles batch (snapshot 1)
└── 00000-0-155ca257-....parquet          ← articles speed (snapshot 2)
metadata/
├── 00000-<uuid>.metadata.json            ← création de la table (vide)
├── 00001-<uuid>.metadata.json            ← après l'ajout batch (snapshot 1)
├── 00002-<uuid>.metadata.json            ← après l'évolution de schéma
├── 00003-<uuid>.metadata.json            ← après l'ajout speed (snapshot 2) : version courante
├── snap-4547667945568790945-....avro     ← manifest list du snapshot 1
├── snap-3546607156812116724-....avro     ← manifest list du snapshot 2
├── fa85c0a3-...-m0.avro                  ← manifeste : fichier batch
└── 155ca257-...-m0.avro                  ← manifeste : fichier speed
```

Quatre `metadata.json` pour deux snapshots : l'évolution de schéma crée elle aussi une nouvelle version des métadonnées, sans créer de snapshot ni réécrire de données. La table utilise le **format Iceberg v2**.

Lancement, depuis la racine du projet (chemins relatifs) :

```bash
pip install "pyiceberg[sql-sqlite]"
python -m jobs.iceberg_lakehouse
```

Exemple de time travel Iceberg en Python :

```python
from pyiceberg.catalog.sql import SqlCatalog

catalog = SqlCatalog("news_iceberg", uri="sqlite:///lakehouse/iceberg/pyiceberg_catalog.db",
                     warehouse="file:///...")
table = catalog.load_table("news_lakehouse.articles_iceberg")
for snap in table.snapshots():
    print(snap.snapshot_id, snap.timestamp_ms)
premier = table.scan(snapshot_id=table.snapshots()[0].snapshot_id).to_arrow()
```

### État et points d'attention (8 décembre)

- **Le script fonctionne** : première exécution réussie le 8 décembre à 18:04, après deux essais interrompus.
- **Colonnes** : le script sélectionne `category` et `source_id`, qui **n'existent pas dans Silver** (les vraies colonnes sont `theme` et `source_name`). Elles sont ignorées sans message, ce que confirme le schéma 0 ci-dessus : la table Iceberg n'a ni rubrique ni média. Pour les ajouter, il suffit de remplacer ces deux noms dans la liste des colonnes.
- **Windows** : le script retire la lettre de lecteur de l'URI de l'entrepôt (`file:///C:/...` devient `file:///...`) pour contourner un problème de PyIceberg et PyArrow. L'emplacement enregistré dans les métadonnées est donc `file:///Users/USER/Downloads/...`, sans lecteur : le projet doit rester sur le lecteur courant (C:). La table n'est pas portable telle quelle vers une autre machine ou vers le conteneur Airflow.
- Chemins relatifs : il faut lancer le script depuis la racine du projet.
- Pas de sortie forcée en fin de script : sous Windows, Python peut rester bloqué après `spark.stop()` (comme on l'a vu avec l'audit Delta).
- `pyiceberg` n'est pas dans `requirements.txt`, et le script n'est pas dans le DAG Airflow.

## 6. Le script `jobs/delta_log_audit.py`

Pour Bronze batch, Bronze speed, Silver et `gold/fact_news`, il affiche :

1. le nombre de commits JSON dans `_delta_log` et le détail des actions du **dernier** commit (`commitInfo`, `add`, `remove`…) ;
2. les 5 dernières entrées de l'historique (`DeltaTable.history`) ;
3. un time travel : nombre de lignes à la plus ancienne version, puis à la version actuelle (par exemple Silver : 26 621 à la v0, 21 583 à la v12).

Il termine par un **VACUUM de Silver** (7 jours de rétention).

À savoir :

- Ce n'est pas un audit en lecture seule : le VACUUM **modifie** la table (deux versions de plus, et suppression des fichiers retirés depuis plus de 7 jours).
- Le premier lancement télécharge les JAR Delta : il a duré environ 10 minutes le 8 décembre. Son exécution est confirmée par les versions 9 et 10 de Silver, mais l'affichage n'a pas été conservé.
- Il crée sa propre session Spark, sans les réglages de `jobs/spark_session.py`, et utilise des chemins ancrés sur la racine du projet.
- Il se termine par `os._exit()`, pour que Python ne reste pas bloqué après `spark.stop()` sous Windows. Ce blocage s'est produit lors du premier lancement.
- Lancement : `python -m jobs.delta_log_audit`. Il n'est pas dans le DAG Airflow.
