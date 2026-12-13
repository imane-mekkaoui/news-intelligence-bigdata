# Gouvernance des Données & Conformité RGPD — News Intelligence

## 1. Principes RGPD appliqués (Privacy by Design)
- **Minimisation des données (Art. 5.1.c)** : les métadonnées nominatives brutes (ex. `creator`) collectées en Bronze ne sont pas propagées vers Silver (`jobs/cleaning.py`) ni vers Gold.
- **Pseudonymisation & Masquage PII (Art. 25)** : le nettoyage masque emails, téléphones et IPv4 dans le titre, la description et le texte avant l'écriture de Silver. Les colonnes nominatives éventuelles sont pseudonymisées avec HMAC-SHA256 et le secret `RGPD_SALT`.
- **Limitation de conservation (Art. 5.1.e)** : `--enforce-retention` calcule le dry-run sur les dates des lignes Delta ; `--execute` supprime les lignes expirées et respecte le délai de grâce VACUUM de la couche.
- **Droit à l'effacement (Art. 17)** : la simulation est ciblée (`--erase-source` / `--erase-article`) et journalisée (`lakehouse/governance/erasure_audit.jsonl`). L'exécution actuelle ne supprime que Silver : elle ne constitue pas encore un effacement multi-systèmes complet.
- **Sécurité & Contrôle d'accès (Art. 5.1.f)** : séparation des privilèges PostgreSQL via le rôle `bi_reader` en lecture seule sur le schéma `gold` uniquement (aucun accès aux tables brutes `public.source_articles`).

## 2. Classification & Politique de Rétention
| Couche | Classification | Rétention | Base légale |
|---|---|---|---|
| `bronze` | Interne brut (PII potentielle) | 90 jours | Ingestion temporaire avant minimisation |
| `rejects` | Quarantaine qualité | 30 jours | Audit des anomalies d'ingestion |
| `silver` | Interne minimisé & validé | 365 jours | Veille médiatique & entraînement NLP |
| `gold` | Agrégé anonyme (BI / OLAP) | 3 ans (1095 j) | Indicateurs statistiques sans PII |
| `iceberg` | Snapshots & Time Travel | 365 jours | Auditabilité analytique |

## 3. Catalogue, Lignage & Auditabilité
- **Catalogue de métadonnées & lignage** généré automatiquement : `lakehouse/governance/data_catalog.json`
- **Rapport d'audit PII** généré automatiquement : `lakehouse/governance/rgpd_audit_report.json`
- **Journal du droit à l'oubli** : `lakehouse/governance/erasure_audit.jsonl`
- **Journal de qualité des données** : `lakehouse/quality/latest.json` (Great Expectations)
- **Traçabilité ACID** : journaux `_delta_log/*.json` et snapshots Apache Iceberg.

## 4. Mise en œuvre
| Élément | Commande / emplacement |
|---|---|
| Catalogue, lignage et audit des données personnelles | `python -m jobs.governance_rgpd` |
| Droit à l'effacement (simulation) | `python -m jobs.governance_rgpd --erase-source "bbc"` (21 articles concernés dans Silver) |
| Journal des effacements | `type lakehouse\governance\erasure_audit.jsonl` (Windows CMD) |
| Rôle PostgreSQL en lecture seule | commande complète dans [`execution.md`](execution.md#9-gouvernance-et-rgpd) |
| Tests | `python -m pytest -v tests/test_governance_rgpd.py` (13 tests) |
| Sel de pseudonymisation | variable `RGPD_SALT` dans `.env` |
| Masquage du Silver déjà présent | `python -m jobs.governance_rgpd --mask-silver` |
| Dry-run de rétention | `python -m jobs.governance_rgpd --enforce-retention` |
| Rétention effective | `python -m jobs.governance_rgpd --enforce-retention --execute` (puis reconstruire Gold et réexporter) |

## 5. État réel et limites (à connaître avant la soutenance)
- **Mise à jour vérifiée le 13 décembre 2026** : le catalogue contient 25 tables, le rapport PII a audité 21 315 lignes Silver avec 0 email, 0 téléphone et 0 IP, et la simulation d'effacement `bbc` a identifié 21 articles sans supprimer de données.
- **Export PostgreSQL vérifié** : `news_dw.gold.fact_news` contient 21 315 lignes, `dim_sentiment` 4 lignes, `articles_sentiment` 19 809 lignes ; 27 objets Gold sont présents, incluant les cinq vues BI.
- **Minimisation vérifiée** : Bronze batch contient 9 913 noms d'auteurs (`creator`) ; Silver et Gold n'ont aucune colonne nominative.
- **Emails dans les textes** : l'audit historique trouvait 54 adresses email avant l'activation du masquage. Le 13 décembre, `--mask-silver` a traité 21 315 lignes et l'audit suivant a détecté 0 email, 0 téléphone et 0 IP. Le pipeline masque aussi ces motifs lors des futures constructions de Silver.
- **Faux positifs** : les 40 « téléphones » et 20 « IP » détectés sont des cours de bourse (`+1.1649`) et des numéros de version (`2.9.0.107`).
- **Effacement** : la simulation est fiable. L'effacement réel (`--execute`) ne touche que Silver et serait annulé au prochain `build_lakehouse`; les données restent dans Bronze, Gold, PostgreSQL et MinIO. Ne pas le présenter comme un effacement complet avant d'avoir ajouté une orchestration multi-couches et des tombstones empêchant la réingestion.
- **Conservation** : l'application est explicite et non automatique. Le dry-run ne supprime rien ; les tables sans colonne temporelle exploitable sont ignorées avec motif. Après purge, il faut reconstruire Gold et synchroniser PostgreSQL/MinIO.
- **Dry-run du 13 décembre 2026** : la politique Gold à 3 ans classe les données datées de 2021 comme expirées (21 315 lignes dans `fact_news`, entre autres). Aucune purge n'a été exécutée ; valider la politique et son impact avant `--execute`.
- **Contrôle d'accès** :
  - Le rôle `bi_reader` a été créé et ses droits de lecture sur `gold.fact_news` et les vues BI vérifiés. Son mot de passe n'est pas défini ; le configurer avec `\password bi_reader`. `public.source_articles` n'existe pas dans la base actuelle ; le script révoquera explicitement ses droits si la table est créée.
  - L'exporteur met à jour les tables existantes sans les supprimer, ce qui conserve les droits et vues ; `ALTER DEFAULT PRIVILEGES` couvre les nouvelles tables.
  - Superset utilise encore le compte `admin`.

## 6. Commandes de passation finale

```powershell
# Copier les exemples puis remplacer tous les placeholders
Copy-Item .env.example .env

# Appliquer les vues et finaliser bi_reader
Get-Content sql\gold_bi.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1
Get-Content sql\bi_reader.sql | docker exec -i bigdata-postgres psql -U admin -d news_dw -v ON_ERROR_STOP=1

# Définir manuellement le mot de passe bi_reader
docker exec -it bigdata-postgres psql -U admin -d news_dw
# Dans psql : \password bi_reader

# Vérifier l'accès limité
docker exec bigdata-postgres psql -U bi_reader -d news_dw -c "SELECT count(*) FROM gold.fact_news;"
docker exec bigdata-postgres psql -U bi_reader -d news_dw -c "SELECT count(*) FROM gold.v_sentiment_by_theme;"

# Gouvernance sans suppression
python -m jobs.governance_rgpd
python -m jobs.governance_rgpd --enforce-retention
python -m jobs.governance_rgpd --erase-source "bbc"

# Grafana facultatif
docker compose -f docker-compose.grafana.yml up -d
```

Ne pas lancer `--execute` pour la rétention ou l'effacement avant validation de la politique multi-systèmes. Reconfigurer Superset pour utiliser `bi_reader` et publier les datasets des vues dans l'interface.
