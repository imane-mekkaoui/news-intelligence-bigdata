# Gouvernance des Données & Conformité RGPD — News Intelligence

## 1. Principes RGPD appliqués (Privacy by Design)
- **Minimisation des données (Art. 5.1.c)** : les métadonnées nominatives brutes (ex. `creator`) collectées en Bronze ne sont pas propagées vers Silver (`jobs/cleaning.py`) ni vers Gold.
- **Pseudonymisation & Masquage PII (Art. 25)** : `jobs/governance_rgpd.py` applique une pseudonymisation HMAC-SHA256 salée sur les champs nominatifs et masque automatiquement les emails, téléphones et IPv4 détectés dans les textes.
- **Limitation de conservation (Art. 5.1.e)** : politique de rétention différenciée par couche + purge physique Delta (`VACUUM 168h`).
- **Droit à l'effacement (Art. 17)** : suppression ciblée sur Delta Lake (`--erase-source` / `--erase-article`) avec piste d'audit horodatée (`lakehouse/governance/erasure_audit.jsonl`).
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

## 5. État réel et limites (à connaître avant la soutenance)
- **Minimisation vérifiée** : Bronze batch contient 9 913 noms d'auteurs (`creator`) ; Silver et Gold n'ont aucune colonne nominative.
- **Emails dans les textes** : une simulation de l'audit trouve 54 adresses email dans les textes de Silver (surtout des journalistes). Les fonctions de masquage existent mais ne sont pas encore appelées par le pipeline.
- **Faux positifs** : les 40 « téléphones » et 20 « IP » détectés sont des cours de bourse (`+1.1649`) et des numéros de version (`2.9.0.107`).
- **Effacement** : la simulation est fiable. L'effacement réel (`--execute`) ne touche que Silver. Il est annulé au prochain `build_lakehouse`, et les données restent dans Bronze, Gold, PostgreSQL, MinIO et l'historique Delta jusqu'au VACUUM (7 jours).
- **Conservation** : les durées par couche sont déclarées dans le catalogue, mais aucune purge automatique ne les applique encore. Seul le VACUUM de Silver nettoie physiquement les anciens fichiers.
- **Contrôle d'accès** :
  - Le rôle `bi_reader` doit être créé avec `ALTER DEFAULT PRIVILEGES` : sinon il perd ses droits à chaque export, qui recrée les tables.
  - Superset utilise encore le compte `admin`.
