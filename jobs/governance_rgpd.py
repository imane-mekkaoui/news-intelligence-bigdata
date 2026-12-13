"""Gouvernance des donnees, Catalogue, Lignage et conformite RGPD."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LAKEHOUSE_DIR = ROOT / "lakehouse"
GOVERNANCE_DIR = LAKEHOUSE_DIR / "governance"

EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
PHONE_RE = re.compile(
    r"(?:\+\d{1,3}[\s.-]?)(?:\(\d{1,4}\)[\s.-]?|\d{1,4}[\s.-]?){2,4}\d{2,4}\b"
    r"|\b0[1-9](?:[\s.-]?\d{2}){4}\b"
)
IP_RE = re.compile(
    r"\b(?:(?:25[0-5]|2[0-4]\d|[01]?\d\d?)\.){3}(?:25[0-5]|2[0-4]\d|[01]?\d\d?)\b"
)

PII_COLUMN_NAMES = {
    "creator",
    "author",
    "authors",
    "email",
    "phone",
    "ip_address",
    "user_id",
}

RETENTION_POLICY: dict[str, dict[str, Any]] = {
    "bronze": {
        "retention_days": 90,
        "classification": "INTERNE_BRUT_PII_POTENTIELLE",
        "legal_basis": "Collecte brute temporaire avant minimisation (Art. 5.1.e)",
        "vacuum_hours": 168,
    },
    "rejects": {
        "retention_days": 30,
        "classification": "QUARANTAINE_QUALITE",
        "legal_basis": "Diagnostic qualite et audit d'ingestion",
        "vacuum_hours": 168,
    },
    "silver": {
        "retention_days": 365,
        "classification": "INTERNE_MINIMISE_PSEUDONYMISE",
        "legal_basis": "Interet legitime - Veille mediatique et NLP (Art. 6.1.f)",
        "vacuum_hours": 168,
    },
    "gold": {
        "retention_days": 1095,
        "classification": "AGREGE_ANONYME_BI",
        "legal_basis": "Statistiques agregees sans donnees personnelles",
        "vacuum_hours": 168,
    },
    "iceberg": {
        "retention_days": 365,
        "classification": "LAKEHOUSE_SNAPSHOTS",
        "legal_basis": "Auditabilite et Time Travel analytique",
        "vacuum_hours": 168,
    },
}

DATA_LINEAGE = [
    {
        "stage": 1,
        "from": "CSV NewsData.io (data/newsdata)",
        "to": "lakehouse/bronze/batch",
        "mechanism": "Spark Batch Ingestion",
    },
    {
        "stage": 2,
        "from": "API NewsData.io -> PostgreSQL (source_articles)",
        "to": "Kafka (news.public.source_articles) -> lakehouse/bronze/speed",
        "mechanism": "Debezium CDC 2.5 + Kafka Consumer",
    },
    {
        "stage": 3,
        "from": "lakehouse/bronze/{batch,speed}",
        "to": "lakehouse/silver/articles + lakehouse/rejects",
        "mechanism": "Nettoyage, deduplication, minimisation RGPD + Great Expectations",
    },
    {
        "stage": 4,
        "from": "lakehouse/silver/articles",
        "to": "lakehouse/gold/* + lakehouse/iceberg",
        "mechanism": "Aggregation Cube/OLAP/Star Schema + PyIceberg",
    },
    {
        "stage": 5,
        "from": "lakehouse/gold/*",
        "to": "PostgreSQL (gold.*) -> Apache Superset",
        "mechanism": "Export BI + RBAC lecture seule",
    },
    {
        "stage": 6,
        "from": "lakehouse/silver/articles",
        "to": "MLflow + lakehouse/gold/articles_sentiment",
        "mechanism": "Entrainement ML / Sentiment sur Silver",
    },
]


def _get_salt() -> str:
    salt = os.environ.get("RGPD_SALT", "").strip()
    if not salt:
        env_file = ROOT / ".env"
        if env_file.exists():
            for line in env_file.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if line.startswith("RGPD_SALT="):
                    salt = line.split("=", 1)[1].strip().strip('"').strip("'")
                    break
    if not salt:
        raise ValueError("RGPD_SALT manquant : configurez RGPD_SALT dans .env.")
    return salt


def pseudonymize_value(value: Any, salt: str | None = None) -> str:
    """Pseudonymise une valeur nominative via HMAC-SHA256 salé (irreversible sans sel)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    raw = str(value).strip()
    if not raw:
        return ""
    key = (salt or _get_salt()).encode("utf-8")
    digest = hmac.new(key, raw.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"pseudo_{digest[:16]}"


def detect_pii_in_text(text: Any) -> dict[str, list[str]]:
    """Detecte les motifs PII (emails, telephones, IPv4) dans un texte."""
    if text is None or (isinstance(text, float) and pd.isna(text)):
        return {"emails": [], "phones": [], "ips": []}
    s = str(text)
    return {
        "emails": EMAIL_RE.findall(s),
        "phones": PHONE_RE.findall(s),
        "ips": IP_RE.findall(s),
    }


def mask_pii_text(text: Any) -> str:
    """Masque les emails, telephones et adresses IP dans un texte."""
    if text is None or (isinstance(text, float) and pd.isna(text)):
        return ""
    s = str(text)
    s = EMAIL_RE.sub("[EMAIL_REDACTED]", s)
    s = PHONE_RE.sub("[PHONE_REDACTED]", s)
    s = IP_RE.sub("[IP_REDACTED]", s)
    return s


def anonymize_dataframe(df: pd.DataFrame, salt: str | None = None) -> pd.DataFrame:
    """Applique la pseudonymisation des colonnes PII et le masquage textuel."""
    out = df.copy()
    for col in list(out.columns):
        if col.lower() in PII_COLUMN_NAMES:
            out[f"{col}_pseudo"] = out[col].apply(lambda v: pseudonymize_value(v, salt=salt))
            out = out.drop(columns=[col])
    for text_col in ("title", "description", "text", "content"):
        if text_col in out.columns:
            out[text_col] = out[text_col].apply(mask_pii_text)
    return out


def _read_delta_active_info(table_dir: Path) -> dict[str, Any]:
    """Lit les metadonnees actives d'une table Delta depuis _delta_log sans demarrer Spark."""
    delta_log = table_dir / "_delta_log"
    commits = sorted(delta_log.glob("*.json"))
    active_files: dict[str, dict[str, Any]] = {}
    for commit in commits:
        with commit.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                entry = json.loads(line)
                if "add" in entry:
                    active_files[entry["add"]["path"]] = entry["add"]
                elif "remove" in entry:
                    active_files.pop(entry["remove"]["path"], None)

    total_rows = 0
    for meta in active_files.values():
        stats_raw = meta.get("stats")
        if stats_raw:
            stats = json.loads(stats_raw) if isinstance(stats_raw, str) else stats_raw
            total_rows += int(stats.get("numRecords", 0))

    columns: list[dict[str, str]] = []
    sample_paths = [table_dir / p for p in list(active_files.keys())[:1] if (table_dir / p).exists()]
    if sample_paths:
        schema = pq.read_schema(sample_paths[0])
        columns = [{"name": field.name, "type": str(field.type)} for field in schema]

    return {
        "versions": len(commits),
        "active_files": len(active_files),
        "row_count": total_rows,
        "columns": columns,
        "active_paths": [table_dir / p for p in active_files.keys() if (table_dir / p).exists()],
    }


def _classify_layer(rel_path: str) -> str:
    top = rel_path.split("/")[0]
    if top in RETENTION_POLICY:
        return top
    return "gold"


def build_data_catalog(lakehouse_dir: Path = LAKEHOUSE_DIR) -> dict[str, Any]:
    """Construit le catalogue complet des metadonnees des tables Delta du Lakehouse."""
    tables = []
    for delta_log in sorted(lakehouse_dir.rglob("_delta_log")):
        table_dir = delta_log.parent
        rel = table_dir.relative_to(lakehouse_dir).as_posix()
        layer = _classify_layer(rel)
        policy = RETENTION_POLICY[layer]
        info = _read_delta_active_info(table_dir)

        pii_cols = [c["name"] for c in info["columns"] if c["name"].lower() in PII_COLUMN_NAMES]
        tables.append(
            {
                "table": rel,
                "layer": layer,
                "owner": "Data Engineering / DPO News Intelligence",
                "classification": policy["classification"],
                "legal_basis": policy["legal_basis"],
                "retention_days": policy["retention_days"],
                "versions": info["versions"],
                "active_files": info["active_files"],
                "row_count": info["row_count"],
                "pii_columns_detected": pii_cols,
                "columns": info["columns"],
            }
        )

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "project": "News Intelligence Lakehouse",
        "rgpd_principles": [
            "Minimisation des donnees (Art. 5.1.c) : suppression des auteurs bruts en Silver",
            "Limitation de conservation (Art. 5.1.e) : retention par couche + VACUUM",
            "Privacy by Design (Art. 25) : pseudonymisation HMAC-SHA256 et masquage PII",
            "Droit a l'effacement (Art. 17) : suppression ciblee Delta + journal d'audit",
            "Integrite et confidentialite (Art. 5.1.f) : RBAC PostgreSQL lecture seule sur gold",
        ],
        "retention_policy": RETENTION_POLICY,
        "lineage": DATA_LINEAGE,
        "tables_count": len(tables),
        "tables": tables,
    }


def audit_pii_on_silver(lakehouse_dir: Path = LAKEHOUSE_DIR) -> dict[str, Any]:
    """Audite la couche Silver (et Bronze Speed si presente) pour quantifier les PII potentielles."""
    report: dict[str, Any] = {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "layers": {},
    }
    targets = {
        "silver/articles": lakehouse_dir / "silver" / "articles",
        "bronze/speed": lakehouse_dir / "bronze" / "speed",
    }
    for name, path in targets.items():
        if not (path / "_delta_log").exists():
            continue
        info = _read_delta_active_info(path)
        if not info["active_paths"]:
            continue
        frames = [pq.read_table(p).to_pandas() for p in info["active_paths"]]
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        pii_cols_present = [c for c in df.columns if c.lower() in PII_COLUMN_NAMES]
        email_hits = 0
        phone_hits = 0
        ip_hits = 0
        for col in ("title", "description", "text", "content"):
            if col in df.columns:
                for val in df[col].dropna().astype(str):
                    found = detect_pii_in_text(val)
                    email_hits += len(found["emails"])
                    phone_hits += len(found["phones"])
                    ip_hits += len(found["ips"])

        report["layers"][name] = {
            "rows_audited": int(len(df)),
            "pii_columns_present": pii_cols_present,
            "text_emails_detected": email_hits,
            "text_phones_detected": phone_hits,
            "text_ips_detected": ip_hits,
            "compliant_no_direct_pii_columns": len(pii_cols_present) == 0,
        }
    return report


def record_erasure_audit(
    target_type: str,
    target_value: str,
    dry_run: bool,
    affected_rows: int,
    audit_file: Path | None = None,
) -> dict[str, Any]:
    """Enregistre une demande de droit a l'oubli (RGPD Art. 17) dans le journal JSONL."""
    target_file = audit_file or (GOVERNANCE_DIR / "erasure_audit.jsonl")
    target_file.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "article_rgpd": "Article 17 - Droit a l'effacement",
        "target_type": target_type,
        "target_value_pseudo": pseudonymize_value(target_value),
        "dry_run": dry_run,
        "affected_rows": affected_rows,
    }
    with target_file.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    return entry


def handle_erasure_request(
    source_name: str | None = None,
    article_id: str | None = None,
    execute: bool = False,
    lakehouse_dir: Path = LAKEHOUSE_DIR,
) -> dict[str, Any]:
    """Simule (dry-run par defaut) ou execute la suppression RGPD dans silver/articles."""
    silver_dir = lakehouse_dir / "silver" / "articles"
    if not (silver_dir / "_delta_log").exists():
        raise FileNotFoundError(f"Table Silver absente : {silver_dir}")

    info = _read_delta_active_info(silver_dir)
    frames = [pq.read_table(p).to_pandas() for p in info["active_paths"]]
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    if article_id:
        mask = df["article_id"].astype(str) == article_id
        target_type, target_val = "article_id", article_id
    elif source_name:
        mask = df["source_name"].astype(str).str.lower() == source_name.lower()
        target_type, target_val = "source_name", source_name
    else:
        raise ValueError("Specifier source_name ou article_id")

    affected = int(mask.sum())
    if execute and affected > 0:
        from delta.tables import DeltaTable
        from jobs.spark_session import get_spark

        spark = get_spark("NewsIntelligence-RGPD-Erasure")
        try:
            from jobs.common import spark_path
            dt = DeltaTable.forPath(spark, spark_path(silver_dir))
            if article_id:
                safe_val = article_id.replace("'", "''")
                dt.delete(f"article_id = '{safe_val}'")
            else:
                safe_val = source_name.replace("'", "''").lower()
                dt.delete(f"lower(source_name) = '{safe_val}'")
        finally:
            spark.stop()

    return record_erasure_audit(
        target_type=target_type,
        target_value=target_val,
        dry_run=not execute,
        affected_rows=affected,
    )
def mask_silver_pii(lakehouse_dir: Path = LAKEHOUSE_DIR, salt: str | None = None) -> dict[str, Any]:
    """Applique la pseudonymisation des colonnes PII et le masquage texte sur silver/articles."""
    silver_dir = lakehouse_dir / "silver" / "articles"
    if not (silver_dir / "_delta_log").exists():
        raise FileNotFoundError(f"Table Silver absente : {silver_dir}")

    info = _read_delta_active_info(silver_dir)
    frames = [pq.read_table(p).to_pandas() for p in info["active_paths"]]
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    masked_df = anonymize_dataframe(df, salt=salt)

    from jobs.common import spark_path
    from jobs.spark_session import get_spark

    spark = get_spark("NewsIntelligence-RGPD-MaskSilver")
    try:
        sdf = spark.createDataFrame(masked_df)
        sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            spark_path(silver_dir)
        )
    finally:
        spark.stop()

    return {
        "table": "silver/articles",
        "rows_processed": int(len(masked_df)),
        "columns": list(masked_df.columns),
    }
def enforce_retention_policy(
    lakehouse_dir: Path = LAKEHOUSE_DIR,
    execute: bool = False,
) -> dict[str, Any]:
    """Supprime les lignes Delta expirées et conserve le délai de time travel configuré."""
    now = datetime.now(timezone.utc)
    report: dict[str, Any] = {
        "evaluated_at": now.isoformat(),
        "mode": "EXECUTE" if execute else "DRY-RUN",
        "policies": RETENTION_POLICY,
        "actions": [],
        "downstream_refresh_required": execute,
    }

    date_columns = {
        "bronze": ("ingest_ts", "inserted_at"),
        "rejects": ("ingest_ts", "pubDate"),
        "silver": ("ingest_ts", "ingestion_timestamp"),
        "gold": ("date_jour", "published_at", "date_id"),
    }
    spark = None

    try:
        for layer_name, policy in RETENTION_POLICY.items():
            retention_days = int(policy.get("retention_days", 0))
            if retention_days <= 0:
                continue
            cutoff = now - timedelta(days=retention_days)
            layer_dir = lakehouse_dir / layer_name
            if layer_name == "iceberg":
                report["actions"].append({
                    "layer": layer_name,
                    "retention_days": retention_days,
                    "cutoff": cutoff.isoformat(),
                    "status": "skipped",
                    "reason": "iceberg_retention_requires_catalog_maintenance",
                })
                continue
            delta_logs = sorted(layer_dir.rglob("_delta_log")) if layer_dir.exists() else []
            if not delta_logs:
                report["actions"].append({
                    "layer": layer_name,
                    "retention_days": retention_days,
                    "cutoff": cutoff.isoformat(),
                    "status": "skipped",
                    "reason": "no_delta_tables",
                })
                continue

            for delta_log in delta_logs:
                table_dir = delta_log.parent
                info = _read_delta_active_info(table_dir)
                columns = {column["name"] for column in info["columns"]}
                date_column = next(
                    (name for name in date_columns.get(layer_name, ()) if name in columns),
                    None,
                )
                action: dict[str, Any] = {
                    "table": table_dir.relative_to(lakehouse_dir).as_posix(),
                    "layer": layer_name,
                    "retention_days": retention_days,
                    "cutoff": cutoff.isoformat(),
                    "date_column": date_column,
                    "expired_count": 0,
                    "status": "skipped",
                }

                if date_column is None:
                    action["reason"] = "no_supported_record_timestamp"
                    report["actions"].append(action)
                    continue

                values = [
                    pq.read_table(path, columns=[date_column])[date_column].to_pandas()
                    for path in info["active_paths"]
                ]
                raw_values = pd.concat(values, ignore_index=True) if values else pd.Series(dtype="object")
                if date_column == "date_id":
                    parsed = pd.to_datetime(
                        raw_values.astype("string").str.slice(0, 8),
                        format="%Y%m%d",
                        errors="coerce",
                        utc=True,
                    )
                else:
                    parsed = pd.to_datetime(raw_values, errors="coerce", utc=True)
                expired_count = int((parsed < cutoff).sum())
                action["expired_count"] = expired_count
                action["status"] = "would_delete" if expired_count else "current"

                if execute and expired_count:
                    from delta.tables import DeltaTable
                    from pyspark.sql import functions as F
                    from jobs.common import spark_path
                    from jobs.spark_session import get_spark

                    if spark is None:
                        spark = get_spark("NewsIntelligence-Retention")
                    if date_column == "date_id":
                        date_expr = F.to_date(
                            F.substring(F.col(date_column).cast("string"), 1, 8),
                            "yyyyMMdd",
                        )
                    else:
                        date_expr = F.to_date(F.to_timestamp(F.col(date_column)))
                    DeltaTable.forPath(spark, spark_path(table_dir)).delete(
                        date_expr < F.lit(cutoff.date().isoformat()).cast("date")
                    )
                    vacuum_hours = float(policy.get("vacuum_hours", 168))
                    DeltaTable.forPath(spark, spark_path(table_dir)).vacuum(vacuum_hours)
                    action["status"] = "deleted"
                    action["vacuum_hours"] = vacuum_hours

                report["actions"].append(action)
    finally:
        if spark is not None:
            spark.stop()

    return report

def main() -> None:
    parser = argparse.ArgumentParser(description="Gouvernance Lakehouse & Conformite RGPD")
    parser.add_argument("--erase-source", type=str, default=None, help="Source a effacer (Art. 17)")
    parser.add_argument("--erase-article", type=str, default=None, help="Article ID a effacer (Art. 17)")
    parser.add_argument("--execute", action="store_true", help="Applique reellement la suppression Delta")
    parser.add_argument("--mask-silver", action="store_true", help="Masque les PII dans silver/articles")
    parser.add_argument(
        "--enforce-retention",
        action="store_true",
        help="Applique la politique de retention (utiliser --execute pour supprimer)",
    )
    args = parser.parse_args()

    GOVERNANCE_DIR.mkdir(parents=True, exist_ok=True)

    if args.erase_source or args.erase_article:
        audit_entry = handle_erasure_request(
            source_name=args.erase_source,
            article_id=args.erase_article,
            execute=args.execute,
        )
        mode = "EXECUTE" if args.execute else "DRY-RUN"
        print(f"[OK] Droit a l'oubli ({mode}) : {audit_entry}")
    if args.mask_silver:
        mask_res = mask_silver_pii()
        print(f"[OK] Masquage Silver applique : {mask_res}")
    if args.enforce_retention:
        ret_res = enforce_retention_policy(execute=args.execute)
        print(f"[OK] Retention RGPD : {ret_res}")

    catalog = build_data_catalog()
    catalog_path = GOVERNANCE_DIR / "data_catalog.json"
    catalog_path.write_text(json.dumps(catalog, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[OK] Catalogue genere : {catalog_path} ({catalog['tables_count']} tables)")

    pii_report = audit_pii_on_silver()
    report_path = GOVERNANCE_DIR / "rgpd_audit_report.json"
    report_path.write_text(json.dumps(pii_report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[OK] Audit PII genere : {report_path}")
    for layer, stats in pii_report["layers"].items():
        print(
            f"     - {layer}: {stats['rows_audited']} lignes | "
            f"colonnes PII={stats['pii_columns_present']} | "
            f"emails={stats['text_emails_detected']} | phones={stats['text_phones_detected']} | "
            f"ips={stats['text_ips_detected']}"
        )


if __name__ == "__main__":
    main()
