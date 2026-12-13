"""Tests de gouvernance et RGPD (jobs/governance_rgpd.py), sans Spark.

Les tables Delta sont simulees dans un dossier temporaire : un fichier Parquet
et un _delta_log ecrit a la main. Le vrai dossier lakehouse/ n'est jamais modifie.
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs import governance_rgpd as gov


def write_fake_delta(table_dir: Path, frames: list[pd.DataFrame], removed_first: bool = False) -> None:
    """Ecrit une table Delta minimale : un commit 'add' par DataFrame.

    Si removed_first est vrai, un dernier commit retire le premier fichier
    (comme un Overwrite), pour verifier le rejeu du journal.
    """
    log_dir = table_dir / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    names = []
    for version, frame in enumerate(frames):
        name = f"part-{version:05d}.snappy.parquet"
        pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), table_dir / name)
        names.append(name)
        add = {"add": {"path": name, "size": 1, "dataChange": True,
                       "stats": json.dumps({"numRecords": len(frame)})}}
        (log_dir / f"{version:020d}.json").write_text(json.dumps(add) + "\n", encoding="utf-8")
    if removed_first:
        remove = {"remove": {"path": names[0], "dataChange": True}}
        (log_dir / f"{len(frames):020d}.json").write_text(json.dumps(remove) + "\n", encoding="utf-8")


def silver_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "article_id": ["a1", "a2", "a3"],
            "title": ["Contact: jane.doe@example.com", "Markets rally", "Server 192.168.1.10 down"],
            "description": ["Call +33 6 12 34 56 78 now", "No personal data here", "Plain text"],
            "source_name": ["bbc", "BBC", "reuters"],
        }
    )


class TestPseudonymisation(unittest.TestCase):
    def test_deterministe_et_dependant_du_sel(self):
        a = gov.pseudonymize_value("Lydia Moynihan", salt="s1")
        self.assertEqual(a, gov.pseudonymize_value("Lydia Moynihan", salt="s1"))
        self.assertNotEqual(a, gov.pseudonymize_value("Lydia Moynihan", salt="s2"))
        self.assertTrue(a.startswith("pseudo_"))
        self.assertEqual(len(a), len("pseudo_") + 16)
        self.assertNotIn("Lydia", a)

    def test_valeurs_vides(self):
        for value in (None, float("nan"), "", "   "):
            self.assertEqual(gov.pseudonymize_value(value, salt="s"), "")


class TestDetectionEtMasquage(unittest.TestCase):
    def test_detection(self):
        found = gov.detect_pii_in_text("Mail jane.doe@example.com, IP 10.0.0.1, tel 06 12 34 56 78")
        self.assertEqual(found["emails"], ["jane.doe@example.com"])
        self.assertEqual(found["ips"], ["10.0.0.1"])
        self.assertEqual(len(found["phones"]), 1)

    def test_texte_sans_pii(self):
        self.assertEqual(
            gov.detect_pii_in_text("Stocks rose 2.5% on Monday"),
            {"emails": [], "phones": [], "ips": []},
        )
        self.assertEqual(gov.detect_pii_in_text(None), {"emails": [], "phones": [], "ips": []})

    def test_masquage(self):
        masked = gov.mask_pii_text("Ecrire a jane.doe@example.com depuis 192.168.1.10 ou +33 6 12 34 56 78")
        self.assertIn("[EMAIL_REDACTED]", masked)
        self.assertIn("[IP_REDACTED]", masked)
        self.assertIn("[PHONE_REDACTED]", masked)
        self.assertNotIn("example.com", masked)
        self.assertEqual(gov.mask_pii_text(None), "")

    def test_anonymize_dataframe(self):
        df = pd.DataFrame({"creator": ["['Messi']", None], "title": ["a@b.fr wrote", "ok"], "theme": ["Health", "Business"]})
        out = gov.anonymize_dataframe(df, salt="s")
        self.assertNotIn("creator", out.columns)
        self.assertIn("creator_pseudo", out.columns)
        self.assertEqual(out.loc[1, "creator_pseudo"], "")
        self.assertTrue(out.loc[0, "creator_pseudo"].startswith("pseudo_"))
        self.assertEqual(out.loc[0, "title"], "[EMAIL_REDACTED] wrote")
        self.assertEqual(list(out["theme"]), ["Health", "Business"])
        self.assertIn("creator", df.columns)  # l'original n'est pas modifie


class TestCatalogueEtAudit(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.lake = Path(self.tmp.name)
        old = silver_frame().iloc[:1]
        write_fake_delta(self.lake / "silver" / "articles", [old, silver_frame()], removed_first=True)
        write_fake_delta(
            self.lake / "bronze" / "batch",
            [pd.DataFrame({"article_id": ["b1"], "title": ["t"], "creator": ["['Someone']"]})],
        )
        write_fake_delta(self.lake / "gold" / "cube", [pd.DataFrame({"theme": ["Health"], "nb_articles": [3]})])

    def tearDown(self):
        self.tmp.cleanup()

    def test_lecture_journal_delta(self):
        info = gov._read_delta_active_info(self.lake / "silver" / "articles")
        self.assertEqual(info["versions"], 3)
        self.assertEqual(info["active_files"], 1)  # le premier fichier a ete retire
        self.assertEqual(info["row_count"], 3)
        self.assertEqual([c["name"] for c in info["columns"]], ["article_id", "title", "description", "source_name"])

    def test_catalogue(self):
        catalog = gov.build_data_catalog(self.lake)
        self.assertEqual(catalog["tables_count"], 3)
        tables = {t["table"]: t for t in catalog["tables"]}
        self.assertEqual(tables["bronze/batch"]["layer"], "bronze")
        self.assertEqual(tables["bronze/batch"]["pii_columns_detected"], ["creator"])
        self.assertEqual(tables["silver/articles"]["pii_columns_detected"], [])
        self.assertEqual(tables["gold/cube"]["retention_days"], 1095)
        self.assertEqual(len(catalog["lineage"]), 6)
        json.dumps(catalog)  # le catalogue doit etre serialisable

    def test_audit_pii(self):
        report = gov.audit_pii_on_silver(self.lake)
        self.assertIn("silver/articles", report["layers"])
        self.assertNotIn("bronze/speed", report["layers"])  # table absente : ignoree
        silver = report["layers"]["silver/articles"]
        self.assertEqual(silver["rows_audited"], 3)
        self.assertEqual(silver["text_emails_detected"], 1)
        self.assertEqual(silver["text_ips_detected"], 1)
        self.assertEqual(silver["text_phones_detected"], 1)
        self.assertTrue(silver["compliant_no_direct_pii_columns"])


class TestDroitALOubli(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.lake = Path(self.tmp.name)
        write_fake_delta(self.lake / "silver" / "articles", [silver_frame()])
        self.gov_dir = self.lake / "governance"
        self.patcher = patch.object(gov, "GOVERNANCE_DIR", self.gov_dir)
        self.patcher.start()

    def tearDown(self):
        self.patcher.stop()
        self.tmp.cleanup()

    def audit_lines(self):
        path = self.gov_dir / "erasure_audit.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_dry_run_par_source_insensible_a_la_casse(self):
        entry = gov.handle_erasure_request(source_name="BbC", lakehouse_dir=self.lake)
        self.assertEqual(entry["affected_rows"], 2)
        self.assertTrue(entry["dry_run"])
        self.assertEqual(entry["target_type"], "source_name")
        self.assertNotIn("BbC", json.dumps(entry))  # la cible est pseudonymisee
        self.assertEqual(len(self.audit_lines()), 1)
        # en dry-run, la table n'est pas touchee
        self.assertEqual(gov._read_delta_active_info(self.lake / "silver" / "articles")["row_count"], 3)

    def test_dry_run_par_article(self):
        entry = gov.handle_erasure_request(article_id="a3", lakehouse_dir=self.lake)
        self.assertEqual(entry["affected_rows"], 1)
        self.assertEqual(entry["target_type"], "article_id")

    def test_journal_en_ajout(self):
        gov.handle_erasure_request(article_id="a1", lakehouse_dir=self.lake)
        gov.handle_erasure_request(article_id="inconnu", lakehouse_dir=self.lake)
        lines = self.audit_lines()
        self.assertEqual(len(lines), 2)
        self.assertEqual(lines[1]["affected_rows"], 0)

    def test_erreurs(self):
        with self.assertRaises(ValueError):
            gov.handle_erasure_request(lakehouse_dir=self.lake)
        with self.assertRaises(FileNotFoundError):
            gov.handle_erasure_request(article_id="a1", lakehouse_dir=self.lake / "absent")

    def test_retention_dry_run_counts_expired_delta_rows_without_deleting_files(self):
        table = self.lake / "bronze" / "batch"
        write_fake_delta(
            table,
            [pd.DataFrame({
                "article_id": ["old", "new"],
                "ingest_ts": ["2020-01-01T00:00:00Z", "2026-12-12T00:00:00Z"],
            })],
        )

        report = gov.enforce_retention_policy(self.lake, execute=False)

        bronze_action = next(action for action in report["actions"] if action["table"] == "bronze/batch")
        self.assertEqual(bronze_action["expired_count"], 1)
        self.assertEqual(bronze_action["status"], "would_delete")
        self.assertTrue((table / "part-00000.snappy.parquet").exists())
        self.assertFalse(report["downstream_refresh_required"])


if __name__ == "__main__":
    unittest.main()
