"""Contrôle Great Expectations à l'entrée de Silver."""

import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobs.cleaning import SILVER_COLUMNS
from jobs.common import QUALITY_DIR, ensure_dirs
from jobs.text_features import THEMES


def run_expectations(frame: pd.DataFrame) -> dict:
    import great_expectations as gx

    ensure_dirs()
    checked = frame.copy()
    for column in ("title_length", "description_length", "word_count"):
        checked[column] = pd.to_numeric(checked[column], errors="coerce")

    context = gx.get_context(mode="ephemeral")
    batch = (
        context.data_sources.add_pandas("silver")
        .add_dataframe_asset("articles")
        .add_batch_definition_whole_dataframe("whole")
        .get_batch(batch_parameters={"dataframe": checked})
    )
    suite = context.suites.add(gx.ExpectationSuite(name="silver_entry"))
    suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1))
    suite.add_expectation(gx.expectations.ExpectTableColumnsToMatchSet(column_set=SILVER_COLUMNS))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="title"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="description"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="article_id"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="theme", value_set=THEMES)
    )
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="source_name"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="link"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="description_source",
            value_set=["description", "content", "full_description"],
        )
    )
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="published_at"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="ingest_path", value_set=["batch", "speed"])
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="split", value_set=["train", "test"])
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column="description_length", min_value=20, max_value=50000)
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column="title_length", min_value=2, max_value=400)
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="corpus", value_set=["newsdata"])
    )

    result = batch.validate(suite)
    failed = []
    for item in result.results:
        if item.success:
            continue
        config = item.expectation_config
        failed.append(getattr(config, "type", None) or str(config))

    payload = {
        "success": bool(result.success),
        "statistics": dict(getattr(result, "statistics", {}) or {}),
        "failed_expectations": failed,
        "row_count": int(len(checked)),
    }
    destination = QUALITY_DIR / "latest.json"
    destination.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    status = "OK" if payload["success"] else "ECHEC"
    print(f"Great Expectations : {status} ({payload['row_count']} lignes)")
    if failed:
        print("Règles en échec :", ", ".join(failed))
    return payload
