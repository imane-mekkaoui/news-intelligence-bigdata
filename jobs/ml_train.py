"""Entrainement, evaluation et suivi MLflow de classifieurs de rubriques (Spark MLlib)."""

import json
import os
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import (
    HashingTF,
    IDF,
    IndexToString,
    RegexTokenizer,
    StopWordsRemover,
    StringIndexer,
)
from pyspark.sql import functions as F

from jobs.common import LAKE, SILVER, spark_path
from jobs.spark_session import get_spark
from jobs.text_features import THEMES

ML_DIR = LAKE / "models"
EXPERIMENT_NAME = "news-topic-classification"
REGISTERED_MODEL_NAME = "news-topic-classifier"


def prepare_ml_dataset(silver_df):
    """Prepare le texte nettoye (titre + description) et filtre les labels valides."""
    return (
        silver_df.filter(F.col("theme").isin(THEMES))
        .withColumn("raw_text", F.concat_ws(" ", F.col("title"), F.col("description")))
        .withColumn(
            "clean_text",
            F.trim(
                F.regexp_replace(
                    F.lower(F.col("raw_text")),
                    r"(https?://\S+|www\.\S+|[^\p{L}\s])",
                    " ",
                )
            ),
        )
        .filter(F.length("clean_text") >= 10)
        .select("article_id", "title", "theme", "clean_text", "split", "ingest_path")
    )


def _stopwords() -> list[str]:
    words = set()
    for lang in ("english", "french"):
        try:
            words.update(StopWordsRemover.loadDefaultStopWords(lang))
        except Exception:
            pass
    words.update({"http", "https", "www", "com", "news", "said", "amp"})
    return sorted(words)


def build_pipeline(algorithm: str, num_features: int = 10000, min_doc_freq: int = 2, **algo_params) -> Pipeline:
    """Construit un pipeline Spark MLlib complet : Indexer -> TF-IDF -> Classifieur."""
    indexer = StringIndexer(inputCol="theme", outputCol="label", handleInvalid="skip")
    tokenizer = RegexTokenizer(
        inputCol="clean_text",
        outputCol="tokens",
        pattern=r"[^\p{L}]+",
        minTokenLength=3,
    )
    remover = StopWordsRemover(
        inputCol="tokens",
        outputCol="filtered_tokens",
        stopWords=_stopwords(),
    )
    tf = HashingTF(
        inputCol="filtered_tokens",
        outputCol="raw_features",
        numFeatures=num_features,
    )
    idf = IDF(
        inputCol="raw_features",
        outputCol="features",
        minDocFreq=min_doc_freq,
    )

    if algorithm == "logistic_regression":
        classifier = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=int(algo_params.get("max_iter", 30)),
            regParam=float(algo_params.get("reg_param", 0.1)),
            elasticNetParam=float(algo_params.get("elastic_net", 0.0)),
            family="multinomial",
        )
    elif algorithm == "naive_bayes":
        classifier = NaiveBayes(
            featuresCol="features",
            labelCol="label",
            smoothing=float(algo_params.get("smoothing", 1.0)),
            modelType="multinomial",
        )
    else:
        raise ValueError(f"Algorithme non supporte : {algorithm}")

    return Pipeline(stages=[indexer, tokenizer, remover, tf, idf, classifier])


def evaluate_predictions(predictions_df, labels: list[str]) -> tuple[dict, dict, list[dict]]:
    """Calcule Accuracy, Precision, Recall, F1-score globaux et par rubrique."""
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
    )
    metrics = {
        "accuracy": round(float(evaluator.setMetricName("accuracy").evaluate(predictions_df)), 4),
        "precision": round(float(evaluator.setMetricName("weightedPrecision").evaluate(predictions_df)), 4),
        "recall": round(float(evaluator.setMetricName("weightedRecall").evaluate(predictions_df)), 4),
        "f1_score": round(float(evaluator.setMetricName("f1").evaluate(predictions_df)), 4),
    }

    counts = predictions_df.groupBy("label", "prediction").count().collect()
    matrix = {(int(r["label"]), int(r["prediction"])): int(r["count"]) for r in counts}

    per_class = {}
    confusion_rows = []
    for idx, theme_name in enumerate(labels):
        tp = matrix.get((idx, idx), 0)
        fp = sum(v for (true_i, pred_i), v in matrix.items() if pred_i == idx and true_i != idx)
        fn = sum(v for (true_i, pred_i), v in matrix.items() if true_i == idx and pred_i != idx)
        precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
        per_class[theme_name] = {
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1_score": round(f1, 4),
            "support": tp + fn,
        }
        row = {"actual": theme_name}
        for pred_idx, pred_name in enumerate(labels):
            row[pred_name] = matrix.get((idx, pred_idx), 0)
        confusion_rows.append(row)

    return metrics, per_class, confusion_rows


def _default_artifact_dir() -> Path:
    custom = os.environ.get("MLFLOW_ARTIFACTS_DIR")
    if custom:
        return Path(custom)
    local = ROOT / "mlruns"
    if os.name == "nt" and len(str(local)) > 65:
        return Path("C:/news_mlruns")
    return local


def _configure_mlflow(tracking_uri: str | None = None, artifact_dir: Path | None = None) -> None:
    import mlflow

    uri = tracking_uri or f"sqlite:///{(ROOT / 'mlflow.db').resolve().as_posix()}"
    mlflow.set_tracking_uri(uri)
    artifacts_path = (artifact_dir or _default_artifact_dir()).resolve()
    artifacts_path.mkdir(parents=True, exist_ok=True)
    artifacts = artifacts_path.as_uri()
    if mlflow.get_experiment_by_name(EXPERIMENT_NAME) is None:
        mlflow.create_experiment(EXPERIMENT_NAME, artifact_location=artifacts)
    mlflow.set_experiment(EXPERIMENT_NAME)


def train_and_evaluate(
    spark,
    silver_df=None,
    num_features: int = 10000,
    min_doc_freq: int = 2,
    tracking_uri: str | None = None,
    artifact_dir: Path | None = None,
    output_dir: Path | None = None,
    register_best: bool = True,
) -> dict:
    """Entraine Logistic Regression et Naive Bayes, evalue et logge dans MLflow."""
    import mlflow
    import mlflow.spark
    import pandas as pd

    _configure_mlflow(tracking_uri=tracking_uri, artifact_dir=artifact_dir)
    out_root = output_dir or ML_DIR
    out_root.mkdir(parents=True, exist_ok=True)
    tmp_dfs = out_root / "_tmp_spark_mlflow"
    tmp_dfs.mkdir(parents=True, exist_ok=True)

    source_df = silver_df if silver_df is not None else spark.read.format("delta").load(spark_path(SILVER))
    dataset = prepare_ml_dataset(source_df).persist()

    batch_df = dataset.filter(F.col("ingest_path") == "batch")
    if batch_df.limit(1).count() == 0:
        batch_df = dataset

    train_df, test_df = batch_df.randomSplit([0.8, 0.2], seed=42)
    train_df = train_df.persist()
    test_df = test_df.persist()
    speed_df = dataset.filter(F.col("ingest_path") == "speed").persist()

    train_count = train_df.count()
    test_count = test_df.count()
    speed_count = speed_df.count()

    experiments = [
        {"algorithm": "logistic_regression", "max_iter": 30, "reg_param": 0.1},
        {"algorithm": "naive_bayes", "smoothing": 1.0},
    ]

    results = []
    best_entry = None

    try:
        for cfg in experiments:
            algo = cfg["algorithm"]
            algo_params = {k: v for k, v in cfg.items() if k != "algorithm"}
            pipeline = build_pipeline(
                algorithm=algo,
                num_features=num_features,
                min_doc_freq=min_doc_freq,
                **algo_params,
            )

            with mlflow.start_run(run_name=algo) as run:
                t0 = time.time()
                fitted = pipeline.fit(train_df)
                train_time = round(time.time() - t0, 2)

                labels = list(fitted.stages[0].labels)
                converter = IndexToString(
                    inputCol="prediction",
                    outputCol="predicted_theme",
                    labels=labels,
                )
                preds = converter.transform(fitted.transform(test_df)).persist()
                metrics, per_class, confusion = evaluate_predictions(preds, labels)
                preds.unpersist()

                speed_metrics = {}
                speed_samples = []
                if speed_count > 0:
                    speed_preds = converter.transform(fitted.transform(speed_df)).persist()
                    speed_eval, _, _ = evaluate_predictions(speed_preds, labels)
                    speed_metrics = {"speed_accuracy": speed_eval["accuracy"], "speed_f1": speed_eval["f1_score"]}
                    speed_samples = [
                        {
                            "title": r["title"],
                            "actual_theme": r["theme"],
                            "predicted_theme": r["predicted_theme"],
                        }
                        for r in speed_preds.select("title", "theme", "predicted_theme").limit(10).collect()
                    ]
                    speed_preds.unpersist()

                mlflow.log_params(
                    {
                        "algorithm": algo,
                        "features": "TF-IDF (HashingTF + IDF)",
                        "num_features": num_features,
                        "min_doc_freq": min_doc_freq,
                        "train_count": train_count,
                        "test_count": test_count,
                        "speed_count": speed_count,
                        **algo_params,
                    }
                )
                mlflow.log_metrics({**metrics, **speed_metrics, "train_time_s": train_time})

                run_art_dir = out_root / f"artifacts_{algo}"
                run_art_dir.mkdir(parents=True, exist_ok=True)
                report_path = run_art_dir / "classification_report.json"
                report_path.write_text(
                    json.dumps({"metrics": metrics, "per_class": per_class, "speed_samples": speed_samples}, indent=2, ensure_ascii=False),
                    encoding="utf-8",
                )
                cm_path = run_art_dir / "confusion_matrix.csv"
                pd.DataFrame(confusion).to_csv(cm_path, index=False)

                mlflow.log_artifact(str(report_path))
                mlflow.log_artifact(str(cm_path))

                mlflow.spark.log_model(
                    spark_model=fitted,
                    artifact_path="model",
                    dfs_tmpdir=spark_path(tmp_dfs),
                )

                entry = {
                    "run_id": run.info.run_id,
                    "algorithm": algo,
                    "metrics": metrics,
                    "speed_metrics": speed_metrics,
                    "per_class": per_class,
                    "train_time_s": train_time,
                    "speed_samples": speed_samples,
                    "model": fitted,
                }
                results.append(entry)
                print(
                    f"[{algo}] accuracy={metrics['accuracy']:.4f} "
                    f"precision={metrics['precision']:.4f} "
                    f"recall={metrics['recall']:.4f} "
                    f"f1={metrics['f1_score']:.4f} "
                    f"(temps={train_time}s)",
                    flush=True,
                )

                if best_entry is None or metrics["f1_score"] > best_entry["metrics"]["f1_score"]:
                    best_entry = entry

        if best_entry is not None:
            best_dir = out_root / "best_topic_model"
            best_entry["model"].write().overwrite().save(spark_path(best_dir))
            if register_best:
                try:
                    mlflow.register_model(
                        model_uri=f"runs:/{best_entry['run_id']}/model",
                        name=REGISTERED_MODEL_NAME,
                    )
                except Exception as exc:
                    print(f"Note Model Registry : {exc}", flush=True)

            summary = {
                "experiment": EXPERIMENT_NAME,
                "best_algorithm": best_entry["algorithm"],
                "best_run_id": best_entry["run_id"],
                "best_metrics": best_entry["metrics"],
                "speed_metrics": best_entry["speed_metrics"],
                "runs": [
                    {
                        "run_id": r["run_id"],
                        "algorithm": r["algorithm"],
                        "metrics": r["metrics"],
                        "speed_metrics": r["speed_metrics"],
                        "per_class": r["per_class"],
                        "train_time_s": r["train_time_s"],
                    }
                    for r in results
                ],
                "speed_samples": best_entry["speed_samples"],
            }
            (out_root / "latest_ml_report.json").write_text(
                json.dumps(summary, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            print(
                f"Meilleur modele : {best_entry['algorithm']} "
                f"(F1={best_entry['metrics']['f1_score']:.4f}) -> {best_dir}",
                flush=True,
            )
            return summary
    finally:
        shutil.rmtree(tmp_dfs, ignore_errors=True)
        speed_df.unpersist()
        test_df.unpersist()
        train_df.unpersist()
        dataset.unpersist()

    return {"runs": []}


def main() -> None:
    spark = get_spark("news-ml-classification")
    try:
        num_features = int(os.environ.get("ML_NUM_FEATURES", "10000"))
        min_doc_freq = int(os.environ.get("ML_MIN_DOC_FREQ", "2"))
        summary = train_and_evaluate(
            spark,
            num_features=num_features,
            min_doc_freq=min_doc_freq,
        )
        if summary.get("speed_samples"):
            print("\nPredictions sur articles API temps reel (speed) :", flush=True)
            for item in summary["speed_samples"][:5]:
                print(
                    f"  - [{item['actual_theme']} -> predit: {item['predicted_theme']}] "
                    f"{item['title'][:80]}",
                    flush=True,
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()