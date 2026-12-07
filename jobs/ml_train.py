"""Spark MLlib : classification des rubriques, clustering et prévision du volume.

Le pipeline de classification suit le cahier des charges : nettoyage déjà fait en
Silver, tokenisation, suppression des mots vides, TF-IDF, puis Logistic Regression,
Naive Bayes et Random Forest. Le meilleur modèle (F1) est conservé pour prédire
la rubrique d'un nouvel article. Les expériences partent dans MLflow.
"""

import json
import sys
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.classification import LogisticRegression, NaiveBayes, RandomForestClassifier
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import (
    CountVectorizer,
    IDF,
    IndexToString,
    RegexTokenizer,
    StopWordsRemover,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import LinearRegression
from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs.common import GOLD, LAKE, publish_to_minio, spark_path
from jobs.text_features import THEMES

SEED = 7
TRAIN_FRACTION = 0.8
VOCAB_SIZE = 3000
MIN_DF = 5
CLUSTER_K = 5
MODEL_DIR = LAKE / "models" / "rubrique"
REPORT_PATH = LAKE / "ml" / "latest.json"


def stopwords() -> list:
    words = set()
    for lang in ("english", "french", "german"):
        words.update(StopWordsRemover.loadDefaultStopWords(lang))
    words.update({"news", "http", "https", "www", "com", "said", "says"})
    return sorted(words)


def _write(frame, name: str) -> int:
    location = GOLD / name
    location.mkdir(parents=True, exist_ok=True)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(spark_path(location))
    count = frame.count()
    print(f"Gold {name} : {count} lignes", flush=True)
    return count


def _scores(pred) -> dict:
    evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    return {
        "accuracy": round(evaluator.setMetricName("accuracy").evaluate(pred), 4),
        "precision": round(evaluator.setMetricName("weightedPrecision").evaluate(pred), 4),
        "recall": round(evaluator.setMetricName("weightedRecall").evaluate(pred), 4),
        "f1": round(evaluator.setMetricName("f1").evaluate(pred), 4),
    }


def _per_class(rows: list) -> list:
    labels = sorted({row["theme"] for row in rows} | {row["theme_predit"] for row in rows})
    actual = {label: 0 for label in labels}
    predicted = {label: 0 for label in labels}
    matched = {label: 0 for label in labels}
    for row in rows:
        actual[row["theme"]] += row["count"]
        predicted[row["theme_predit"]] += row["count"]
        if row["theme"] == row["theme_predit"]:
            matched[row["theme"]] += row["count"]
    report = []
    for label in labels:
        precision = matched[label] / predicted[label] if predicted[label] else 0.0
        recall = matched[label] / actual[label] if actual[label] else 0.0
        f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
        report.append({
            "theme": label,
            "support": actual[label],
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1": round(f1, 4),
        })
    return report


def _mlflow():
    import mlflow

    tracking = LAKE / "mlflow"
    tracking.mkdir(parents=True, exist_ok=True)
    mlflow.set_tracking_uri(tracking.resolve().as_uri())
    return mlflow


def _log_spark_model(mlflow, model) -> None:
    try:
        try:
            mlflow.spark.log_model(model, artifact_path="model")
        except TypeError:
            mlflow.spark.log_model(model, name="model")
    except Exception as exc:
        print(f"MLflow : le modèle reste sur disque ({exc})", flush=True)


def _read_articles(spark):
    articles = (
        spark.read.format("delta")
        .load(spark_path(LAKE / "silver" / "articles"))
        .select("article_id", "text", "theme", "published_at", "source_name")
        .filter(F.col("theme").isin(THEMES))
        .filter(F.length("text") >= 20)
    )
    if articles.limit(1).count() == 0:
        raise RuntimeError("Silver vide. Lancez d'abord python -m jobs.build_lakehouse")
    return articles


def _split(articles):
    themes = [row.theme for row in articles.select("theme").distinct().collect()]
    train_df = articles.sampleBy("theme", {theme: TRAIN_FRACTION for theme in themes}, seed=SEED).cache()
    train_df.count()
    test_df = articles.join(train_df.select("article_id"), "article_id", "left_anti").cache()
    test_df.count()
    return train_df, test_df


def _feature_model(train_df):
    tokenizer = RegexTokenizer(
        inputCol="text",
        outputCol="tokens",
        pattern=r"[^\p{L}\p{N}]+",
        minTokenLength=3,
        toLowercase=True,
    )
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered", stopWords=stopwords())
    counts = CountVectorizer(
        inputCol="filtered",
        outputCol="tf",
        vocabSize=VOCAB_SIZE,
        minDF=MIN_DF,
    )
    idf = IDF(inputCol="tf", outputCol="features")
    return Pipeline(stages=[tokenizer, remover, counts, idf]).fit(train_df)


def train_classification(spark, articles, mlflow) -> dict:
    train_df, test_df = _split(articles)
    train_count = train_df.count()
    test_count = test_df.count()
    print(f"Classification : {train_count} articles d'entraînement, {test_count} de test", flush=True)

    indexer = StringIndexer(inputCol="theme", outputCol="label", handleInvalid="keep").fit(train_df)
    train_labeled = indexer.transform(train_df)
    test_labeled = indexer.transform(test_df)
    features = _feature_model(train_labeled)
    vocab_size = len(features.stages[2].vocabulary)
    train_feat = features.transform(train_labeled).cache()
    test_feat = features.transform(test_labeled).cache()
    train_feat.count()
    test_feat.count()

    candidates = {
        "logistic_regression": LogisticRegression(
            featuresCol="features",
            labelCol="label",
            family="multinomial",
            maxIter=80,
            regParam=0.05,
        ),
        "naive_bayes": NaiveBayes(
            featuresCol="features",
            labelCol="label",
            modelType="multinomial",
            smoothing=1.0,
        ),
        "random_forest": RandomForestClassifier(
            featuresCol="features",
            labelCol="label",
            numTrees=20,
            maxDepth=8,
            subsamplingRate=0.6,
            featureSubsetStrategy="sqrt",
            seed=SEED,
        ),
    }
    decoder = IndexToString(inputCol="prediction", outputCol="theme_predit", labels=indexer.labels)
    metrics = []
    confusion_rows = []
    per_class_rows = []
    fitted_models = {}
    mlflow.set_experiment("classification-rubriques")

    for name, estimator in candidates.items():
        print(f"Entraînement {name}", flush=True)
        try:
            fitted = estimator.fit(train_feat)
            pred = decoder.transform(fitted.transform(test_feat))
            scores = _scores(pred)
            counts = [
                {"modele": name, "theme": row.theme, "theme_predit": row.theme_predit, "count": int(row["count"])}
                for row in pred.groupBy("theme", "theme_predit").count().collect()
            ]
        except Exception:
            traceback.print_exc()
            continue
        fitted_models[name] = fitted
        scores["modele"] = name
        metrics.append(scores)
        confusion_rows.extend(counts)
        for row in _per_class(counts):
            row["modele"] = name
            per_class_rows.append(row)
        print(
            f"  {name} : accuracy {scores['accuracy']}  precision {scores['precision']}  "
            f"recall {scores['recall']}  f1 {scores['f1']}",
            flush=True,
        )
        with mlflow.start_run(run_name=name):
            mlflow.log_params({
                "algo": name,
                "vocab_size": vocab_size,
                "min_df": MIN_DF,
                "train_fraction": TRAIN_FRACTION,
                "train_rows": train_count,
                "test_rows": test_count,
            })
            mlflow.log_metrics({
                "accuracy": scores["accuracy"],
                "precision": scores["precision"],
                "recall": scores["recall"],
                "f1": scores["f1"],
            })

    if not metrics:
        train_feat.unpersist()
        test_feat.unpersist()
        raise RuntimeError("Aucun modèle de classification n'a abouti.")

    best = max(metrics, key=lambda item: item["f1"])
    best_name = best["modele"]
    serving = PipelineModel(stages=[*features.stages, fitted_models[best_name], decoder])
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    serving.write().overwrite().save(spark_path(MODEL_DIR))
    print(f"Modèle retenu : {best_name} (f1 {best['f1']}) -> {MODEL_DIR}", flush=True)

    with mlflow.start_run(run_name=f"{best_name}-retenu"):
        mlflow.log_params({"algo": best_name, "retenu": "oui", "vocab_size": vocab_size})
        mlflow.log_metrics({key: best[key] for key in ("accuracy", "precision", "recall", "f1")})
        _log_spark_model(mlflow, serving)

    jeu = (
        train_df.select("article_id").withColumn("jeu", F.lit("train"))
        .unionByName(test_df.select("article_id").withColumn("jeu", F.lit("test")))
    )
    scored = (
        serving.transform(articles)
        .join(jeu, "article_id")
        .withColumn("confiance", F.array_max(vector_to_array(F.col("probability"))))
        .select("article_id", "theme", "theme_predit", "confiance", "jeu")
        .withColumn("modele", F.lit(best_name))
    )
    counts = {
        "ml_metrics": _write(spark.createDataFrame(metrics), "ml_metrics"),
        "ml_confusion": _write(spark.createDataFrame(confusion_rows), "ml_confusion"),
        "ml_per_class": _write(spark.createDataFrame(per_class_rows), "ml_per_class"),
        "ml_predictions": _write(scored, "ml_predictions"),
    }
    train_feat.unpersist()
    test_feat.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    return {
        "train_rows": train_count,
        "test_rows": test_count,
        "vocab_size": vocab_size,
        "best_model": best_name,
        "models": metrics,
        "per_class": [row for row in per_class_rows if row["modele"] == best_name],
        "confusion": [row for row in confusion_rows if row["modele"] == best_name],
        "tables": counts,
    }


def train_clustering(spark, articles, mlflow, feature_source) -> dict:
    """Regroupe les articles sur le TF-IDF ajusté à l'entraînement de la classification."""
    print(f"Clustering KMeans k={CLUSTER_K}", flush=True)
    featured = feature_source.transform(
        articles.select("article_id", "theme", "text")
    ).select("article_id", "theme", "features")
    model = KMeans(k=CLUSTER_K, seed=SEED, maxIter=20, featuresCol="features", predictionCol="cluster").fit(featured)
    clustered = model.transform(featured).cache()
    sample_size = min(4000, clustered.count())
    sample = clustered.sample(False, min(1.0, sample_size / clustered.count()), seed=SEED)
    silhouette = round(
        ClusteringEvaluator(featuresCol="features", predictionCol="cluster").evaluate(sample),
        4,
    )
    vocab = feature_source.stages[2].vocabulary
    terms = []
    for cluster_id, center in enumerate(model.clusterCenters()):
        order = sorted(range(len(center)), key=lambda index: float(center[index]), reverse=True)[:8]
        for rank, index in enumerate(order, start=1):
            if index >= len(vocab):
                continue
            terms.append({
                "cluster": int(cluster_id),
                "rang": rank,
                "terme": vocab[index],
                "poids": round(float(center[index]), 4),
            })
    profiles = []
    window = Window.partitionBy("cluster").orderBy(F.desc("nb"))
    majority = (
        clustered.groupBy("cluster", "theme")
        .count()
        .withColumnRenamed("count", "nb")
        .withColumn("rang", F.row_number().over(window))
        .filter(F.col("rang") == 1)
        .collect()
    )
    for row in majority:
        profiles.append({"cluster": int(row.cluster), "theme_majoritaire": row.theme, "nb": int(row.nb)})
        print(f"  cluster {row.cluster} : {row.theme} ({row.nb})", flush=True)
    print(f"  silhouette (échantillon) : {silhouette}", flush=True)

    mlflow.set_experiment("clustering-articles")
    with mlflow.start_run(run_name="kmeans"):
        mlflow.log_params({"k": CLUSTER_K, "features": "tfidf"})
        mlflow.log_metrics({"silhouette": silhouette})

    counts = {
        "ml_clusters": _write(clustered.select("article_id", "theme", "cluster"), "ml_clusters"),
        "ml_cluster_terms": _write(spark.createDataFrame(terms), "ml_cluster_terms"),
        "ml_cluster_profiles": _write(spark.createDataFrame(profiles), "ml_cluster_profiles"),
    }
    clustered.unpersist()
    return {"k": CLUSTER_K, "silhouette": silhouette, "profiles": profiles, "terms": terms, "tables": counts}


def train_forecast(spark, articles, mlflow) -> dict:
    """Prévoit le nombre d'articles par heure et signale les volumes éloignés du modèle."""
    print("Prévision du volume horaire", flush=True)
    window = Window.orderBy("heure")
    hourly = (
        articles.withColumn("ts", F.to_timestamp("published_at"))
        .filter(F.col("ts").isNotNull())
        .withColumn("heure", F.date_trunc("hour", "ts"))
        .groupBy("heure")
        .agg(F.count("*").cast("double").alias("nb_articles"))
        .withColumn("t", F.row_number().over(window).cast("double"))
        .withColumn("hod", F.hour("heure").cast("double"))
        .withColumn("hod_sin", F.sin(F.col("hod") * F.lit(2 * 3.14159265 / 24)))
        .withColumn("hod_cos", F.cos(F.col("hod") * F.lit(2 * 3.14159265 / 24)))
    )
    assembled = VectorAssembler(inputCols=["t", "hod_sin", "hod_cos"], outputCol="vol_features").transform(hourly)
    total = assembled.count()
    if total < 8:
        print("Série trop courte pour une prévision.", flush=True)
        return {"rmse": None, "mae": None, "anomalies": 0, "tables": {}}
    cut = float(int(total * TRAIN_FRACTION))
    train_h = assembled.filter(F.col("t") <= cut)
    test_h = assembled.filter(F.col("t") > cut)
    model = LinearRegression(
        featuresCol="vol_features",
        labelCol="nb_articles",
        maxIter=50,
        regParam=0.1,
    ).fit(train_h)
    pred = model.transform(assembled).withColumn("residu", F.col("nb_articles") - F.col("prediction"))
    test_pred = pred.filter(F.col("t") > cut)
    evaluator = RegressionEvaluator(labelCol="nb_articles", predictionCol="prediction")
    rmse = round(evaluator.setMetricName("rmse").evaluate(test_pred), 2)
    mae = round(evaluator.setMetricName("mae").evaluate(test_pred), 2)
    spread = pred.filter(F.col("t") <= cut).select(F.stddev("residu").alias("ecart")).collect()[0].ecart
    threshold = float(spread) * 2 if spread else 0.0
    volume = (
        pred.withColumn("anomalie", F.abs(F.col("residu")) > F.lit(threshold))
        .withColumn("heure", F.date_format("heure", "yyyy-MM-dd HH:mm"))
        .withColumn("nb_prevu", F.round("prediction", 1))
        .withColumn("residu", F.round("residu", 1))
        .select("heure", "nb_articles", "nb_prevu", "residu", "anomalie")
    )
    anomaly_count = volume.filter(F.col("anomalie")).count()
    print(f"  test RMSE {rmse}  MAE {mae}  anomalies {anomaly_count}", flush=True)
    for row in volume.filter(F.col("anomalie")).orderBy(F.abs(F.col("residu")).desc()).take(8):
        print(f"  {row.heure} : {row.nb_articles} articles, prévu {row.nb_prevu}", flush=True)

    mlflow.set_experiment("prevision-volume")
    with mlflow.start_run(run_name="regression-horaire"):
        mlflow.log_params({"features": "tendance,heure_sin,heure_cos", "train_fraction": TRAIN_FRACTION})
        mlflow.log_metrics({"rmse": float(rmse), "mae": float(mae), "anomalies": float(anomaly_count)})

    return {
        "rmse": rmse,
        "mae": mae,
        "anomalies": anomaly_count,
        "seuil_residu": round(threshold, 2),
        "tables": {"ml_volume": _write(volume, "ml_volume")},
    }


def train_all(spark) -> dict:
    mlflow = _mlflow()
    articles = _read_articles(spark).cache()
    articles.count()
    classification = train_classification(spark, articles, mlflow)
    serving = PipelineModel.load(spark_path(MODEL_DIR))
    feature_source = PipelineModel(stages=serving.stages[:4])
    clustering = train_clustering(spark, articles, mlflow, feature_source)
    forecast = train_forecast(spark, articles, mlflow)
    articles.unpersist()
    report = {
        "classification": {key: classification[key] for key in (
            "train_rows", "test_rows", "vocab_size", "best_model", "models", "per_class", "confusion",
        )},
        "clustering": {key: clustering[key] for key in ("k", "silhouette", "profiles")},
        "forecast": {key: forecast[key] for key in ("rmse", "mae", "anomalies", "seuil_residu") if key in forecast},
        "model_path": str(MODEL_DIR),
        "mlflow_path": str(LAKE / "mlflow"),
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Rapport : {REPORT_PATH}", flush=True)
    return report


def load_model():
    """Pipeline prêt à prédire theme_predit à partir de la colonne text."""
    return PipelineModel.load(spark_path(MODEL_DIR))


def main() -> None:
    from jobs.spark_session import get_spark

    spark = get_spark("news-mllib")
    try:
        print(train_all(spark), flush=True)
        print("UPLOAD", publish_to_minio(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
