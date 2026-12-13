import os
import sys

# IMPORTANT : doit être défini AVANT d'importer pyspark (fix Windows Microsoft Store)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import mlflow
import mlflow.spark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    RegexTokenizer,
    StopWordsRemover,
    HashingTF,
    IDF,
    StringIndexer,
    IndexToString,
)
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# Chemins Lakehouse
SILVER_PATH = "lakehouse/silver/articles"
GOLD_SENTIMENT_PATH = "lakehouse/gold/articles_sentiment"
MLFLOW_TRACKING_URI = "sqlite:///mlflow.db"
EXPERIMENT_NAME = "news-sentiment-analysis"


def create_spark_session() -> SparkSession:
    """Initialise Spark avec support Delta Lake et le Python du venv."""
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("NewsIntelligence-SentimentNLP")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.driver.memory", "4g")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# Instance paresseuse par worker Spark pour éviter les problèmes de sérialisation
_vader_analyzer = None


def _label_with_vader(text: str) -> str:
    global _vader_analyzer
    if not text or not text.strip():
        return "neutral"
    if _vader_analyzer is None:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        _vader_analyzer = SentimentIntensityAnalyzer()

    score = _vader_analyzer.polarity_scores(text)["compound"]
    if score >= 0.05:
        return "positive"
    elif score <= -0.05:
        return "negative"
    return "neutral"


vader_udf = F.udf(_label_with_vader, StringType())


def prepare_dataset(spark: SparkSession):
    """Charge Silver, prépare le texte et s'assure de la présence du label sentiment."""
    df = spark.read.format("delta").load(SILVER_PATH)

    # Concaténation title + description et nettoyage basique
    df = (
        df.withColumn(
            "raw_text",
            F.concat_ws(
                " ",
                F.coalesce(F.col("title"), F.lit("")),
                F.coalesce(F.col("description"), F.lit("")),
            ),
        )
        .withColumn(
            "clean_text",
            F.trim(
                F.regexp_replace(
                    F.lower(F.col("raw_text")), r"http\S+|[^a-zA-Z\s]", " "
                )
            ),
        )
        .filter(F.length(F.col("clean_text")) > 10)
    )

    valid_labels = ["positive", "negative", "neutral"]
    has_sentiment_col = "sentiment" in df.columns

    if has_sentiment_col:
        labeled_count = df.filter(F.lower(F.col("sentiment")).isin(valid_labels)).count()
    else:
        labeled_count = 0

    if has_sentiment_col and labeled_count >= 200:
        print(f"[INFO] Utilisation de la colonne 'sentiment' existante ({labeled_count} articles).")
        df = df.withColumn("sentiment_label", F.lower(F.col("sentiment"))).filter(
            F.col("sentiment_label").isin(valid_labels)
        )
        labeling_source = "newsdata_native"
    else:
        print("[INFO] Colonne 'sentiment' absente/insuffisante -> labellisation automatique via VADER.")
        df = df.withColumn("sentiment_label", vader_udf(F.col("raw_text")))
        labeling_source = "vader_weak_supervision"

    # Met en cache pour ne pas recalculer VADER à chaque étape Spark
    df = df.cache()
    return df, labeling_source


def evaluate_predictions(predictions) -> dict:
    """Calcule Accuracy, Precision, Recall et F1-score pondérés."""
    metrics = {}
    for metric_name, key in [
        ("accuracy", "accuracy"),
        ("weightedPrecision", "precision"),
        ("weightedRecall", "recall"),
        ("f1", "f1_score"),
    ]:
        evaluator = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName=metric_name
        )
        metrics[key] = round(float(evaluator.evaluate(predictions)), 4)
    return metrics


def analyze_entity_sentiment(df, keyword: str):
    """Filtre les articles mentionnant une entité/entreprise et agrège le sentiment."""
    pattern = rf"\b{keyword.lower()}\b"
    subset = df.filter(F.lower(F.col("title")).rlike(pattern))
    total = subset.count()
    print(f"\n--- Analyse de tonalité pour '{keyword}' ({total} articles dans le titre) ---")
    if total > 0:
        (
            subset.groupBy("predicted_sentiment")
            .count()
            .withColumn(
                "pourcentage", F.round((F.col("count") / F.lit(total)) * 100, 2)
            )
            .orderBy(F.desc("count"))
            .show()
        )


def train_and_evaluate():
    spark = create_spark_session()
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    df, labeling_source = prepare_dataset(spark)

    # Aperçu de la distribution des classes
    print("\n--- Distribution des sentiments ---")
    df.groupBy("sentiment_label").count().show()

    # Indexation des labels (string -> 0, 1, 2)
    label_indexer = StringIndexer(
        inputCol="sentiment_label", outputCol="label", handleInvalid="skip"
    ).fit(df)
    df_indexed = label_indexer.transform(df).cache()

    train_df, test_df = df_indexed.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()

    # Étapes communes de Feature Engineering (TF-IDF)
    tokenizer = RegexTokenizer(inputCol="clean_text", outputCol="tokens", pattern=r"\W+")
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
    hashing_tf = HashingTF(inputCol="filtered_tokens", outputCol="raw_features", numFeatures=10000)
    idf = IDF(inputCol="raw_features", outputCol="features", minDocFreq=3)

    # Modèles candidats à comparer
    candidates = {
        "LogisticRegression_TFIDF": LogisticRegression(
            featuresCol="features", labelCol="label", maxIter=50, regParam=0.05
        ),
        "NaiveBayes_TFIDF": NaiveBayes(
            featuresCol="features", labelCol="label", smoothing=1.0, modelType="multinomial"
        ),
    }

    best_model = None
    best_f1 = -1.0
    best_model_name = None

    for model_name, classifier in candidates.items():
        with mlflow.start_run(run_name=model_name):
            pipeline = Pipeline(stages=[tokenizer, remover, hashing_tf, idf, classifier])
            model = pipeline.fit(train_df)
            preds = model.transform(test_df)

            metrics = evaluate_predictions(preds)
            print(f"\n[{model_name}] Résultats : {metrics}")

            # Log MLflow
            mlflow.log_param("model_type", model_name)
            mlflow.log_param("labeling_source", labeling_source)
            mlflow.log_param("num_features_tfidf", 10000)
            mlflow.log_param("train_rows", train_df.count())
            mlflow.log_param("test_rows", test_df.count())
            mlflow.log_metrics(metrics)

            try:
                mlflow.spark.log_model(model, artifact_path="spark_sentiment_model")
            except Exception as e:
                print(f"[WARN] Impossible de logguer l'artefact Spark MLflow : {e}")

            if metrics["f1_score"] > best_f1:
                best_f1 = metrics["f1_score"]
                best_model = model
                best_model_name = model_name

    print(f"\nMeilleur modèle retenu : {best_model_name} (F1-score = {best_f1})")

    # Inférence sur tout le corpus Silver + reconversion label numérique -> texte
    label_converter = IndexToString(
        inputCol="prediction",
        outputCol="predicted_sentiment",
        labels=label_indexer.labels,
    )
    scored_df = label_converter.transform(best_model.transform(df_indexed))

    # Sélection des colonnes utiles pour la couche Gold / Superset
    cols_to_keep = [
        c for c in ["article_id", "title", "theme", "source_name", "published_at", "source_system"]
        if c in scored_df.columns
    ]
    gold_sentiment_df = scored_df.select(
        *cols_to_keep,
        F.col("sentiment_label").alias("reference_sentiment"),
        F.col("predicted_sentiment"),
    )

    gold_sentiment_df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(GOLD_SENTIMENT_PATH)
    print(f"[OK] Prédictions sauvegardées dans {GOLD_SENTIMENT_PATH}")

    # Exemple concret : analyser la tonalité autour d'une entreprise ou d'un sujet
    analyze_entity_sentiment(gold_sentiment_df, keyword="apple")
    analyze_entity_sentiment(gold_sentiment_df, keyword="ai")

    spark.stop()


if __name__ == "__main__":
    train_and_evaluate()