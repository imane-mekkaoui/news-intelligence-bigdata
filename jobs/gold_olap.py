"""Schéma en étoile et opérations OLAP Spark SQL, couche Gold."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs.common import GOLD, SILVER, publish_to_minio, spark_path
from jobs.geo import UNKNOWN_COUNTRY

STOPWORDS = {
    "avec", "dans", "pour", "cette", "cet", "ces", "les", "des", "une", "que", "qui",
    "pas", "plus", "sur", "par", "est", "sont", "aux", "mais", "comme", "tout", "tous",
    "aussi", "entre", "après", "apres", "sans", "sous", "dans", "dont", "elle", "elles",
    "nous", "vous", "leur", "leurs", "été", "ete", "être", "etre", "fait", "faire",
    "the", "and", "for", "with", "that", "from", "this", "was", "are", "have", "has",
    "been", "after", "about", "into", "over", "their", "will", "would", "your", "you",
    "news", "http", "https", "www", "com", "dans", "alors", "ainsi", "chez", "vers",
}

OLAP_SQL = {
    "olap_slice": """
        SELECT c.category_name, s.source_name, SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_category c ON f.category_id = c.category_id
        JOIN dim_source s ON f.source_id = s.source_id
        WHERE c.category_name = 'Business'
        GROUP BY c.category_name, s.source_name
        ORDER BY nb_articles DESC
    """,
    "olap_dice": """
        SELECT c.category_name, d.date_jour, s.source_name, SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_category c ON f.category_id = c.category_id
        JOIN dim_date d ON f.date_id = d.date_id
        JOIN dim_source s ON f.source_id = s.source_id
        WHERE c.category_name = 'Entertainment' AND d.date_jour = DATE '2021-10-25'
        GROUP BY c.category_name, d.date_jour, s.source_name
        ORDER BY nb_articles DESC
    """,
    "olap_drilldown": """
        SELECT d.annee, d.mois, d.jour, SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_date d ON f.date_id = d.date_id
        GROUP BY d.annee, d.mois, d.jour
        ORDER BY d.annee, d.mois, d.jour
    """,
    "olap_rollup": """
        SELECT
            CASE WHEN GROUPING(d.annee) = 1 THEN 'toutes' ELSE CAST(d.annee AS STRING) END AS annee,
            CASE WHEN GROUPING(d.mois) = 1 THEN 'tous' ELSE CAST(d.mois AS STRING) END AS mois,
            CASE WHEN GROUPING(d.jour) = 1 THEN 'tous' ELSE CAST(d.jour AS STRING) END AS jour,
            SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_date d ON f.date_id = d.date_id
        GROUP BY ROLLUP(d.annee, d.mois, d.jour)
        ORDER BY annee, mois, jour
    """,
    "olap_ranking_sources": """
        SELECT s.source_name, SUM(f.article_count) AS nb_articles,
               ROUND(100.0 * SUM(f.article_count) / SUM(SUM(f.article_count)) OVER (), 1) AS pourcentage
        FROM fact_news f
        JOIN dim_source s ON f.source_id = s.source_id
        GROUP BY s.source_name
        ORDER BY nb_articles DESC
        LIMIT 15
    """,
    "olap_ranking_categories": """
        SELECT c.category_name, SUM(f.article_count) AS nb_articles,
               ROUND(100.0 * SUM(f.article_count) / SUM(SUM(f.article_count)) OVER (), 1) AS pourcentage
        FROM fact_news f
        JOIN dim_category c ON f.category_id = c.category_id
        GROUP BY c.category_name
        ORDER BY nb_articles DESC
    """,
    "olap_agregation": """
        SELECT c.category_name, d.date_jour, SUM(f.article_count) AS nb_articles,
               SUM(f.word_count) AS total_mots
        FROM fact_news f
        JOIN dim_category c ON f.category_id = c.category_id
        JOIN dim_date d ON f.date_id = d.date_id
        GROUP BY c.category_name, d.date_jour
        ORDER BY d.date_jour, c.category_name
    """,
    "olap_heures": """
        SELECT d.heure, SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_date d ON f.date_id = d.date_id
        GROUP BY d.heure
        ORDER BY nb_articles DESC
    """,
    "olap_ranking_keywords": """
        SELECT k.keyword, COUNT(*) AS nb_articles
        FROM bridge_news_keyword b
        JOIN dim_keyword k ON b.keyword_id = k.keyword_id
        GROUP BY k.keyword
        ORDER BY nb_articles DESC
        LIMIT 20
    """,
    "olap_sentiments": """
        SELECT st.sentiment_label, c.category_name, SUM(f.article_count) AS nb_articles
        FROM fact_news f
        JOIN dim_sentiment st ON f.sentiment_id = st.sentiment_id
        JOIN dim_category c ON f.category_id = c.category_id
        GROUP BY st.sentiment_label, c.category_name
        ORDER BY nb_articles DESC
    """,
}


def _write(frame, name: str) -> int:
    location = GOLD / name
    location.mkdir(parents=True, exist_ok=True)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(spark_path(location))
    count = frame.count()
    print(f"Gold {name} : {count} lignes", flush=True)
    return count


def build_star(spark):
    silver = spark.read.format("delta").load(spark_path(SILVER)).withColumn(
        "ts", F.to_timestamp("published_at")
    )
    dated = silver.withColumn("date_id", F.date_format("ts", "yyyyMMddHH"))

    dim_date = dated.select(
        "date_id",
        F.to_date("ts").alias("date_jour"),
        F.dayofmonth("ts").alias("jour"),
        F.month("ts").alias("mois"),
        F.quarter("ts").alias("trimestre"),
        F.year("ts").alias("annee"),
        F.hour("ts").alias("heure"),
    ).dropDuplicates(["date_id"])

    if "source_country" not in dated.columns:
        dated = dated.withColumn("source_country", F.lit(UNKNOWN_COUNTRY))
    else:
        cleaned_country = F.lower(F.trim(F.col("source_country")))
        dated = dated.withColumn(
            "source_country",
            F.when(
                F.col("source_country").isNull()
                | (cleaned_country == "")
                | (cleaned_country == UNKNOWN_COUNTRY),
                F.lit(UNKNOWN_COUNTRY),
            ).otherwise(cleaned_country),
        )
    source_country = (
        dated.groupBy("source_name", "source_country")
        .count()
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("source_name").orderBy(F.col("count").desc(), F.col("source_country"))
            ),
        )
        .filter(F.col("rn") == 1)
        .select("source_name", "source_country")
    )
    dim_source = (
        dated.select("source_name")
        .dropDuplicates()
        .join(source_country, "source_name", "left")
        .withColumn("source_id", F.row_number().over(Window.orderBy("source_name")))
        .withColumn("source_country", F.coalesce(F.col("source_country"), F.lit(UNKNOWN_COUNTRY)))
        .select("source_id", "source_name", "source_country")
    )
    dim_category = (
        dated.select(F.col("theme").alias("category_name"))
        .dropDuplicates()
        .withColumn("category_id", F.row_number().over(Window.orderBy("category_name")))
        .select("category_id", "category_name")
    )
    countries = [
        row.source_country
        for row in dim_source.select("source_country").dropDuplicates().collect()
        if row.source_country
    ]
    if UNKNOWN_COUNTRY not in countries:
        countries.append(UNKNOWN_COUNTRY)
    countries = sorted(set(countries), key=lambda name: (name != UNKNOWN_COUNTRY, name))
    dim_country = spark.createDataFrame(
        [(index, name, name) for index, name in enumerate(countries)],
        ["country_id", "country_name", "region"],
    )
    dim_sentiment = spark.createDataFrame(
        [
            (0, "non classe", None),
            (1, "positive", 1.0),
            (2, "neutral", 0.0),
            (3, "negative", -1.0),
        ],
        ["sentiment_id", "sentiment_label", "sentiment_score"],
    )

    tokens = (
        dated.select("article_id", F.explode(F.split(F.lower(F.col("title")), r"[^\p{L}\p{N}]+")).alias("keyword"))
        .filter(F.length("keyword") >= 4)
        .filter(F.col("keyword").rlike(r"\p{L}"))
        .filter(~F.col("keyword").isin(list(STOPWORDS)))
        .dropDuplicates(["article_id", "keyword"])
    )
    ranked = tokens.withColumn(
        "rn", F.row_number().over(Window.partitionBy("article_id").orderBy(F.length("keyword").desc()))
    ).filter(F.col("rn") <= 5)
    dim_keyword = (
        ranked.select("keyword")
        .dropDuplicates()
        .withColumn("keyword_id", F.row_number().over(Window.orderBy("keyword")))
        .withColumn("topic", F.lit(None).cast("string"))
        .select("keyword_id", "keyword", "topic")
    )
    bridge = ranked.join(dim_keyword, "keyword").select(
        F.col("article_id").alias("news_id"), "keyword_id"
    )

    sentiment_path = GOLD / "articles_sentiment"
    if (sentiment_path / "_delta_log").exists():
        sent_df = (
            spark.read.format("delta")
            .load(spark_path(sentiment_path))
            .select("article_id", F.lower(F.col("predicted_sentiment")).alias("sentiment_label"))
            .dropDuplicates(["article_id"])
        )
        dated_with_sent = dated.join(sent_df, "article_id", "left").join(
            dim_sentiment.select("sentiment_id", "sentiment_label"),
            "sentiment_label",
            "left",
        )
    else:
        dated_with_sent = dated.withColumn("sentiment_id", F.lit(0))


    fact = (
        dated_with_sent.join(dim_source, "source_name")
        .join(dim_category, dated_with_sent.theme == dim_category.category_name)
        .join(dim_country, dim_source.source_country == dim_country.country_name, "left")
        .select(
            F.col("article_id").alias("news_id"),
            "date_id",
            "source_id",
            "category_id",
            F.coalesce(F.col("country_id"), F.lit(0)).alias("country_id"),
            F.coalesce(F.col("sentiment_id"), F.lit(0)).alias("sentiment_id"),
            F.lit(1).alias("article_count"),
            F.col("word_count").cast("int").alias("word_count"),
            "ingest_path",
        )
    )
    return {
        "dim_date": dim_date,
        "dim_source": dim_source,
        "dim_category": dim_category,
        "dim_country": dim_country,
        "dim_sentiment": dim_sentiment,
        "dim_keyword": dim_keyword,
        "bridge_news_keyword": bridge,
        "fact_news": fact,
    }


def build_olap(spark) -> dict:
    tables = build_star(spark)
    counts = {}
    for name, frame in tables.items():
        frame.createOrReplaceTempView(name)
        counts[name] = _write(frame, name)
    results = {}
    for name, query in OLAP_SQL.items():
        result = spark.sql(query)
        result.createOrReplaceTempView(name)
        results[name] = result
        counts[name] = _write(result, name)
    print("Roll-up année / mois / jour", flush=True)
    for row in results["olap_rollup"].collect():
        print(f"  {row.annee} / {row.mois} / {row.jour} : {row.nb_articles}", flush=True)
    print("Classement des rubriques", flush=True)
    for row in results["olap_ranking_categories"].collect():
        print(f"  {row.category_name} : {row.nb_articles} ({row.pourcentage} %)", flush=True)
    print("Top médias", flush=True)
    for row in results["olap_ranking_sources"].take(8):
        print(f"  {row.source_name} : {row.nb_articles}", flush=True)
    print("Top mots-clés", flush=True)
    for row in results["olap_ranking_keywords"].take(8):
        print(f"  {row.keyword} : {row.nb_articles}", flush=True)
    return counts


def main() -> None:
    from jobs.spark_session import get_spark

    spark = get_spark()
    try:
        print(build_olap(spark), flush=True)
        print("UPLOAD", publish_to_minio(), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
