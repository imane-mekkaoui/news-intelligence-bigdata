-- Run after exporting Gold to PostgreSQL. These views use only analytics tables.

CREATE OR REPLACE VIEW gold.v_sentiment_by_theme AS
SELECT
    s.sentiment_label,
    c.category_name,
    SUM(f.article_count) AS nb_articles
FROM gold.fact_news AS f
JOIN gold.dim_sentiment AS s ON s.sentiment_id = f.sentiment_id
JOIN gold.dim_category AS c ON c.category_id = f.category_id
GROUP BY s.sentiment_label, c.category_name;

CREATE OR REPLACE VIEW gold.v_sentiment_daily AS
SELECT
    d.date_jour,
    s.sentiment_label,
    SUM(f.article_count) AS nb_articles
FROM gold.fact_news AS f
JOIN gold.dim_date AS d ON d.date_id = f.date_id
JOIN gold.dim_sentiment AS s ON s.sentiment_id = f.sentiment_id
GROUP BY d.date_jour, s.sentiment_label;

CREATE OR REPLACE VIEW gold.v_daily_trends AS
SELECT
    d.date_jour,
    c.category_name,
    SUM(f.article_count) AS nb_articles
FROM gold.fact_news AS f
JOIN gold.dim_date AS d ON d.date_id = f.date_id
JOIN gold.dim_category AS c ON c.category_id = f.category_id
GROUP BY d.date_jour, c.category_name;

CREATE OR REPLACE VIEW gold.v_speed_hourly AS
SELECT
    d.date_jour,
    d.heure,
    SUM(f.article_count) AS nb_articles
FROM gold.fact_news AS f
JOIN gold.dim_date AS d ON d.date_id = f.date_id
WHERE f.ingest_path = 'speed'
GROUP BY d.date_jour, d.heure;

CREATE OR REPLACE VIEW gold.v_media_by_country AS
SELECT
    COALESCE(NULLIF(s.source_country, 'non disponible'), 'non disponible') AS country_name,
    s.source_name,
    SUM(f.article_count) AS nb_articles
FROM gold.fact_news AS f
JOIN gold.dim_source AS s ON s.source_id = f.source_id
GROUP BY country_name, s.source_name;
