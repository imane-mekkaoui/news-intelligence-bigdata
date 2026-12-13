"""Chemins du lakehouse, Kafka Connect et table source PostgreSQL."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_env_file(env_path: Path | None = None) -> None:
    """Charge un fichier .env sans écraser les variables déjà définies."""
    target = env_path or (ROOT / ".env")
    if not target.exists():
        return
    for raw_line in target.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


load_env_file()

DATA_DIR = ROOT / "data" / "newsdata"
QUALITY_DIR = Path(os.environ.get("QUALITY_DIR", ROOT / "lakehouse" / "quality"))
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000" if not (Path("/.dockerenv").exists() or os.environ.get("RUNNING_IN_DOCKER") == "1") else "http://minio:9000")
MINIO_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "password123")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "news-lakehouse")
LAKE = ROOT / "lakehouse"
BRONZE_BATCH = LAKE / "bronze" / "batch"
BRONZE_SPEED = LAKE / "bronze" / "speed"
SILVER = LAKE / "silver" / "articles"
REJECTS = LAKE / "rejects"
GOLD = LAKE / "gold"
MINIO_PREFIXES = {
    BRONZE_BATCH: "bronze/batch",
    BRONZE_SPEED: "bronze/speed",
    SILVER: "silver/articles",
    REJECTS: "rejects",
    GOLD: "gold",
}
CONNECT_CONFIG = ROOT / "connect" / "news-cdc.json"
CDC_TOPIC = "news.public.source_articles"

CORPUS = "newsdata"
API_CORPUS = "newsdata_api"
CORPUS_CITATION = (
    "NewsData.io free datasets. CSV, licence CC BY 4.0. "
    "https://github.com/newsdataapi/newsdata.io-free-datasets"
)


def in_docker() -> bool:
    return Path("/.dockerenv").exists() or os.environ.get("RUNNING_IN_DOCKER") == "1"


def postgres_host() -> str:
    if os.environ.get("POSTGRES_HOST"):
        return os.environ["POSTGRES_HOST"]
    return "postgres" if in_docker() else "localhost"


def kafka_bootstrap() -> str:
    if os.environ.get("KAFKA_BOOTSTRAP"):
        return os.environ["KAFKA_BOOTSTRAP"]
    return "kafka:9092" if in_docker() else "localhost:29092"


def connect_url() -> str:
    if os.environ.get("CONNECT_URL"):
        return os.environ["CONNECT_URL"].rstrip("/")
    return "http://connect:8083" if in_docker() else "http://localhost:8083"


def spark_path(path) -> str:
    text = str(path)
    if text.startswith("s3a://") or text.startswith("s3://"):
        return text
    return Path(text).resolve().as_posix()


def ensure_dirs() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    QUALITY_DIR.mkdir(parents=True, exist_ok=True)
    for path in MINIO_PREFIXES:
        path.mkdir(parents=True, exist_ok=True)


def ensure_bucket() -> None:
    try:
        client = _s3_client()
        names = [item["Name"] for item in client.list_buckets().get("Buckets", [])]
        if MINIO_BUCKET not in names:
            client.create_bucket(Bucket=MINIO_BUCKET)
            print(f"Bucket cree : {MINIO_BUCKET}")
        else:
            print(f"Bucket present : {MINIO_BUCKET}")
    except Exception as exc:
        print(f"[WARN] MinIO indisponible ({exc}) - stockage local utilise.")



def _s3_client():
    import boto3
    from botocore.client import Config

    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def publish_to_minio() -> int:
    """Copie les tables Delta (parquet + journal) dans le bucket MinIO."""
    try:
        client = _s3_client()
        uploaded = 0
        for local, prefix in MINIO_PREFIXES.items():
            if not local.exists():
                continue
            for path in local.rglob("*"):
                if not path.is_file():
                    continue
                key = f"{prefix}/{path.relative_to(local).as_posix()}"
                client.upload_file(str(path), MINIO_BUCKET, key)
                uploaded += 1
        print(f"MinIO : {uploaded} fichiers dans s3://{MINIO_BUCKET}/")
        return uploaded
    except Exception as exc:
        print(f"[WARN] Publish MinIO ignore ({exc})")
        return 0



def connect_postgres():
    import psycopg2

    return psycopg2.connect(
        host=postgres_host(),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "news_dw"),
        user=os.environ.get("POSTGRES_USER", "admin"),
        password=os.environ.get("POSTGRES_PASSWORD", "admin"),
        connect_timeout=5,
    )


def ensure_schema() -> None:
    statements = [
        """
        CREATE TABLE IF NOT EXISTS source_articles (
            article_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            description TEXT NOT NULL,
            theme_label TEXT NOT NULL,
            split TEXT NOT NULL,
            source_name TEXT,
            corpus TEXT NOT NULL,
            link TEXT,
            published_at TEXT,
            inserted_at TIMESTAMP DEFAULT NOW()
        )
        """,
        "ALTER TABLE source_articles ADD COLUMN IF NOT EXISTS link TEXT",
        "ALTER TABLE source_articles ADD COLUMN IF NOT EXISTS published_at TEXT",
    ]
    conn = connect_postgres()
    try:
        cur = conn.cursor()
        for statement in statements:
            cur.execute(statement)
        conn.commit()
        cur.close()
    finally:
        conn.close()