from __future__ import annotations

import os
from pathlib import Path
from dotenv import load_dotenv

_DASHBOARD_DIR = Path(__file__).resolve().parent.parent
_REPO_ROOT = _DASHBOARD_DIR.parent

for _env_path in (_DASHBOARD_DIR / ".env", _REPO_ROOT / ".env"):
    if _env_path.exists():
        load_dotenv(dotenv_path=_env_path, override=False)
        break


def _resolve_dir(env_var: str, default_relative: str) -> Path:
    raw = os.getenv(env_var, "")
    if raw:
        p = Path(raw)
        return p if p.is_absolute() else (_DASHBOARD_DIR / p).resolve()
    return (_REPO_ROOT / default_relative).resolve()


def get_pg_config() -> dict:
    return {
        "host": os.getenv("PG_HOST", "localhost"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "dbname": os.getenv("PG_DB", "smartcity_analytics"),
        "user": os.getenv("PG_USER", "postgres"),
        "password": os.getenv("PG_PASSWORD", ""),
        "schema": os.getenv("PG_SCHEMA", "smartcity"),
    }


def get_mongo_config() -> dict:
    return {
        "uri": os.getenv("MONGO_URI", os.getenv("MONGODB_URI", "mongodb://127.0.0.1:27017")),
        "db_name": os.getenv("MONGO_DB", os.getenv("DATABASE_NAME", "smartcity_analytics_final")),
    }


def get_hadoop_config() -> dict:
    return {
        "webhdfs_url": os.getenv("HADOOP_WEBHDFS_URL", "http://localhost:9870").rstrip("/"),
        "container": os.getenv("HADOOP_CONTAINER", "smartcity-namenode"),
        "hdfs_raw_dir": "/smartcity/raw",
        "hdfs_output_dir": "/smartcity/output",
        "local_results_dir": _resolve_dir("HADOOP_RESULTS_DIR", "hadoop/resultados"),
    }


def get_spark_config() -> dict:
    return {
        "results_dir": _resolve_dir("SPARK_RESULTS_DIR", "spark/resultados"),
    }


METER_METADATA = {
    0: {"categoria": "Electricidad", "unidad": "kWh"},
    1: {"categoria": "Agua fría", "unidad": "ton-hours"},
    2: {"categoria": "Vapor", "unidad": "lb"},
    3: {"categoria": "Agua caliente", "unidad": "kBtu"},
}