from __future__ import annotations

import os
from pathlib import Path
from dotenv import load_dotenv

# Busca .env en dashboard/.env y, si no existe, en la raíz del repositorio
_DASHBOARD_DIR = Path(__file__).resolve().parent.parent
_REPO_ROOT = _DASHBOARD_DIR.parent

for _env_path in (_DASHBOARD_DIR / ".env", _REPO_ROOT / ".env"):
    if _env_path.exists():
        load_dotenv(dotenv_path=_env_path, override=False)
        break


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


METER_METADATA = {
    0: {"categoria": "Electricidad", "unidad": "kWh"},
    1: {"categoria": "Agua fría", "unidad": "ton-hours"},
    2: {"categoria": "Vapor", "unidad": "lb"},
    3: {"categoria": "Agua caliente", "unidad": "kBtu"},
}