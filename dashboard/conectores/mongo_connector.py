from __future__ import annotations

import time
from datetime import date, datetime
from typing import Any

import pandas as pd
from pymongo import DESCENDING, MongoClient

from .config import METER_METADATA, get_mongo_config

_CLIENT: MongoClient | None = None


def _to_datetime(value: Any, end_of_day: bool = False) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        if end_of_day:
            return datetime(value.year, value.month, value.day, 23, 59, 59)
        return datetime(value.year, value.month, value.day, 0, 0, 0)
    return pd.to_datetime(value, utc=True).tz_localize(None).to_pydatetime()


def get_mongo_client() -> MongoClient:
    global _CLIENT
    if _CLIENT is None:
        cfg = get_mongo_config()
        _CLIENT = MongoClient(cfg["uri"], serverSelectionTimeoutMS=5000)
    return _CLIENT


def get_mongo_db():
    cfg = get_mongo_config()
    return get_mongo_client()[cfg["db_name"]]


def check_mongo_connection() -> dict:
    cfg = get_mongo_config()
    t0 = time.perf_counter()
    try:
        client = get_mongo_client()
        client.admin.command("ping")
        db = client[cfg["db_name"]]
        lecturas = db["sensor_readings"].estimated_document_count()
        alertas = db["alerts"].estimated_document_count()
        ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "ok": True,
            "motor": "MongoDB",
            "database": cfg["db_name"],
            "latencia_ms": ms,
            "detalle": f"Conectado ({lecturas:,} lecturas, {alertas:,} alertas)",
        }
    except Exception as exc:
        ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "ok": False,
            "motor": "MongoDB",
            "database": cfg["db_name"],
            "latencia_ms": ms,
            "detalle": str(exc),
        }


def get_ubicaciones_mongo(site_id: int | None = None) -> pd.DataFrame:
    """Devuelve resumen de zonas/sitios agregado desde sensor_catalog."""
    db = get_mongo_db()
    pipeline: list[dict] = []
    if site_id is not None:
        pipeline.append({"$match": {"site_id": int(site_id)}})
    pipeline.extend([
        {
            "$group": {
                "_id": "$site_id",
                "edificios": {"$addToSet": "$building_id"},
                "total_sensores": {"$sum": 1},
            }
        },
        {
            "$project": {
                "_id": 0,
                "site_id": "$_id",
                "total_edificios": {"$size": "$edificios"},
                "total_sensores": 1,
            }
        },
        {"$sort": {"site_id": 1}},
    ])

    rows = list(db["sensor_catalog"].aggregate(pipeline))
    cols = [
        "site_id", "nombre_zona", "distrito",
        "latitud", "longitud", "total_edificios", "total_sensores",
    ]
    if not rows:
        return pd.DataFrame(columns=cols)

    df = pd.DataFrame(rows)
    df["site_id"] = df["site_id"].astype("int64")
    df["nombre_zona"] = df["site_id"].map(lambda s: f"Sitio {s}")
    df["distrito"] = None
    df["latitud"] = pd.NA
    df["longitud"] = pd.NA
    df["total_edificios"] = df["total_edificios"].astype("int64")
    df["total_sensores"] = df["total_sensores"].astype("int64")
    return df[cols]


def get_sensores_mongo(
    site_id: int | None = None,
    building_id: int | None = None,
    meter_type: int | None = None,
    primary_use: str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    """Devuelve catálogo de sensores desde sensor_catalog."""
    db = get_mongo_db()
    filtro: dict[str, Any] = {}
    if site_id is not None:
        filtro["site_id"] = int(site_id)
    if building_id is not None:
        filtro["building_id"] = int(building_id)
    if meter_type is not None:
        filtro["meter"] = int(meter_type)
    if primary_use:
        filtro["primary_use"] = primary_use

    cursor = db["sensor_catalog"].find(filtro, {"_id": 0}).sort("sensor_id", 1)
    if limit is not None:
        cursor = cursor.limit(int(limit))

    rows = list(cursor)
    cols = [
        "sensor_id", "building_id", "site_id", "nombre_zona",
        "meter_type", "categoria", "unidad", "primary_use", "square_feet",
    ]
    if not rows:
        return pd.DataFrame(columns=cols)

    df = pd.DataFrame(rows)
    df = df.rename(columns={"meter": "meter_type"})
    df["building_id"] = df["building_id"].astype("int64")
    df["site_id"] = df["site_id"].astype("int64")
    df["nombre_zona"] = df["site_id"].map(lambda s: f"Sitio {s}")
    df["meter_type"] = df["meter_type"].astype("int64")
    df["categoria"] = df["meter_type"].map(lambda m: METER_METADATA.get(int(m), {}).get("categoria", ""))
    if "unidad" not in df.columns:
        df["unidad"] = df["meter_type"].map(lambda m: METER_METADATA.get(int(m), {}).get("unidad", ""))
    df["square_feet"] = pd.to_numeric(df.get("square_feet"), errors="coerce")
    return df[cols]


def get_mediciones_mongo(
    sensor_id: str | None = None,
    building_id: int | None = None,
    site_id: int | None = None,
    meter_type: int | None = None,
    primary_use: str | None = None,
    desde: Any = None,
    hasta: Any = None,
    limit: int = 5000,
) -> pd.DataFrame:
    """Devuelve mediciones desde sensor_readings con las mismas columnas que PostgreSQL."""
    db = get_mongo_db()
    filtro: dict[str, Any] = {}

    if sensor_id:
        filtro["sensor_id"] = sensor_id
    if building_id is not None:
        filtro["edificio.building_id"] = int(building_id)
    if site_id is not None:
        filtro["edificio.site_id"] = int(site_id)
    if meter_type is not None:
        filtro["medicion.tipo"] = int(meter_type)
    if primary_use:
        filtro["edificio.primary_use"] = primary_use

    dt_desde = _to_datetime(desde, end_of_day=False)
    dt_hasta = _to_datetime(hasta, end_of_day=True)
    if dt_desde is not None or dt_hasta is not None:
        rango: dict[str, Any] = {}
        if dt_desde is not None:
            rango["$gte"] = dt_desde
        if dt_hasta is not None:
            rango["$lte"] = dt_hasta
        filtro["timestamp"] = rango

    projection = {
        "_id": 0,
        "timestamp": 1,
        "sensor_id": 1,
        "edificio.building_id": 1,
        "edificio.site_id": 1,
        "edificio.primary_use": 1,
        "medicion.tipo": 1,
        "medicion.valor": 1,
        "medicion.unidad": 1,
        "clima.temperatura_aire": 1,
        "clima.velocidad_viento": 1,
        "clima.precipitacion_1h": 1,
    }

    docs = list(
        db["sensor_readings"]
        .find(filtro, projection)
        .sort("timestamp", DESCENDING)
        .limit(int(limit))
    )

    cols = [
        "timestamp", "sensor_id", "building_id", "site_id", "meter_type",
        "unidad", "primary_use", "valor",
        "temperatura_aire", "velocidad_viento", "precipitacion_1h",
    ]
    if not docs:
        return pd.DataFrame(columns=cols)

    flat = []
    for d in docs:
        ed = d.get("edificio") or {}
        med = d.get("medicion") or {}
        cl = d.get("clima") or {}
        flat.append({
            "timestamp": d.get("timestamp"),
            "sensor_id": d.get("sensor_id"),
            "building_id": ed.get("building_id"),
            "site_id": ed.get("site_id"),
            "meter_type": med.get("tipo"),
            "unidad": med.get("unidad"),
            "primary_use": ed.get("primary_use"),
            "valor": med.get("valor"),
            "temperatura_aire": cl.get("temperatura_aire"),
            "velocidad_viento": cl.get("velocidad_viento"),
            "precipitacion_1h": cl.get("precipitacion_1h"),
        })

    df = pd.DataFrame(flat, columns=cols)
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["building_id"] = pd.to_numeric(df["building_id"], errors="coerce").astype("int64")
    df["site_id"] = pd.to_numeric(df["site_id"], errors="coerce").astype("int64")
    df["meter_type"] = pd.to_numeric(df["meter_type"], errors="coerce").astype("int64")
    for num_col in ("valor", "temperatura_aire", "velocidad_viento", "precipitacion_1h"):
        df[num_col] = pd.to_numeric(df[num_col], errors="coerce").astype("float64")
    return df


def get_alertas_mongo(
    severity: str | None = None,
    status: str | None = "OPEN",
    site_id: int | None = None,
    building_id: int | None = None,
    sensor_id: str | None = None,
    meter_type: int | None = None,
    desde: Any = None,
    hasta: Any = None,
    limit: int = 1000,
) -> pd.DataFrame:
    """Devuelve alertas desde la colección alerts de MongoDB."""
    db = get_mongo_db()
    filtro: dict[str, Any] = {}

    if severity:
        filtro["severity"] = severity.upper()
    if status:
        filtro["status"] = status.upper()
    if site_id is not None:
        filtro["site_id"] = int(site_id)
    if building_id is not None:
        filtro["building_id"] = int(building_id)
    if sensor_id:
        filtro["sensor_id"] = sensor_id
    if meter_type is not None:
        filtro["metadata.meter_type"] = int(meter_type)

    dt_desde = _to_datetime(desde, end_of_day=False)
    dt_hasta = _to_datetime(hasta, end_of_day=True)
    if dt_desde is not None or dt_hasta is not None:
        rango: dict[str, Any] = {}
        if dt_desde is not None:
            rango["$gte"] = dt_desde
        if dt_hasta is not None:
            rango["$lte"] = dt_hasta
        filtro["timestamp"] = rango

    docs = list(
        db["alerts"]
        .find(filtro)
        .sort("timestamp", DESCENDING)
        .limit(int(limit))
    )

    cols = [
        "alert_id", "timestamp", "sensor_id", "building_id", "site_id",
        "alert_type", "severity", "status", "meter_type",
        "valor", "umbral", "unidad", "message",
    ]
    if not docs:
        return pd.DataFrame(columns=cols)

    flat = []
    for d in docs:
        meta = d.get("metadata") or {}
        flat.append({
            "alert_id": str(d.get("_id")),
            "timestamp": d.get("timestamp"),
            "sensor_id": d.get("sensor_id"),
            "building_id": d.get("building_id"),
            "site_id": d.get("site_id"),
            "alert_type": d.get("alert_type"),
            "severity": d.get("severity"),
            "status": d.get("status"),
            "meter_type": meta.get("meter_type"),
            "valor": meta.get("measured_value"),
            "umbral": meta.get("threshold"),
            "unidad": meta.get("unit"),
            "message": d.get("message"),
        })

    df = pd.DataFrame(flat, columns=cols)
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["building_id"] = pd.to_numeric(df["building_id"], errors="coerce").astype("int64")
    df["site_id"] = pd.to_numeric(df["site_id"], errors="coerce").astype("int64")
    df["meter_type"] = pd.to_numeric(df["meter_type"], errors="coerce").astype("Int64")
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce")
    df["umbral"] = pd.to_numeric(df["umbral"], errors="coerce")
    return df


def get_resumen_alertas_por_zona_mongo(status_excluido: str = "RESOLVED") -> pd.DataFrame:
    """Devuelve alertas activas por site_id desglosadas en críticas y altas."""
    db = get_mongo_db()
    pipeline = [
        {"$match": {"status": {"$ne": status_excluido.upper()}}},
        {
            "$group": {
                "_id": "$site_id",
                "total_activas": {"$sum": 1},
                "criticas": {"$sum": {"$cond": [{"$eq": ["$severity", "CRITICAL"]}, 1, 0]}},
                "altas": {"$sum": {"$cond": [{"$eq": ["$severity", "HIGH"]}, 1, 0]}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "site_id": "$_id",
                "total_activas": 1,
                "criticas": 1,
                "altas": 1,
            }
        },
        {"$sort": {"total_activas": -1}},
    ]
    rows = list(db["alerts"].aggregate(pipeline))
    if not rows:
        return pd.DataFrame(columns=["site_id", "nombre_zona", "total_activas", "criticas", "altas"])

    df = pd.DataFrame(rows)
    df["site_id"] = df["site_id"].astype("int64")
    df["nombre_zona"] = df["site_id"].map(lambda s: f"Sitio {s}")
    return df[["site_id", "nombre_zona", "total_activas", "criticas", "altas"]]