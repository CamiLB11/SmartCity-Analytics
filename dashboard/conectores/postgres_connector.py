from __future__ import annotations

import time
from datetime import date, datetime
from typing import Any, Sequence

import pandas as pd
import psycopg2

from .config import METER_METADATA, get_pg_config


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


def get_pg_connection():
    cfg = get_pg_config()
    schema = cfg["schema"]
    return psycopg2.connect(
        host=cfg["host"],
        port=cfg["port"],
        dbname=cfg["dbname"],
        user=cfg["user"],
        password=cfg["password"],
        options=f"-c search_path={schema},public",
        connect_timeout=5,
    )


def run_pg_query(sql: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
    """Ejecuta una consulta SQL parametrizada y devuelve un DataFrame de pandas."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            if cur.description is None:
                return pd.DataFrame()
            columns = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
        return pd.DataFrame(rows, columns=columns)
    finally:
        conn.close()


def check_pg_connection() -> dict:
    cfg = get_pg_config()
    t0 = time.perf_counter()
    try:
        df = run_pg_query("SELECT COUNT(*) AS sensores FROM sensor;")
        ms = round((time.perf_counter() - t0) * 1000, 2)
        total = int(df.iloc[0]["sensores"]) if not df.empty else 0
        return {
            "ok": True,
            "motor": "PostgreSQL",
            "database": f"{cfg['dbname']} ({cfg['schema']})",
            "latencia_ms": ms,
            "detalle": f"Conectado ({total} sensores registrados)",
        }
    except Exception as exc:
        ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "ok": False,
            "motor": "PostgreSQL",
            "database": cfg["dbname"],
            "latencia_ms": ms,
            "detalle": str(exc),
        }


def get_ubicaciones_pg(site_id: int | None = None) -> pd.DataFrame:
    """Devuelve zonas/ubicaciones con conteos de edificios, sensores y coordenadas."""
    clauses = []
    params: list[Any] = []
    if site_id is not None:
        clauses.append("u.id_ubicacion = %s")
        params.append(int(site_id))

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"""
        SELECT
            u.id_ubicacion AS site_id,
            u.nombre_zona,
            u.distrito,
            u.coordenadas[0] AS latitud,
            u.coordenadas[1] AS longitud,
            COUNT(DISTINCT e.building_id) AS total_edificios,
            COUNT(DISTINCT s.id_sensor) AS total_sensores
        FROM ubicacion u
        LEFT JOIN edificio e ON e.id_ubicacion = u.id_ubicacion
        LEFT JOIN sensor s ON s.building_id = e.building_id
        {where_sql}
        GROUP BY u.id_ubicacion, u.nombre_zona, u.distrito, u.coordenadas[0], u.coordenadas[1]
        ORDER BY u.id_ubicacion;
    """
    df = run_pg_query(sql, params)
    if df.empty:
        return pd.DataFrame(
            columns=[
                "site_id", "nombre_zona", "distrito",
                "latitud", "longitud", "total_edificios", "total_sensores",
            ]
        )

    df["site_id"] = df["site_id"].astype("int64")
    df["latitud"] = pd.to_numeric(df["latitud"], errors="coerce")
    df["longitud"] = pd.to_numeric(df["longitud"], errors="coerce")
    df["total_edificios"] = df["total_edificios"].astype("int64")
    df["total_sensores"] = df["total_sensores"].astype("int64")
    return df


def get_edificios_pg(
    site_id: int | None = None,
    primary_use: str | None = None,
) -> pd.DataFrame:
    """Devuelve catálogo de edificios con su zona, uso principal y dimensiones."""
    clauses = []
    params: list[Any] = []
    if site_id is not None:
        clauses.append("e.id_ubicacion = %s")
        params.append(int(site_id))
    if primary_use:
        clauses.append("tu.nombre_uso = %s")
        params.append(primary_use)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"""
        SELECT
            e.building_id,
            e.id_ubicacion AS site_id,
            u.nombre_zona,
            tu.nombre_uso AS primary_use,
            e.square_feet,
            e.year_built,
            e.floor_count
        FROM edificio e
        JOIN ubicacion u ON u.id_ubicacion = e.id_ubicacion
        JOIN tipo_uso_edificio tu ON tu.id_uso = e.id_uso
        {where_sql}
        ORDER BY e.building_id;
    """
    df = run_pg_query(sql, params)
    if df.empty:
        return pd.DataFrame(
            columns=[
                "building_id", "site_id", "nombre_zona", "primary_use",
                "square_feet", "year_built", "floor_count",
            ]
        )

    df["building_id"] = df["building_id"].astype("int64")
    df["site_id"] = df["site_id"].astype("int64")
    df["square_feet"] = pd.to_numeric(df["square_feet"], errors="coerce")
    df["year_built"] = pd.to_numeric(df["year_built"], errors="coerce").astype("Int64")
    df["floor_count"] = pd.to_numeric(df["floor_count"], errors="coerce").astype("Int64")
    return df


def get_sensores_pg(
    site_id: int | None = None,
    building_id: int | None = None,
    meter_type: int | None = None,
    estado: str | None = None,
    primary_use: str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    """Devuelve los sensores registrados en PostgreSQL con metadatos del edificio y zona."""
    clauses = []
    params: list[Any] = []

    if site_id is not None:
        clauses.append("u.id_ubicacion = %s")
        params.append(int(site_id))
    if building_id is not None:
        clauses.append("e.building_id = %s")
        params.append(int(building_id))
    if meter_type is not None:
        clauses.append("c.codigo_meter = %s")
        params.append(int(meter_type))
    if estado:
        clauses.append("s.estado = %s")
        params.append(estado.upper())
    if primary_use:
        clauses.append("tu.nombre_uso = %s")
        params.append(primary_use)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    limit_sql = ""
    if limit is not None:
        limit_sql = "LIMIT %s"
        params.append(int(limit))

    sql = f"""
        SELECT
            s.id_sensor,
            s.nombre AS sensor_id,
            e.building_id,
            u.id_ubicacion AS site_id,
            u.nombre_zona,
            c.codigo_meter AS meter_type,
            c.nombre_categoria AS categoria,
            tu.nombre_uso AS primary_use,
            e.square_feet,
            s.estado,
            s.fecha_instalacion,
            o.nombre AS organismo
        FROM sensor s
        JOIN categoria_sensor c ON c.id_categoria = s.id_categoria
        JOIN edificio e ON e.building_id = s.building_id
        JOIN ubicacion u ON u.id_ubicacion = e.id_ubicacion
        JOIN tipo_uso_edificio tu ON tu.id_uso = e.id_uso
        LEFT JOIN organismo_responsable o ON o.id_organismo = s.id_organismo
        {where_sql}
        ORDER BY s.id_sensor
        {limit_sql};
    """
    df = run_pg_query(sql, params)
    cols = [
        "id_sensor", "sensor_id", "building_id", "site_id", "nombre_zona",
        "meter_type", "categoria", "unidad", "primary_use", "square_feet",
        "estado", "fecha_instalacion", "organismo",
    ]
    if df.empty:
        return pd.DataFrame(columns=cols)

    df["id_sensor"] = df["id_sensor"].astype("int64")
    df["building_id"] = df["building_id"].astype("int64")
    df["site_id"] = df["site_id"].astype("int64")
    df["meter_type"] = df["meter_type"].astype("int64")
    df["unidad"] = df["meter_type"].map(lambda m: METER_METADATA.get(int(m), {}).get("unidad", ""))
    df["square_feet"] = pd.to_numeric(df["square_feet"], errors="coerce")
    df["fecha_instalacion"] = pd.to_datetime(df["fecha_instalacion"], errors="coerce")
    return df[cols]


def get_mediciones_pg(
    sensor_id: str | None = None,
    building_id: int | None = None,
    site_id: int | None = None,
    meter_type: int | None = None,
    primary_use: str | None = None,
    desde: Any = None,
    hasta: Any = None,
    incluir_clima: bool = True,
    limit: int = 5000,
) -> pd.DataFrame:
    """Devuelve mediciones desde PostgreSQL con columnas estandarizadas (y clima opcional)."""
    clauses = []
    params: list[Any] = []

    if sensor_id:
        clauses.append("s.nombre = %s")
        params.append(sensor_id)
    if building_id is not None:
        clauses.append("e.building_id = %s")
        params.append(int(building_id))
    if site_id is not None:
        clauses.append("e.id_ubicacion = %s")
        params.append(int(site_id))
    if meter_type is not None:
        clauses.append("c.codigo_meter = %s")
        params.append(int(meter_type))
    if primary_use:
        clauses.append("tu.nombre_uso = %s")
        params.append(primary_use)

    dt_desde = _to_datetime(desde, end_of_day=False)
    dt_hasta = _to_datetime(hasta, end_of_day=True)
    if dt_desde is not None:
        clauses.append("l.fecha_hora >= %s")
        params.append(dt_desde)
    if dt_hasta is not None:
        clauses.append("l.fecha_hora <= %s")
        params.append(dt_hasta)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(int(limit))

    clima_select = (
        """
            oc.air_temperature AS temperatura_aire,
            oc.wind_speed AS velocidad_viento,
            oc.precip_depth_1_hr AS precipitacion_1h
        """
        if incluir_clima
        else """
            NULL::NUMERIC AS temperatura_aire,
            NULL::NUMERIC AS velocidad_viento,
            NULL::NUMERIC AS precipitacion_1h
        """
    )
    clima_join = (
        """
        LEFT JOIN observacion_climatica oc
            ON oc.id_ubicacion = e.id_ubicacion
           AND oc.fecha_hora = l.fecha_hora
        """
        if incluir_clima
        else ""
    )

    sql = f"""
        SELECT
            l.fecha_hora AS timestamp,
            s.nombre AS sensor_id,
            e.building_id,
            e.id_ubicacion AS site_id,
            c.codigo_meter AS meter_type,
            tu.nombre_uso AS primary_use,
            l.valor,
            {clima_select}
        FROM lectura_sensor l
        JOIN sensor s ON s.id_sensor = l.id_sensor
        JOIN categoria_sensor c ON c.id_categoria = s.id_categoria
        JOIN edificio e ON e.building_id = s.building_id
        JOIN tipo_uso_edificio tu ON tu.id_uso = e.id_uso
        {clima_join}
        {where_sql}
        ORDER BY l.fecha_hora DESC
        LIMIT %s;
    """
    df = run_pg_query(sql, params)
    cols = [
        "timestamp", "sensor_id", "building_id", "site_id", "meter_type",
        "unidad", "primary_use", "valor",
        "temperatura_aire", "velocidad_viento", "precipitacion_1h",
    ]
    if df.empty:
        return pd.DataFrame(columns=cols)

    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["building_id"] = df["building_id"].astype("int64")
    df["site_id"] = df["site_id"].astype("int64")
    df["meter_type"] = df["meter_type"].astype("int64")
    df["unidad"] = df["meter_type"].map(lambda m: METER_METADATA.get(int(m), {}).get("unidad", ""))
    for num_col in ("valor", "temperatura_aire", "velocidad_viento", "precipitacion_1h"):
        df[num_col] = pd.to_numeric(df[num_col], errors="coerce")
    return df[cols]


def get_resumen_sensores_zona_pg() -> pd.DataFrame:
    """Consulta la vista vw_resumen_sensores_zona de PostgreSQL."""
    sql = """
        SELECT
            id_ubicacion AS site_id,
            nombre_zona,
            nombre_categoria AS categoria,
            cantidad_sensores,
            sensores_activos,
            sensores_inactivos
        FROM vw_resumen_sensores_zona
        ORDER BY cantidad_sensores DESC;
    """
    return run_pg_query(sql)