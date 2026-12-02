from __future__ import annotations

import time
from typing import Any

import pandas as pd
from pymongo import DESCENDING

from .hadoop_connector import (
    get_hadoop_q1_mediciones_sensor,
    get_hadoop_q2_sensor_mas_datos,
    get_hadoop_q3_temperatura_promedio,
    get_hadoop_q4_eventos_por_zona,
    get_hadoop_q5_comportamiento_periodo,
)
from .mongo_connector import (
    _to_datetime,
    get_alertas_mongo,
    get_mediciones_mongo,
    get_mongo_db,
    get_resumen_alertas_por_zona_mongo,
)
from .postgres_connector import run_pg_query
from .spark_connector import load_spark_dataset


# ---------------------------------------------------------------------------
# PostgreSQL: las 10 consultas obligatorias (postgresql/Consultas_PostgreSQL.sql)
# ---------------------------------------------------------------------------
PG_QUERIES: dict[str, dict[str, Any]] = {
    "PG-Q1: Sensores por tipo": {
        "sql": """
SELECT c.nombre_categoria, COUNT(s.id_sensor) AS cantidad_sensores
FROM sensor s
JOIN categoria_sensor c ON s.id_categoria = c.id_categoria
GROUP BY c.nombre_categoria
ORDER BY cantidad_sensores DESC;
""".strip(),
        "chart": ("bar", "nombre_categoria", "cantidad_sensores"),
    },
    "PG-Q2: Sensores por ubicación": {
        "sql": """
SELECT u.nombre_zona, COUNT(s.id_sensor) AS total_sensores
FROM sensor s
JOIN edificio e ON s.building_id = e.building_id
JOIN ubicacion u ON e.id_ubicacion = u.id_ubicacion
GROUP BY u.nombre_zona
ORDER BY total_sensores DESC;
""".strip(),
        "chart": ("bar", "nombre_zona", "total_sensores"),
    },
    "PG-Q3: Cantidad de sensores activos e inactivos": {
        "sql": """
SELECT estado, COUNT(id_sensor) AS total
FROM sensor
GROUP BY estado;
""".strip(),
        "chart": ("bar", "estado", "total"),
    },
    "PG-Q4: Sensores por organismo responsable (LEFT JOIN)": {
        "sql": """
SELECT o.nombre AS organismo, COUNT(s.id_sensor) AS total_sensores
FROM organismo_responsable o
LEFT JOIN sensor s ON o.id_organismo = s.id_organismo
GROUP BY o.nombre;
""".strip(),
        "chart": ("bar", "organismo", "total_sensores"),
    },
    "PG-Q5: Top ubicaciones con más sensores (CTE + RANK)": {
        "sql": """
WITH ConteoSensores AS (
    SELECT
        u.nombre_zona,
        COUNT(s.id_sensor) AS total,
        RANK() OVER (ORDER BY COUNT(s.id_sensor) DESC) AS ranking
    FROM sensor s
    JOIN edificio e ON s.building_id = e.building_id
    JOIN ubicacion u ON e.id_ubicacion = u.id_ubicacion
    GROUP BY u.nombre_zona
)
SELECT nombre_zona, total, ranking
FROM ConteoSensores
WHERE ranking <= %s;
""".strip(),
        "params": ["top_n"],
        "chart": ("bar", "nombre_zona", "total"),
    },
    "PG-Q6: Sensores instalados por año": {
        "sql": """
SELECT EXTRACT(YEAR FROM fecha_instalacion)::INT AS anio_instalacion,
       COUNT(id_sensor) AS cantidad
FROM sensor
GROUP BY anio_instalacion
ORDER BY anio_instalacion;
""".strip(),
        "chart": ("bar", "anio_instalacion", "cantidad"),
    },
    "PG-Q7: Sensores sin actividad registrada (LEFT JOIN)": {
        "sql": """
SELECT s.id_sensor, s.nombre, s.estado
FROM sensor s
LEFT JOIN lectura_sensor l ON s.id_sensor = l.id_sensor
WHERE l.id_sensor IS NULL;
""".strip(),
        "chart": None,
    },
    "PG-Q8: Ranking de zonas monitoreadas (DENSE_RANK)": {
        "sql": """
SELECT
    u.nombre_zona,
    COUNT(DISTINCT e.building_id) AS edificios_monitoreados,
    DENSE_RANK() OVER (ORDER BY COUNT(DISTINCT e.building_id) DESC) AS posicion_ranking
FROM ubicacion u
JOIN edificio e ON u.id_ubicacion = e.id_ubicacion
GROUP BY u.nombre_zona
ORDER BY posicion_ranking, u.nombre_zona;
""".strip(),
        "chart": ("bar", "nombre_zona", "edificios_monitoreados"),
    },
    "PG-Q9: Resumen de sensores por zona (vista vw_resumen_sensores_zona)": {
        "sql": """
SELECT nombre_zona, nombre_categoria, cantidad_sensores,
       sensores_activos, sensores_inactivos
FROM vw_resumen_sensores_zona
WHERE sensores_activos > 0
ORDER BY cantidad_sensores DESC;
""".strip(),
        "chart": ("bar", "nombre_zona", "cantidad_sensores"),
    },
    "PG-Q10: Estadísticas de sensor por período (función almacenada)": {
        "sql": """
SELECT *
FROM fn_estadisticas_sensor_periodo(%s::BIGINT, %s::TIMESTAMP, %s::TIMESTAMP);
""".strip(),
        "params": ["id_sensor", "desde", "hasta"],
        "chart": None,
    },
}


def execute_pg_mandatory(query_name: str, params: dict[str, Any] | None = None) -> dict:
    params = params or {}
    meta = PG_QUERIES[query_name]
    sql = meta["sql"]
    sql_params: list[Any] = []

    if "PG-Q5" in query_name:
        sql_params = [int(params.get("top_n", 5))]
    elif "PG-Q10" in query_name:
        sql_params = [
            int(params.get("id_sensor", 1)),
            str(params.get("desde", "2016-01-01 00:00:00")),
            str(params.get("hasta", "2016-12-31 23:59:59")),
        ]

    t0 = time.perf_counter()
    df = run_pg_query(sql, sql_params)
    ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "df": df,
        "latencia_ms": ms,
        "codigo": sql,
        "fuente": "PostgreSQL (esquema smartcity)",
        "chart": meta.get("chart"),
    }


# ---------------------------------------------------------------------------
# MongoDB: las 10 consultas obligatorias (mongodb/consultas_mongo.js)
# ---------------------------------------------------------------------------
MONGO_QUERY_NAMES = [
    "MONGO-Q1: Últimas lecturas de un sensor",
    "MONGO-Q2: Lecturas en un rango de fechas",
    "MONGO-Q3: Máximos y mínimos por sitio y tipo de medidor",
    "MONGO-Q4: Alertas por severidad y estado",
    "MONGO-Q5: Alertas activas por zona (críticas y altas)",
    "MONGO-Q6: Promedio de consumo por zona",
    "MONGO-Q7: Promedio, máximo y total por tipo de medidor",
    "MONGO-Q8: Cantidad de eventos por tipo y severidad",
    "MONGO-Q9: Top edificios por uso con mayor temperatura promedio",
    "MONGO-Q10: Lecturas altas en edificios grandes",
]


def execute_mongo_mandatory(query_name: str, params: dict[str, Any] | None = None) -> dict:
    params = params or {}
    db = get_mongo_db()
    t0 = time.perf_counter()
    chart = None
    codigo = ""

    if query_name.startswith("MONGO-Q1"):
        sensor = params.get("sensor_id") or "MTR-B46-T0"
        limit = int(params.get("limit", 10))
        df = get_mediciones_mongo(sensor_id=sensor, limit=limit)
        codigo = f"db.sensor_readings.find({{ sensor_id: '{sensor}' }}).sort({{ timestamp: -1 }}).limit({limit})"
        chart = ("line", "timestamp", "valor")

    elif query_name.startswith("MONGO-Q2"):
        desde = params.get("desde", "2016-01-01")
        hasta = params.get("hasta", "2016-01-05")
        tipo = params.get("meter_type")
        site = params.get("site_id")
        limit = int(params.get("limit", 20))
        df = get_mediciones_mongo(
            desde=desde, hasta=hasta, meter_type=tipo, site_id=site, limit=limit
        )
        codigo = (
            f"db.sensor_readings.find({{ timestamp: {{ $gte: '{desde}', $lte: '{hasta}' }}"
            f"{f', \"medicion.tipo\": {tipo}' if tipo is not None else ''}"
            f"{f', \"edificio.site_id\": {site}' if site is not None else ''} }}).limit({limit})"
        )
        chart = ("line", "timestamp", "valor")

    elif query_name.startswith("MONGO-Q3"):
        tipo = params.get("meter_type")
        limit = int(params.get("limit", 30))
        pipeline: list[dict] = []
        if tipo is not None:
            pipeline.append({"$match": {"medicion.tipo": int(tipo)}})
        pipeline.extend([
            {
                "$group": {
                    "_id": {"site_id": "$edificio.site_id", "tipo": "$medicion.tipo"},
                    "unidad": {"$first": "$medicion.unidad"},
                    "lecturas": {"$sum": 1},
                    "lecturaMinima": {"$min": "$medicion.valor"},
                    "lecturaMaxima": {"$max": "$medicion.valor"},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "site_id": "$_id.site_id",
                    "tipo_medidor": "$_id.tipo",
                    "unidad": 1,
                    "lecturas": 1,
                    "lecturaMinima": {"$round": ["$lecturaMinima", 2]},
                    "lecturaMaxima": {"$round": ["$lecturaMaxima", 2]},
                }
            },
            {"$sort": {"site_id": 1, "tipo_medidor": 1}},
            {"$limit": limit},
        ])
        df = pd.DataFrame(list(db["sensor_readings"].aggregate(pipeline)))
        codigo = f"db.sensor_readings.aggregate({pipeline})"
        chart = ("bar", "site_id", "lecturaMaxima")

    elif query_name.startswith("MONGO-Q4"):
        sev = params.get("severity") or "CRITICAL"
        status = params.get("status") or "OPEN"
        site = params.get("site_id")
        tipo = params.get("meter_type")
        limit = int(params.get("limit", 20))
        df = get_alertas_mongo(
            severity=sev, status=status, site_id=site, meter_type=tipo, limit=limit
        )
        codigo = f"db.alerts.find({{ severity: '{sev}', status: '{status}' }}).sort({{ timestamp: -1 }}).limit({limit})"
        chart = ("bar", "sensor_id", "valor")

    elif query_name.startswith("MONGO-Q5"):
        df = get_resumen_alertas_por_zona_mongo()
        codigo = "db.alerts.aggregate([{ $match: { status: { $ne: 'RESOLVED' } } }, { $group: { _id: '$site_id', total_activas: { $sum: 1 }, criticas: ..., altas: ... } }])"
        chart = ("bar", "nombre_zona", "total_activas")

    elif query_name.startswith("MONGO-Q6"):
        tipo = int(params.get("meter_type", 0))
        pipeline = [
            {"$match": {"medicion.tipo": tipo}},
            {
                "$group": {
                    "_id": "$edificio.site_id",
                    "unidad": {"$first": "$medicion.unidad"},
                    "lecturas": {"$sum": 1},
                    "promedio": {"$avg": "$medicion.valor"},
                    "maximo": {"$max": "$medicion.valor"},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "site_id": "$_id",
                    "unidad": 1,
                    "lecturas": 1,
                    "promedio": {"$round": ["$promedio", 2]},
                    "maximo": {"$round": ["$maximo", 2]},
                }
            },
            {"$sort": {"promedio": -1}},
        ]
        df = pd.DataFrame(list(db["sensor_readings"].aggregate(pipeline)))
        if not df.empty:
            df["nombre_zona"] = df["site_id"].map(lambda s: f"Sitio {s}")
        codigo = f"db.sensor_readings.aggregate({pipeline})"
        chart = ("bar", "nombre_zona", "promedio")

    elif query_name.startswith("MONGO-Q7"):
        pipeline = [
            {
                "$group": {
                    "_id": "$medicion.tipo",
                    "unidad": {"$first": "$medicion.unidad"},
                    "lecturas": {"$sum": 1},
                    "promedio": {"$avg": "$medicion.valor"},
                    "maximo": {"$max": "$medicion.valor"},
                    "total": {"$sum": "$medicion.valor"},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "tipo_medidor": "$_id",
                    "unidad": 1,
                    "lecturas": 1,
                    "promedio": {"$round": ["$promedio", 2]},
                    "maximo": {"$round": ["$maximo", 2]},
                    "total": {"$round": ["$total", 2]},
                }
            },
            {"$sort": {"tipo_medidor": 1}},
        ]
        df = pd.DataFrame(list(db["sensor_readings"].aggregate(pipeline)))
        codigo = f"db.sensor_readings.aggregate({pipeline})"
        chart = ("bar", "unidad", "promedio")

    elif query_name.startswith("MONGO-Q8"):
        pipeline = [
            {
                "$group": {
                    "_id": {"event_type": "$event_type", "severity": "$severity"},
                    "cantidad": {"$sum": 1},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "event_type": "$_id.event_type",
                    "severity": "$_id.severity",
                    "cantidad": 1,
                }
            },
            {"$sort": {"cantidad": -1}},
        ]
        df = pd.DataFrame(list(db["sensor_events"].aggregate(pipeline)))
        codigo = f"db.sensor_events.aggregate({pipeline})"
        chart = ("bar", "event_type", "cantidad")

    elif query_name.startswith("MONGO-Q9"):
        uso = params.get("primary_use") or None
        limit = int(params.get("limit", 10))
        match_stage: dict[str, Any] = {"clima.temperatura_aire": {"$exists": True, "$ne": None}}
        if uso:
            match_stage["edificio.primary_use"] = uso
        pipeline = [
            {"$match": match_stage},
            {
                "$group": {
                    "_id": "$edificio.building_id",
                    "site_id": {"$first": "$edificio.site_id"},
                    "primary_use": {"$first": "$edificio.primary_use"},
                    "lecturas": {"$sum": 1},
                    "temp_promedio_c": {"$avg": "$clima.temperatura_aire"},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "building_id": "$_id",
                    "site_id": 1,
                    "primary_use": 1,
                    "lecturas": 1,
                    "temp_promedio_c": {"$round": ["$temp_promedio_c", 2]},
                }
            },
            {"$sort": {"temp_promedio_c": -1}},
            {"$limit": limit},
        ]
        df = pd.DataFrame(list(db["sensor_readings"].aggregate(pipeline)))
        codigo = f"db.sensor_readings.aggregate({pipeline})"
        chart = ("bar", "building_id", "temp_promedio_c")

    else:  # MONGO-Q10
        tipo = int(params.get("meter_type", 0))
        min_area = float(params.get("min_area", 50000))
        min_valor = float(params.get("min_valor", 500))
        limit = int(params.get("limit", 15))
        filtro = {
            "medicion.tipo": tipo,
            "edificio.square_feet": {"$gte": min_area},
            "medicion.valor": {"$gte": min_valor},
        }
        docs = list(
            db["sensor_readings"]
            .find(
                filtro,
                {
                    "_id": 0,
                    "sensor_id": 1,
                    "timestamp": 1,
                    "edificio.building_id": 1,
                    "edificio.site_id": 1,
                    "edificio.square_feet": 1,
                    "medicion.valor": 1,
                    "medicion.unidad": 1,
                },
            )
            .sort("medicion.valor", DESCENDING)
            .limit(limit)
        )
        rows = [
            {
                "sensor_id": d.get("sensor_id"),
                "timestamp": d.get("timestamp"),
                "building_id": (d.get("edificio") or {}).get("building_id"),
                "site_id": (d.get("edificio") or {}).get("site_id"),
                "square_feet": (d.get("edificio") or {}).get("square_feet"),
                "valor": (d.get("medicion") or {}).get("valor"),
                "unidad": (d.get("medicion") or {}).get("unidad"),
            }
            for d in docs
        ]
        df = pd.DataFrame(rows)
        codigo = f"db.sensor_readings.find({filtro}).sort({{ 'medicion.valor': -1 }}).limit({limit})"
        chart = ("bar", "sensor_id", "valor")

    ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "df": df,
        "latencia_ms": ms,
        "codigo": codigo,
        "fuente": "MongoDB (smartcity_analytics_final)",
        "chart": chart,
    }


# ---------------------------------------------------------------------------
# Hadoop / HDFS: las 5 consultas MapReduce (hadoop/scripts/consultas_hadoop.sh)
# ---------------------------------------------------------------------------
HADOOP_QUERY_NAMES = [
    "HADOOP-Q1: Mediciones por sensor",
    "HADOOP-Q2: Sensor con mayor cantidad de datos",
    "HADOOP-Q3: Temperatura promedio histórica (global y por zona)",
    "HADOOP-Q4: Eventos de alto consumo por zona (P95/P99)",
    "HADOOP-Q5: Comportamiento mensual por tipo de medidor",
]


def execute_hadoop_mandatory(query_name: str, params: dict[str, Any] | None = None) -> dict:
    params = params or {}
    source = params.get("source", "auto")
    t0 = time.perf_counter()
    chart = None

    if query_name.startswith("HADOOP-Q1"):
        df, origen = get_hadoop_q1_mediciones_sensor(
            source=source,
            meter_type=params.get("meter_type"),
            limit=params.get("limit", 50),
        )
        codigo = "hadoop jar hadoop-streaming.jar -mapper 'python3 q1_mapper.py' -reducer 'python3 q1_reducer.py' -input /smartcity/raw -output /smartcity/output/q1_mediciones_por_sensor"
        chart = ("bar", "sensor_id", "mediciones")

    elif query_name.startswith("HADOOP-Q2"):
        df, origen = get_hadoop_q2_sensor_mas_datos(source=source)
        codigo = "hadoop jar hadoop-streaming.jar -mapper 'python3 q2_mapper.py' -reducer 'python3 q2_reducer.py' -input /smartcity/output/q1_mediciones_por_sensor -output /smartcity/output/q2_sensor_mas_datos"

    elif query_name.startswith("HADOOP-Q3"):
        df, origen = get_hadoop_q3_temperatura_promedio(
            source=source, incluir_global=bool(params.get("incluir_global", True))
        )
        codigo = "hadoop jar hadoop-streaming.jar -mapper 'python3 q3_mapper.py' -reducer 'python3 q3_reducer.py' -input /smartcity/raw -output /smartcity/output/q3_temperatura_promedio"
        chart = ("bar", "nombre_zona", "temperatura_promedio_c")

    elif query_name.startswith("HADOOP-Q4"):
        df, origen = get_hadoop_q4_eventos_por_zona(
            source=source, site_id=params.get("site_id")
        )
        codigo = "hadoop jar hadoop-streaming.jar -mapper 'python3 q4_mapper.py' -reducer 'python3 q4_reducer.py' -input /smartcity/raw -output /smartcity/output/q4_eventos_por_zona"
        chart = ("bar", "nombre_zona", "eventos_alto_consumo")

    else:  # HADOOP-Q5
        df, origen = get_hadoop_q5_comportamiento_periodo(
            source=source,
            meter_type=params.get("meter_type"),
            periodo_desde=params.get("periodo_desde"),
            periodo_hasta=params.get("periodo_hasta"),
        )
        codigo = "hadoop jar hadoop-streaming.jar -mapper 'python3 q5_mapper.py' -reducer 'python3 q5_reducer.py' -input /smartcity/raw -output /smartcity/output/q5_comportamiento_periodo"
        chart = ("line", "periodo", "promedio")

    ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "df": df,
        "latencia_ms": ms,
        "codigo": codigo,
        "fuente": origen,
        "chart": chart,
    }


# ---------------------------------------------------------------------------
# Apache Spark: lector dinámico de resultados Parquet/CSV
# ---------------------------------------------------------------------------
def execute_spark_query(dataset_name: str, limit: int | None = 500) -> dict:
    t0 = time.perf_counter()
    df, origen = load_spark_dataset(dataset_name, limit=limit)
    ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "df": df,
        "latencia_ms": ms,
        "codigo": f"spark.read.parquet('/smartcity/spark/{dataset_name}')",
        "fuente": origen,
        "chart": None,
    }