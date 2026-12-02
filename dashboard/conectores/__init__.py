from __future__ import annotations

from typing import Literal

from .hadoop_connector import (
    check_hadoop_connection,
    get_hadoop_q1_mediciones_sensor,
    get_hadoop_q2_sensor_mas_datos,
    get_hadoop_q3_temperatura_promedio,
    get_hadoop_q4_eventos_por_zona,
    get_hadoop_q5_comportamiento_periodo,
    get_hdfs_files,
)
from .mongo_connector import (
    check_mongo_connection,
    get_alertas_mongo,
    get_mediciones_mongo,
    get_mongo_db,
    get_resumen_alertas_por_zona_mongo,
    get_sensores_mongo,
    get_ubicaciones_mongo,
)
from .postgres_connector import (
    check_pg_connection,
    get_edificios_pg,
    get_mediciones_pg,
    get_resumen_sensores_zona_pg,
    get_sensores_pg,
    get_ubicaciones_pg,
    run_pg_query,
)
from .spark_connector import (
    check_spark_connection,
    list_spark_datasets,
    load_spark_dataset,
)

Motor = Literal["postgres", "mongo"]


def check_connections() -> list[dict]:
    """Verifica el estado y latencia de los 4 motores del proyecto."""
    return [
        check_pg_connection(),
        check_mongo_connection(),
        check_hadoop_connection(),
        check_spark_connection(),
    ]


def get_ubicaciones(motor: Motor = "postgres", **kwargs):
    if motor == "mongo":
        return get_ubicaciones_mongo(**kwargs)
    return get_ubicaciones_pg(**kwargs)


def get_edificios(**kwargs):
    return get_edificios_pg(**kwargs)


def get_sensores(motor: Motor = "postgres", **kwargs):
    if motor == "mongo":
        return get_sensores_mongo(**kwargs)
    return get_sensores_pg(**kwargs)


def get_mediciones(motor: Motor = "mongo", **kwargs):
    if motor == "postgres":
        return get_mediciones_pg(**kwargs)
    kwargs.pop("incluir_clima", None)
    return get_mediciones_mongo(**kwargs)


def get_alertas(**kwargs):
    return get_alertas_mongo(**kwargs)


def get_resumen_alertas_por_zona(**kwargs):
    return get_resumen_alertas_por_zona_mongo(**kwargs)


__all__ = [
    "check_connections",
    "check_pg_connection",
    "check_mongo_connection",
    "check_hadoop_connection",
    "check_spark_connection",
    "get_ubicaciones",
    "get_edificios",
    "get_sensores",
    "get_mediciones",
    "get_alertas",
    "get_resumen_alertas_por_zona",
    "get_resumen_sensores_zona_pg",
    "get_ubicaciones_pg",
    "get_sensores_pg",
    "get_mediciones_pg",
    "get_ubicaciones_mongo",
    "get_sensores_mongo",
    "get_mediciones_mongo",
    "get_alertas_mongo",
    "get_hdfs_files",
    "get_hadoop_q1_mediciones_sensor",
    "get_hadoop_q2_sensor_mas_datos",
    "get_hadoop_q3_temperatura_promedio",
    "get_hadoop_q4_eventos_por_zona",
    "get_hadoop_q5_comportamiento_periodo",
    "list_spark_datasets",
    "load_spark_dataset",
    "run_pg_query",
    "get_mongo_db",
]