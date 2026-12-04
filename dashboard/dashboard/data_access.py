
"""Funciones de acceso a los datos del dashboard.

Centralizamos las consultas para utilizar los mismos conectores
en todas las secciones de SmartCity Analytics.
"""

from pathlib import Path

import pandas as pd
import streamlit as st

from conectores import (
    get_sensores,
    get_ubicaciones,
    get_mediciones,
    get_alertas,
)

# La carpeta principal contiene los módulos de PostgreSQL,
# MongoDB, Hadoop y Spark
RAIZ_PROYECTO = Path(__file__).resolve().parents[2]
RUTA_SPARK = RAIZ_PROYECTO / "spark" / "resultados"

# Obtiene el catálogo de sensores desde PostgreSQL
@st.cache_data(ttl=120, show_spinner=False)
def postgres_catalog():
    """Obtiene el catálogo de sensores desde PostgreSQL."""
    return get_sensores(motor="postgres")

# Consulta las ubicaciones registradas en PostgreSQL
@st.cache_data(ttl=120, show_spinner=False)
def postgres_locations():
    """Obtiene las ubicaciones registradas en PostgreSQL."""
    return get_ubicaciones(motor="postgres")

# Consulta mediciones de MongoDB aplicando los filtros que recibe
@st.cache_data(ttl=120, show_spinner=False)
def mongo_readings(start, end, zone=None, meter=None, limit=10000):
    """Consulta mediciones reales utilizando los filtros del panel."""
    return get_mediciones(
        motor="mongo",
        site_id=zone,
        meter_type=meter,
        desde=start,
        hasta=end,
        limit=limit,
    )

# Recupera alertas de MongoDB según la zona, tipo de medidor y período
@st.cache_data(ttl=120, show_spinner=False)
def mongo_alerts(start, end, zone=None, meter=None):
    """Consulta las alertas registradas en MongoDB."""
    return get_alertas(
        site_id=zone,
        meter_type=meter,
        desde=start,
        hasta=end,
        status=None,
        limit=5000,
    )

# Permite leer los resultados que Apache Spark generó previamente
@st.cache_data(ttl=120, show_spinner=False)
def spark_results(nombre_archivo="q3_evolucion_temporal.csv"):
    """Lee los resultados exportados por Spark sin modificar los archivos."""
    ruta = RUTA_SPARK / nombre_archivo

    # Solo permitimos archivos que estén dentro de resultados
    if ruta.parent.resolve() != RUTA_SPARK.resolve():
        raise ValueError("La ruta del archivo no es válida.")

    if not ruta.is_file():
        return pd.DataFrame()

    if ruta.suffix.lower() == ".csv":
        return pd.read_csv(ruta)

    if ruta.suffix.lower() == ".parquet":
        return pd.read_parquet(ruta)

    raise ValueError("El resultado debe estar en CSV o Parquet.")