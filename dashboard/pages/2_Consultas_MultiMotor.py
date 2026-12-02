from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Permite ejecutar tanto como página de app.py como de forma independiente
_DASHBOARD_DIR = Path(__file__).resolve().parent.parent
if str(_DASHBOARD_DIR) not in sys.path:
    sys.path.insert(0, str(_DASHBOARD_DIR))

from conectores import check_connections, get_hdfs_files, list_spark_datasets, run_pg_query
from conectores.consultas_catalogo import (
    HADOOP_QUERY_NAMES,
    MONGO_QUERY_NAMES,
    PG_QUERIES,
    execute_hadoop_mandatory,
    execute_mongo_mandatory,
    execute_pg_mandatory,
    execute_spark_query,
)


def _render_status_cards():
    estados = check_connections()
    cols = st.columns(len(estados))
    for col, info in zip(cols, estados):
        icono = "🟢" if info["ok"] else "🟡"
        with col:
            st.metric(
                label=f"{icono} {info['motor']}",
                value=f"{info['latencia_ms']} ms" if info["ok"] else "No disponible",
                delta=info["detalle"],
                delta_color="normal" if info["ok"] else "off",
            )


def _render_chart(df: pd.DataFrame, chart_spec: tuple | None, titulo: str):
    if df.empty or chart_spec is None:
        return
    kind, x_col, y_col = chart_spec
    if x_col not in df.columns or y_col not in df.columns:
        return

    plot_df = df.head(25).copy()
    color_col = "categoria" if "categoria" in plot_df.columns else None

    if kind == "line":
        fig = px.line(plot_df, x=x_col, y=y_col, color=color_col, markers=True, title=titulo)
    else:
        plot_df[x_col] = plot_df[x_col].astype(str)
        fig = px.bar(plot_df, x=x_col, y=y_col, color=color_col, title=titulo)

    fig.update_layout(height=380, margin=dict(l=10, r=10, t=40, b=10))
    st.plotly_chart(fig, use_container_width=True)


def render_consultas_page():
    st.title("🔎 Módulo de Consultas Multi-Motor en Vivo")
    st.caption(
        "Ejecución interactiva de las consultas obligatorias sobre PostgreSQL, MongoDB, Hadoop/HDFS y Apache Spark."
    )

    with st.expander("Estado de conectividad de los 4 motores", expanded=True):
        _render_status_cards()

    st.divider()

    motor = st.radio(
        "Selecciona la tecnología a consultar:",
        ["PostgreSQL", "MongoDB", "Hadoop / HDFS", "Apache Spark"],
        horizontal=True,
    )

    params: dict = {}
    resultado: dict | None = None

    # ------------------------------------------------------------------
    # 1. PostgreSQL
    # ------------------------------------------------------------------
    if motor == "PostgreSQL":
        consulta = st.selectbox("Consulta obligatoria de PostgreSQL:", list(PG_QUERIES.keys()))

        if "PG-Q5" in consulta:
            params["top_n"] = st.slider("Top N ubicaciones", min_value=1, max_value=16, value=5)
        elif "PG-Q10" in consulta:
            try:
                rango = run_pg_query("SELECT MIN(id_sensor) AS min_id, MAX(id_sensor) AS max_id FROM sensor;")
                min_id = int(rango.iloc[0]["min_id"])
                max_id = int(rango.iloc[0]["max_id"])
            except Exception:
                min_id, max_id = 1, 5000
            c1, c2, c3 = st.columns(3)
            params["id_sensor"] = c1.number_input(
                f"id_sensor ({min_id}..{max_id})", min_value=1, value=min_id, step=1
            )
            params["desde"] = c2.text_input("Desde (TIMESTAMP)", value="2016-01-01 00:00:00")
            params["hasta"] = c3.text_input("Hasta (TIMESTAMP)", value="2016-12-31 23:59:59")

        if st.button("▶ Ejecutar consulta PostgreSQL", type="primary"):
            with st.spinner("Ejecutando consulta en PostgreSQL..."):
                resultado = execute_pg_mandatory(consulta, params)

    # ------------------------------------------------------------------
    # 2. MongoDB
    # ------------------------------------------------------------------
    elif motor == "MongoDB":
        consulta = st.selectbox("Consulta obligatoria de MongoDB:", MONGO_QUERY_NAMES)
        c1, c2, c3, c4 = st.columns(4)

        if consulta.startswith("MONGO-Q1"):
            params["sensor_id"] = c1.text_input("sensor_id", value="MTR-B46-T0")
            params["limit"] = c2.slider("Límite", 5, 100, 15)
        elif consulta.startswith("MONGO-Q2"):
            params["desde"] = c1.text_input("Desde (YYYY-MM-DD)", value="2016-01-01")
            params["hasta"] = c2.text_input("Hasta (YYYY-MM-DD)", value="2016-01-05")
            tipo_opt = c3.selectbox("Tipo de medidor", ["Todos", 0, 1, 2, 3])
            params["meter_type"] = None if tipo_opt == "Todos" else int(tipo_opt)
            params["limit"] = c4.slider("Límite", 5, 200, 25)
        elif consulta.startswith("MONGO-Q3"):
            tipo_opt = c1.selectbox("Filtrar por tipo de medidor", ["Todos", 0, 1, 2, 3])
            params["meter_type"] = None if tipo_opt == "Todos" else int(tipo_opt)
            params["limit"] = c2.slider("Límite de grupos", 5, 64, 30)
        elif consulta.startswith("MONGO-Q4"):
            params["severity"] = c1.selectbox("Severidad", ["CRITICAL", "HIGH", "MEDIUM", "LOW"])
            params["status"] = c2.selectbox("Estado", ["OPEN", "IN_PROGRESS", "ACKNOWLEDGED", "RESOLVED"])
            site_opt = c3.selectbox("Sitio", ["Todos"] + list(range(16)))
            params["site_id"] = None if site_opt == "Todos" else int(site_opt)
            params["limit"] = c4.slider("Límite", 5, 100, 20)
        elif consulta.startswith("MONGO-Q6"):
            params["meter_type"] = c1.selectbox("Tipo de medidor (0-3)", [0, 1, 2, 3], index=0)
        elif consulta.startswith("MONGO-Q9"):
            params["primary_use"] = c1.text_input("Uso principal (vacío = todos)", value="Education")
            params["limit"] = c2.slider("Top edificios", 5, 30, 10)
        elif consulta.startswith("MONGO-Q10"):
            params["meter_type"] = c1.selectbox("Tipo de medidor", [0, 1, 2, 3], index=0)
            params["min_area"] = c2.number_input("Área mínima (sq ft)", value=50000, step=5000)
            params["min_valor"] = c3.number_input("Valor mínimo", value=500.0, step=50.0)
            params["limit"] = c4.slider("Límite", 5, 50, 15)

        if st.button("▶ Ejecutar consulta MongoDB", type="primary"):
            with st.spinner("Ejecutando consulta en MongoDB..."):
                resultado = execute_mongo_mandatory(consulta, params)

    # ------------------------------------------------------------------
    # 3. Hadoop / HDFS
    # ------------------------------------------------------------------
    elif motor == "Hadoop / HDFS":
        consulta = st.selectbox("Consulta obligatoria MapReduce (Hadoop/HDFS):", HADOOP_QUERY_NAMES)
        c1, c2, c3 = st.columns(3)
        params["source"] = c1.selectbox(
            "Origen de lectura", ["auto", "hdfs", "local"],
            help="auto lee desde HDFS en vivo si Docker está activo, o usa hadoop/resultados/ si está apagado.",
        )

        if consulta.startswith("HADOOP-Q1"):
            tipo_opt = c2.selectbox("Tipo de medidor", ["Todos", 0, 1, 2, 3])
            params["meter_type"] = None if tipo_opt == "Todos" else int(tipo_opt)
            params["limit"] = c3.slider("Top sensores", 10, 200, 30)
        elif consulta.startswith("HADOOP-Q3"):
            params["incluir_global"] = c2.checkbox("Incluir fila GLOBAL", value=True)
        elif consulta.startswith("HADOOP-Q4"):
            site_opt = c2.selectbox("Filtrar por sitio", ["Todos"] + list(range(16)))
            params["site_id"] = None if site_opt == "Todos" else int(site_opt)
        elif consulta.startswith("HADOOP-Q5"):
            tipo_opt = c2.selectbox("Tipo de medidor", ["Todos", 0, 1, 2, 3])
            params["meter_type"] = None if tipo_opt == "Todos" else int(tipo_opt)

        if st.button("▶ Ejecutar / Leer consulta Hadoop", type="primary"):
            with st.spinner("Consultando resultados de Hadoop/HDFS..."):
                resultado = execute_hadoop_mandatory(consulta, params)

        with st.expander("Explorar archivos crudos en HDFS (/smartcity/raw)"):
            df_hdfs = get_hdfs_files("/smartcity/raw")
            if df_hdfs.empty:
                st.info("Clúster Docker de Hadoop apagado; enciéndelo con `docker compose up -d` en `hadoop/` para listar HDFS en vivo.")
            else:
                st.dataframe(df_hdfs, use_container_width=True)

    # ------------------------------------------------------------------
    # 4. Apache Spark
    # ------------------------------------------------------------------
    else:
        datasets = list_spark_datasets()
        if not datasets:
            st.warning(
                "Aún no se detectan resultados Parquet/CSV de Apache Spark en `spark/resultados/`. "
                "En cuanto Persona 2 suba sus salidas, aparecerán automáticamente en este selector."
            )
        else:
            nombres = [d["nombre"] for d in datasets]
            seleccion = st.selectbox("Resultado analítico de Spark (Parquet/CSV):", nombres)
            limite = st.slider("Máximo de filas a previsualizar", 20, 2000, 200)
            if st.button("▶ Cargar resultado de Spark", type="primary"):
                with st.spinner("Leyendo resultado de Apache Spark..."):
                    resultado = execute_spark_query(seleccion, limit=limite)

    # ------------------------------------------------------------------
    # Render de resultados unificado
    # ------------------------------------------------------------------
    if resultado is not None:
        df = resultado["df"]
        st.divider()
        m1, m2, m3 = st.columns(3)
        m1.metric("Tiempo de respuesta", f"{resultado['latencia_ms']} ms")
        m2.metric("Filas devueltas", f"{len(df):,}")
        m3.metric("Fuente real", resultado["fuente"])

        tab_tabla, tab_grafico, tab_codigo = st.tabs(["📊 Tabla de resultados", "📈 Visualización", "💻 Consulta ejecutada"])
        with tab_tabla:
            st.dataframe(df, use_container_width=True)
            if not df.empty:
                st.download_button(
                    "⬇ Descargar CSV",
                    data=df.to_csv(index=False).encode("utf-8-sig"),
                    file_name=f"{motor.lower().replace(' ', '_')}_resultado.csv",
                    mime="text/csv",
                )
        with tab_grafico:
            if resultado.get("chart") and not df.empty:
                _render_chart(df, resultado["chart"], f"Resultado — {motor}")
            else:
                st.info("Esta consulta es tabular/resumen y no requiere gráfico automático.")
        with tab_codigo:
            st.code(resultado["codigo"], language="sql" if motor == "PostgreSQL" else "bash")


if __name__ == "__main__":
    st.set_page_config(page_title="Consultas Multi-Motor | SmartCity", page_icon="🔎", layout="wide")
    render_consultas_page()