
"""Panel principal de SmartCity Analytics."""

from datetime import date
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from conectores import (
    check_pg_connection,
    check_mongo_connection,
    get_sensores,
    get_ubicaciones,
    get_mediciones,
    get_alertas,
    list_spark_datasets,
    load_spark_dataset,
)
from conectores.config import METER_METADATA, get_mongo_config


# -------------------------------------------------------
# Configuración general
# No reemplaza los motores: consume sus datos y los convierte en información visual
# -------------------------------------------------------

st.set_page_config(
    page_title="SmartCity Analytics",
    page_icon="🏙️",
    layout="wide",
    initial_sidebar_state="expanded",
)

FONDO = "#090F1B"
PANEL = "#111B2A"
PANEL_ALT = "#172437"
BORDE = "#253449"
TEXTO = "#F3F7FC"
SUAVE = "#A3B4C8"
VERDE = "#44D7B6"
AZUL = "#6C9EFF"
NARANJA = "#F4B76A"
ROSA = "#F28DA8"

COLORES = [VERDE, AZUL, NARANJA, ROSA, "#B9A0F7", "#72C9E8"]

# Esta ruta apunta a la carpeta principal del repositorio
RAIZ = Path(__file__).resolve().parents[2]
RUTA_HADOOP = RAIZ / "hadoop" / "resultados"


# -------------------------------------------------------
# Estilos
# Personalicé la interfaz con CSS para mantener un diseño oscuro
# consistente. Esto cambia la apariencia, no los datos ni las consultas
# -------------------------------------------------------

st.markdown(
    """
    <style>
    :root {
        color-scheme: dark;
    }

    html, body, .stApp,
    [data-testid="stAppViewContainer"],
    [data-testid="stMain"] {
        background: #090F1B !important;
        color: #F3F7FC !important;
    }

    /* Conservamos el encabezado de Streamlit */
    [data-testid="stHeader"] {
        display: flex !important;
        visibility: visible !important;
        background: #090F1B !important;
        height: 3.5rem !important;
        z-index: 999 !important;
    }

    /* Botón para abrir la barra lateral */
    [data-testid="stSidebarCollapsedControl"],
    [data-testid="stSidebarCollapseButton"],
    [data-testid="stSidebarCollapsedControl"] button,
    [data-testid="stSidebarCollapseButton"] button {
        visibility: visible !important;
        opacity: 1 !important;
        pointer-events: auto !important;
        color: #F3F7FC !important;
        z-index: 1001 !important;
    }

    [data-testid="stSidebarCollapsedControl"] {
        display: flex !important;
        position: fixed !important;
        top: 0.65rem !important;
        left: 0.75rem !important;
        background: #172437 !important;
        border: 1px solid #34465F !important;
        border-radius: 10px !important;
        padding: 5px !important;
    }

    /* Barra lateral */
    [data-testid="stSidebar"] {
        background: #101A29 !important;
        border-right: 1px solid #253449 !important;
        visibility: visible !important;
    }

    [data-testid="stSidebar"] > div {
        background: #101A29 !important;
    }

    [data-testid="stSidebar"] * {
        color: #E8F0F8;
    }

    [data-testid="stSidebar"] [data-testid="stSidebarCollapseButton"] {
        display: flex !important;
    }

    .block-container {
        max-width: 1510px;
        padding-top: 4.4rem !important;
        padding-bottom: 3rem !important;
        padding-left: 2.3rem !important;
        padding-right: 2.3rem !important;
    }

    h1, h2, h3 {
        color: #F3F7FC !important;
        letter-spacing: -0.035em;
    }

    h1 {
        font-size: clamp(2rem, 3vw, 3rem) !important;
        font-weight: 750 !important;
    }

    h3 {
        font-weight: 650 !important;
    }

    p, label {
        color: #B6C5D7;
    }

    [data-testid="stCaptionContainer"] {
        color: #92A6BD !important;
    }

    /* Tarjetas de indicadores */
    [data-testid="stMetric"] {
        background: linear-gradient(
            145deg, #152236 0%, #101A29 100%
        );
        border: 1px solid #253449;
        border-radius: 16px;
        padding: 22px 20px;
        min-height: 125px;
    }

    [data-testid="stMetricLabel"] {
        color: #A9BAD0 !important;
        font-size: 0.87rem !important;
    }

    [data-testid="stMetricValue"] {
        color: #F3F7FC !important;
        font-size: 1.9rem !important;
        font-weight: 700 !important;
    }

    /* Contenedores de gráficos */
    [data-testid="stVerticalBlockBorderWrapper"] {
        background: #111B2A !important;
        border-color: #253449 !important;
        border-radius: 16px !important;
    }

    [data-testid="stExpander"] {
        background: #111B2A !important;
        border: 1px solid #253449 !important;
        border-radius: 12px !important;
    }

    /* Campos y filtros */
    div[data-baseweb="select"] > div,
    div[data-baseweb="input"] > div,
    [data-testid="stDateInput"] input,
    [data-testid="stNumberInput"] input {
        background: #172437 !important;
        border-color: #34465F !important;
        color: #F3F7FC !important;
        border-radius: 9px !important;
    }

    .stButton button[kind="primary"] {
        background: #44D7B6 !important;
        color: #08131D !important;
        border: none !important;
        border-radius: 10px !important;
        font-weight: 700 !important;
    }

    .stButton button[kind="primary"]:hover {
        background: #75E9D0 !important;
    }

    .stButton button[kind="secondary"] {
        background: #172437 !important;
        border: 1px solid #34465F !important;
        color: #E8F0F8 !important;
        border-radius: 10px !important;
    }

    hr {
        border-color: #253449 !important;
        margin: 1.6rem 0 !important;
    }

    /* Tablas */
    [data-testid="stDataFrame"] {
        border: 1px solid #253449;
        border-radius: 12px;
        overflow: hidden;
    }

    /* Encabezado propio del dashboard */
    .smart-hero {
        padding: 25px 28px;
        background: linear-gradient(
            115deg, #15283B 0%, #111B2A 62%, #182C3A 100%
        );
        border: 1px solid #2B4257;
        border-radius: 20px;
        margin-bottom: 24px;
    }

    .smart-eyebrow {
        color: #44D7B6;
        font-size: 0.74rem;
        letter-spacing: 0.16em;
        font-weight: 750;
        text-transform: uppercase;
        margin-bottom: 9px;
    }

    .smart-hero h1 {
        margin: 0 0 9px 0 !important;
        line-height: 1.15;
    }

    .smart-hero p {
        margin: 0;
        color: #A9BED2;
        font-size: 0.98rem;
    }

    .smart-tag {
        display: inline-block;
        margin-top: 17px;
        padding: 7px 12px;
        background: #1A3541;
        border: 1px solid #2A5A61;
        border-radius: 7px;
        color: #8BE8D4;
        font-size: 0.79rem;
        font-weight: 600;
    }

    .section-heading {
        color: #F3F7FC;
        font-size: 1.27rem;
        font-weight: 700;
        letter-spacing: -0.02em;
        margin: 15px 0 4px;
    }

    .section-description {
        color: #91A5BC;
        font-size: 0.88rem;
        margin-bottom: 16px;
    }

    .empty-panel {
        background: #142133;
        border: 1px dashed #34465F;
        border-radius: 13px;
        padding: 30px 22px;
        text-align: center;
        color: #A9BED2;
        line-height: 1.7;
    }

    .sidebar-brand {
        font-size: 1.5rem;
        font-weight: 800;
        color: #F3F7FC;
        letter-spacing: -0.04em;
        margin-top: 8px;
    }

    .sidebar-brand span {
        color: #44D7B6;
    }

    .sidebar-subtitle {
        color: #8FA5BC;
        font-size: 0.82rem;
        margin-bottom: 14px;
    }

    @media (max-width: 800px) {
        .block-container {
            padding-left: 1rem !important;
            padding-right: 1rem !important;
        }

        .smart-hero {
            padding: 20px;
        }
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# -------------------------------------------------------
# Consultas de los conectores
# Aquí se conecta la interfaz con los módulos del equipo
# Cada función pide datos a un conector; la aplicación no escribe SQL directamente
# cache_data conserva resultados durante 120 segundos para evitar repetir
# consultas costosas cada vez que Streamlit vuelve a ejecutar el script
# -------------------------------------------------------

@st.cache_data(ttl=120, show_spinner=False)
def consultar_sensores():
    return get_sensores(motor="postgres")


@st.cache_data(ttl=120, show_spinner=False)
def consultar_ubicaciones():
    return get_ubicaciones(motor="postgres")


@st.cache_data(ttl=120, show_spinner=False)
def consultar_mediciones(motor, zona, tipo, inicio, fin, limite):
    return get_mediciones(
        motor=motor,
        site_id=zona,
        meter_type=tipo,
        desde=inicio,
        hasta=fin,
        limit=limite,
    )


@st.cache_data(ttl=120, show_spinner=False)
def consultar_alertas(zona, tipo, inicio, fin):
    return get_alertas(
        site_id=zona,
        meter_type=tipo,
        desde=inicio,
        hasta=fin,
        status=None,
        limit=5000,
    )


@st.cache_data(ttl=120, show_spinner=False)
def consultar_catalogo_mongo():
    """Consulta el catálogo documental si PostgreSQL no responde."""
    from pymongo import MongoClient

    config = get_mongo_config()

    with MongoClient(
        config["uri"],
        serverSelectionTimeoutMS=4000,
    ) as cliente:
        registros = list(
            cliente[config["db_name"]]["sensor_catalog"].find(
                {},
                {
                    "_id": 0,
                    "sensor_id": 1,
                    "site_id": 1,
                    "building_id": 1,
                    "meter": 1,
                    "unidad": 1,
                },
            )
        )

    tabla = pd.DataFrame(registros)

    if tabla.empty:
        return tabla

    tabla = tabla.rename(columns={"meter": "meter_type"})

    tabla["categoria"] = tabla["meter_type"].map(
        lambda x: METER_METADATA.get(
            int(x), {}
        ).get("categoria", "Otro")
        if pd.notna(x)
        else "Otro"
    )

    return tabla


def obtener_tabla(funcion):
    # Si un motor falla, devolvemos una tabla vacía para mantener el panel abierto
    # Esto mejora tolerancia a fallos, pero no sustituye el diagnóstico
    """Evita que una consulta fallida cierre toda la aplicación."""
    try:
        resultado = funcion()

        if isinstance(resultado, pd.DataFrame):
            return resultado.copy()

        return pd.DataFrame(resultado)

    except Exception:
        return pd.DataFrame()


def normalizar(tabla):
    # PostgreSQL y MongoDB pueden llamar distinto a un mismo campo
    # Unificamos nombres para que los gráficos no dependan del motor de origen
    """Unifica los nombres utilizados por los motores."""
    if tabla.empty:
        return tabla

    equivalencias = {
        "fecha": "timestamp",
        "zona_id": "site_id",
        "tipo": "meter_type",
        "id_sensor": "sensor_id",
        "sensor": "sensor_id",
        "nombre_categoria": "categoria",
        "lat": "latitud",
        "lon": "longitud",
        "latitude": "latitud",
        "longitude": "longitud",
    }

    cambios = {
        original: nuevo
        for original, nuevo in equivalencias.items()
        if original in tabla.columns and nuevo not in tabla.columns
    }

    return tabla.rename(columns=cambios)


def filtrar_sensor(tabla, texto):
    if (
        tabla.empty
        or not texto
        or "sensor_id" not in tabla.columns
    ):
        return tabla

    return tabla[
        tabla["sensor_id"].astype(str).str.contains(
            texto,
            case=False,
            regex=False,
            na=False,
        )
    ].copy()


def filtrar_catalogo(tabla, zona, tipo, busqueda):
    if tabla.empty:
        return tabla

    tabla = tabla.copy()

    if zona is not None and "site_id" in tabla.columns:
        tabla = tabla[
            pd.to_numeric(
                tabla["site_id"], errors="coerce"
            ) == zona
        ]

    if tipo is not None and "meter_type" in tabla.columns:
        tabla = tabla[
            pd.to_numeric(
                tabla["meter_type"], errors="coerce"
            ) == tipo
        ]

    return filtrar_sensor(tabla, busqueda)


def formato_numero(valor):
    return f"{int(valor):,}".replace(",", ".")


def seccion(titulo, descripcion=""):
    st.markdown(
        f'<div class="section-heading">{titulo}</div>',
        unsafe_allow_html=True,
    )

    if descripcion:
        st.markdown(
            f'<div class="section-description">{descripcion}</div>',
            unsafe_allow_html=True,
        )


def mensaje_vacio(texto):
    st.markdown(
        f'<div class="empty-panel">{texto}</div>',
        unsafe_allow_html=True,
    )


def dibujar_grafico(figura, altura=350):
    # Plotly crea la figura; esta función le da el mismo estilo a todos
    # los gráficos y los coloca en Streamlit
    """Aplica el mismo diseño a todos los gráficos."""
    figura.update_layout(
        template="plotly_dark",
        paper_bgcolor=PANEL,
        plot_bgcolor=PANEL,
        font=dict(color=SUAVE, size=12),
        height=altura,
        margin=dict(l=12, r=12, t=25, b=35),
        legend_title_text="",
        hoverlabel=dict(
            bgcolor="#21344A",
            font_color=TEXTO,
        ),
    )

    figura.update_xaxes(
        gridcolor="#26354A",
        zerolinecolor="#26354A",
    )

    figura.update_yaxes(
        gridcolor="#26354A",
        zerolinecolor="#26354A",
    )

    st.plotly_chart(
        figura,
        width="stretch",
        theme=None,
        config={
            "displayModeBar": False,
            "scrollZoom": False,
            "displaylogo": False,
        },
    )


# -------------------------------------------------------
# Catálogos y filtros
# PostgreSQL es la primera fuente del catálogo. Si no responde,
# usamos el catálogo documental de MongoDB como alternativa
# La barra lateral controla qué subconjunto se muestra
# -------------------------------------------------------

ubicaciones = normalizar(
    obtener_tabla(consultar_ubicaciones)
)

sensores_catalogo = normalizar(
    obtener_tabla(consultar_sensores)
)

origen_catalogo = "PostgreSQL"

if sensores_catalogo.empty:
    sensores_catalogo = normalizar(
        obtener_tabla(consultar_catalogo_mongo)
    )

    if not sensores_catalogo.empty:
        origen_catalogo = "MongoDB"

zonas = []

for tabla in (ubicaciones, sensores_catalogo):
    if "site_id" in tabla.columns:
        valores = pd.to_numeric(
            tabla["site_id"], errors="coerce"
        ).dropna().astype(int).tolist()

        zonas.extend(valores)

zonas = sorted(set(zonas))


with st.sidebar:
    st.markdown(
        """
        <div class="sidebar-brand">Smart<span>City</span></div>
        <div class="sidebar-subtitle">
            Analytics · Panel de control
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.divider()

    st.markdown("### Explorar datos")

    motor = st.selectbox(
        "Motor de mediciones",
        ["mongo", "postgres"],
        format_func=lambda x: {
            "mongo": "MongoDB",
            "postgres": "PostgreSQL",
        }[x],
    )

    zona = st.selectbox(
        "Ubicación",
        [None] + zonas,
        format_func=lambda x: (
            "Todas las zonas"
            if x is None
            else f"Sitio {x}"
        ),
    )

    tipo = st.selectbox(
        "Tipo de medidor",
        [None, 0, 1, 2, 3],
        format_func=lambda x: (
            "Todos los medidores"
            if x is None
            else METER_METADATA[x]["categoria"]
        ),
    )

    periodo = st.date_input(
        "Rango de fechas",
        value=(date(2016, 1, 1), date(2018, 12, 31)),
    )

    busqueda = st.text_input(
        "Buscar sensor",
        placeholder="Ejemplo: MTR-B235-T1",
    )

    limite = st.select_slider(
        "Lecturas por consulta",
        options=[1000, 5000, 10000, 25000, 50000],
        value=10000,
    )

    st.divider()

    if st.button(
        "Actualizar datos",
        type="primary",
        width="stretch",
    ):
        st.cache_data.clear()
        st.rerun()

    st.caption(
        "Los filtros se aplican a las consultas "
        "y a los indicadores del panel."
    )


# -------------------------------------------------------
# Validación de fechas
# No consultamos si el usuario aún no seleccionó dos fechas
# o si el intervalo es inválido. Así evitamos consultas incorrectas
# -------------------------------------------------------

if not isinstance(periodo, (tuple, list)) or len(periodo) != 2:
    st.info("Selecciona la fecha inicial y final en el menú lateral.")
    st.stop()

inicio, fin = periodo

if inicio > fin:
    st.error("La fecha inicial no puede ser posterior a la final.")
    st.stop()


# -------------------------------------------------------
# Datos de la selección
# Esta es la etapa de obtención y preparación
# Consultamos mediciones y alertas, aplicamos búsqueda de sensor y
# convertimos fechas y valores numéricos antes de graficar
# -------------------------------------------------------

with st.spinner("Consultando los datos seleccionados..."):
    datos = normalizar(
        obtener_tabla(
            lambda: consultar_mediciones(
                motor, zona, tipo, inicio, fin, limite
            )
        )
    )

    alertas = normalizar(
        obtener_tabla(
            lambda: consultar_alertas(
                zona, tipo, inicio, fin
            )
        )
    )

sensores = filtrar_catalogo(
    sensores_catalogo,
    zona,
    tipo,
    busqueda,
)

datos = filtrar_sensor(datos, busqueda)
alertas = filtrar_sensor(alertas, busqueda)

if not datos.empty:
    if "timestamp" in datos.columns:
        datos["timestamp"] = pd.to_datetime(
            datos["timestamp"],
            errors="coerce",
        )

    if "valor" in datos.columns:
        datos["valor"] = pd.to_numeric(
            datos["valor"],
            errors="coerce",
        )

    if {"timestamp", "valor"}.issubset(datos.columns):
        datos = datos.dropna(
            subset=["timestamp", "valor"]
        ).copy()


# -------------------------------------------------------
# Encabezado
# -------------------------------------------------------

st.markdown(
    f"""
    <div class="smart-hero">
        <div class="smart-eyebrow">
            PANEL PRINCIPAL
        </div>
        <h1>SMARTCITY ANALYTICS</h1>
        <p>
            Monitoreo de sensores, consumo energético,
            alertas y resultados del procesamiento distribuido.
        </p>
        <div class="smart-tag">
            Fuente de mediciones: {motor.upper()}
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# -------------------------------------------------------
# Indicadores principales
# Los KPIs resumen la selección actual
# Las lecturas y alertas consultadas NO son el total histórico de la base;
# están sujetos a filtros y límites (mediciones: límite elegible; alertas: 5000)
# -------------------------------------------------------

seccion(
    "Resumen general",
    "Indicadores correspondientes a los filtros seleccionados.",
)

total_sensores = len(sensores)
total_lecturas = len(datos)
total_alertas = len(alertas)

activos = None

if "estado" in sensores.columns:
    activos = int(
        sensores["estado"]
        .astype(str)
        .str.upper()
        .eq("ACTIVO")
        .sum()
    )

a, b, c, d = st.columns(4)

a.metric(
    "Sensores registrados",
    formato_numero(total_sensores),
)

b.metric(
    "Lecturas consultadas",
    formato_numero(total_lecturas),
)

c.metric(
    "Sensores activos",
    formato_numero(activos) if activos is not None else "—",
)

d.metric(
    "Alertas consultadas",
    formato_numero(total_alertas),
)

st.caption(
    f"Catálogo: {origen_catalogo}  ·  "
    f"Mediciones: {motor.upper()}  ·  "
    "Alertas: MongoDB (consulta limitada a 5.000 registros)"
)

st.divider()


# -------------------------------------------------------
# Evolución de las mediciones
# Con Pandas calculamos promedios diarios y por zona
# Con Plotly dibujamos áreas y barras a partir de esos cálculos
# Exigimos un tipo de medidor para no mezclar unidades incompatibles
# -------------------------------------------------------

seccion(
    "Consumo y comportamiento",
    "Evolución de las lecturas y comparación entre zonas.",
)

if tipo is None:
    st.info(
        "Selecciona un tipo de medidor en el menú izquierdo "
        "para comparar valores que utilizan la misma unidad."
    )

elif datos.empty or not {
    "timestamp", "valor"
}.issubset(datos.columns):
    mensaje_vacio(
        "No hay mediciones disponibles para los filtros seleccionados."
    )

else:
    unidad = METER_METADATA[tipo]["unidad"]

    promedio = datos["valor"].mean()
    maximo = datos["valor"].max()
    minimo = datos["valor"].min()

    p1, p2, p3 = st.columns(3)

    p1.metric("Promedio", f"{promedio:,.2f} {unidad}")
    p2.metric("Valor máximo", f"{maximo:,.2f} {unidad}")
    p3.metric("Valor mínimo", f"{minimo:,.2f} {unidad}")

    izquierda, derecha = st.columns(2, gap="medium")

    with izquierda:
        with st.container(border=True):
            st.markdown("**Evolución diaria**")
            st.caption("Promedio de las lecturas por día")

            serie = (
                datos.assign(
                    dia=datos["timestamp"].dt.date
                )
                .groupby("dia", as_index=False)["valor"]
                .mean()
                .sort_values("dia")
            )

            figura = px.area(
                serie,
                x="dia",
                y="valor",
                labels={
                    "dia": "Fecha",
                    "valor": f"Promedio ({unidad})",
                },
            )

            figura.update_traces(
                line=dict(color=VERDE, width=2.5),
                fillcolor="rgba(68,215,182,0.15)",
            )

            dibujar_grafico(figura)

            st.caption(
                f"{formato_numero(len(serie))} días "
                "representados en la muestra."
            )

    with derecha:
        with st.container(border=True):
            st.markdown("**Comparación por zonas**")
            st.caption("Valor promedio por ubicación")

            if "site_id" in datos.columns:
                por_zona = (
                    datos.dropna(subset=["site_id"])
                    .groupby("site_id", as_index=False)["valor"]
                    .mean()
                    .sort_values("valor", ascending=False)
                )

                por_zona["zona"] = (
                    "Sitio " +
                    por_zona["site_id"].astype(str)
                )

                figura = px.bar(
                    por_zona,
                    x="zona",
                    y="valor",
                    color="valor",
                    color_continuous_scale=[
                        "#29475C",
                        AZUL,
                        VERDE,
                    ],
                    labels={
                        "zona": "Zona",
                        "valor": f"Promedio ({unidad})",
                    },
                )

                figura.update_layout(
                    coloraxis_showscale=False
                )

                dibujar_grafico(figura)

            else:
                mensaje_vacio(
                    "Las mediciones no incluyen información de zona."
                )


# -------------------------------------------------------
# Distribución de sensores y ubicaciones
# Estos gráficos representan el catálogo de sensores,
# no la cantidad de mediciones ni el volumen procesado por Spark
# -------------------------------------------------------

st.divider()

seccion(
    "Sensores y cobertura",
    "Distribución de los equipos registrados en el catálogo.",
)

izquierda, derecha = st.columns(2, gap="medium")

with izquierda:
    with st.container(border=True):
        st.markdown("**Distribución por categoría**")
        st.caption("Cantidad de sensores por tipo de medidor")

        if (
            not sensores.empty
            and "categoria" in sensores.columns
        ):
            categorias = (
                sensores.groupby(
                    "categoria", as_index=False
                )
                .size()
                .rename(columns={"size": "cantidad"})
            )

            figura = px.pie(
                categorias,
                names="categoria",
                values="cantidad",
                hole=0.68,
                color_discrete_sequence=COLORES,
            )

            figura.update_traces(
                textinfo="percent",
                textfont_size=12,
                marker=dict(
                    line=dict(color=PANEL, width=3)
                ),
            )

            figura.update_layout(
                legend=dict(
                    orientation="h",
                    y=-0.12,
                    x=0.5,
                    xanchor="center",
                )
            )

            dibujar_grafico(figura, altura=380)

        else:
            mensaje_vacio(
                "No se encontraron sensores para esta selección."
            )


with derecha:
    with st.container(border=True):
        st.markdown("**Cobertura por ubicación**")
        st.caption("Sensores registrados en cada sitio")

        if (
            not sensores.empty
            and "site_id" in sensores.columns
        ):
            cobertura = (
                sensores.dropna(subset=["site_id"])
                .groupby("site_id", as_index=False)
                .size()
                .rename(columns={"size": "cantidad"})
                .sort_values("cantidad", ascending=True)
            )

            cobertura["zona"] = (
                "Sitio " +
                cobertura["site_id"].astype(int).astype(str)
            )

            figura = px.bar(
                cobertura,
                x="cantidad",
                y="zona",
                orientation="h",
                labels={
                    "cantidad": "Sensores",
                    "zona": "",
                },
            )

            figura.update_traces(
                marker_color=AZUL,
                marker_line_width=0,
            )

            dibujar_grafico(figura, altura=380)

        else:
            mensaje_vacio(
                "No hay información de ubicación disponible."
            )


# -------------------------------------------------------
# Distribución de sensores por zona
# Aquí combinamos conteos del catálogo con los edificios
# registrados en PostgreSQL mediante site_id, que identifica la zona
# No es un mapa geográfico: es una comparación de zonas por identificador
# -------------------------------------------------------

st.divider()

seccion(
    "Distribución de sensores por zona",
    "Explora los edificios, sensores y mediciones de los 16 sitios registrados.",
)

# Usamos el catálogo completo para comparar todas las zonas
# Los filtros del menú lateral se aplican al detalle de la zona seleccionada
catalogo_zonas = sensores_catalogo.copy()
ubicaciones_zonas = ubicaciones.copy()

if not catalogo_zonas.empty and "site_id" in catalogo_zonas.columns:
    catalogo_zonas["site_id"] = pd.to_numeric(
        catalogo_zonas["site_id"], errors="coerce"
    )

    catalogo_zonas = catalogo_zonas.dropna(
        subset=["site_id"]
    ).copy()

    catalogo_zonas["site_id"] = catalogo_zonas["site_id"].astype(int)

    # Contamos los sensores registrados en cada ubicación
    distribucion = (
        catalogo_zonas.groupby("site_id", as_index=False)
        .agg(total_sensores=("sensor_id", "nunique"))
    )

    # Agregamos la cantidad de edificios desde PostgreSQL
    if not ubicaciones_zonas.empty and {
        "site_id", "total_edificios"
    }.issubset(ubicaciones_zonas.columns):

        edificios_zona = ubicaciones_zonas[
            ["site_id", "total_edificios"]
        ].copy()

        edificios_zona["site_id"] = pd.to_numeric(
            edificios_zona["site_id"], errors="coerce"
        )

        edificios_zona = edificios_zona.dropna(
            subset=["site_id"]
        )

        edificios_zona["site_id"] = (
            edificios_zona["site_id"].astype(int)
        )

        distribucion = distribucion.merge(
            edificios_zona.drop_duplicates("site_id"),
            on="site_id",
            how="left",
        )
    else:
        distribucion["total_edificios"] = pd.NA

    distribucion["zona"] = (
        "Sitio " + distribucion["site_id"].astype(str)
    )

    distribucion = distribucion.sort_values(
        "total_sensores", ascending=False
    ).reset_index(drop=True)

    # Resumen de la cobertura registrada
    total_zonas = distribucion["site_id"].nunique()
    total_equipos = distribucion["total_sensores"].sum()

    if distribucion["total_edificios"].notna().any():
        total_edificios = int(
            distribucion["total_edificios"].sum()
        )
        texto_edificios = formato_numero(total_edificios)
    else:
        texto_edificios = "—"

    k1, k2, k3 = st.columns(3)

    k1.metric("Zonas registradas", formato_numero(total_zonas))
    k2.metric("Sensores registrados", formato_numero(total_equipos))
    k3.metric("Edificios registrados", texto_edificios)

    st.write("")

    with st.container(border=True):
        st.markdown("**Sensores registrados por ubicación**")
        st.caption(
            "Comparación de las zonas según la cantidad de equipos instalados."
        )

        grafico_zonas = distribucion.sort_values(
            "total_sensores", ascending=True
        )

        figura = px.bar(
            grafico_zonas,
            x="total_sensores",
            y="zona",
            orientation="h",
            color="total_sensores",
            color_continuous_scale=[
                "#315A74",
                "#5389C7",
                "#44D7B6",
            ],
            labels={
                "total_sensores": "Cantidad de sensores",
                "zona": "",
            },
            custom_data=["site_id"],
        )

        figura.update_traces(
            marker_line_width=0,
            text=grafico_zonas["total_sensores"],
            textposition="outside",
            hovertemplate=(
                "<b>Sitio %{customdata[0]}</b>"
                "<br>Sensores: %{x:,}"
                "<extra></extra>"
            ),
        )

        figura.update_layout(
            coloraxis_showscale=False,
            bargap=0.28,
            margin=dict(l=15, r=45, t=15, b=35),
        )

        dibujar_grafico(figura, altura=510)

    st.write("")

    # El selector permite revisar una ubicación sin cambiar
    # los filtros generales del resto del dashboard
    zonas_disponibles = sorted(
        distribucion["site_id"].unique().tolist()
    )

    zona_detalle = st.selectbox(
        "Selecciona una zona para ver su información",
        zonas_disponibles,
        index=(
            zonas_disponibles.index(zona)
            if zona in zonas_disponibles
            else 0
        ),
        format_func=lambda valor: f"Sitio {valor}",
        key="zona_detalle",
    )

    fila_zona = distribucion[
        distribucion["site_id"] == zona_detalle
    ].iloc[0]

    sensores_zona = int(fila_zona["total_sensores"])

    edificios_valor = fila_zona["total_edificios"]

    if pd.notna(edificios_valor):
        edificios_zona_total = formato_numero(edificios_valor)
    else:
        edificios_zona_total = "—"

    # Estas lecturas corresponden a la muestra cargada
    # en el panel, no al total histórico de la base
    if not datos.empty and "site_id" in datos.columns:
        datos_zona = datos[
            pd.to_numeric(
                datos["site_id"], errors="coerce"
            ) == zona_detalle
        ].copy()
    else:
        datos_zona = pd.DataFrame()

    with st.container(border=True):
        st.markdown(f"### Detalle del Sitio {zona_detalle}")

        z1, z2, z3 = st.columns(3)

        z1.metric(
            "Sensores",
            formato_numero(sensores_zona),
        )

        z2.metric(
            "Edificios",
            edificios_zona_total,
        )

        z3.metric(
            "Lecturas en la muestra",
            formato_numero(len(datos_zona)),
        )

        st.caption(
            "Los sensores y edificios corresponden al catálogo "
            "registrado. Las lecturas dependen de los filtros "
            "y del límite de consulta del panel principal."
        )

        # Mostramos las categorías de sensores disponibles
        catalogo_detalle = catalogo_zonas[
            catalogo_zonas["site_id"] == zona_detalle
        ].copy()

        if (
            not catalogo_detalle.empty
            and "categoria" in catalogo_detalle.columns
        ):
            resumen_categorias = (
                catalogo_detalle.groupby(
                    "categoria", as_index=False
                )
                .agg(cantidad=("sensor_id", "nunique"))
                .sort_values("cantidad", ascending=False)
            )

                                
            # Corregimos los nombres de las categorías cuando
            # vienen con caracteres mal codificados
            def corregir_nombre(nombre):
                nombre = str(nombre)

                if "Ã" in nombre or "Â" in nombre:
                    try:
                        nombre = nombre.encode("latin1").decode("utf-8")
                    except (UnicodeError, ValueError):
                        pass

                return nombre


            resumen_categorias["categoria"] = (
                resumen_categorias["categoria"]
                .apply(corregir_nombre)
            )

            # Usamos colores suaves y barras más delgadas
            figura_categorias = px.bar(
                resumen_categorias,
                x="categoria",
                y="cantidad",
                color="categoria",
                color_discrete_sequence=[
                    "#44D7B6",
                    "#6C9EFF",
                    "#B9A0F7",
                    "#F4B76A",
                ],
                labels={
                    "categoria": "Tipo de medidor",
                    "cantidad": "Cantidad de sensores",
                },
                text="cantidad",
            )

            figura_categorias.update_traces(
                width=0.38,
                marker_line_width=0,
                textposition="outside",
                textfont=dict(
                    size=13,
                    color="#E8F0F8",
                ),
                hovertemplate=(
                    "<b>%{x}</b>"
                    "<br>Sensores: %{y:,}"
                    "<extra></extra>"
                ),
            )

            figura_categorias.update_layout(
                showlegend=False,
                bargap=0.5,
                height=330,
                margin=dict(l=35, r=25, t=35, b=45),
                xaxis=dict(
                    title="Tipo de medidor",
                    tickfont=dict(size=12),
                    showgrid=False,
                ),
                yaxis=dict(
                    title="Sensores",
                    rangemode="tozero",
                ),
            )

            dibujar_grafico(figura_categorias, altura=330)

    with st.expander("Ver tabla de distribución por zona"):
        tabla_zonas = distribucion[
            [
                "zona",
                "total_sensores",
                "total_edificios",
            ]
        ].rename(
            columns={
                "zona": "Ubicación",
                "total_sensores": "Sensores",
                "total_edificios": "Edificios",
            }
        )

        st.dataframe(
            tabla_zonas,
            hide_index=True,
            width="stretch",
        )

else:
    mensaje_vacio(
        "No se pudo obtener el catálogo de sensores "
        "para mostrar la distribución por zonas."
    )


# -------------------------------------------------------
# Resultados de Hadoop
# Los trabajos Hadoop se ejecutaron fuera de Streamlit
# Aquí leemos los TSV ya exportados y los mostramos como tablas
# Que existan archivos locales NO demuestra que HDFS esté encendido ahora
# -------------------------------------------------------

st.divider()

seccion(
    "Procesamiento con Hadoop",
    "Resultados generados por los trabajos distribuidos del equipo.",
)

ARCHIVOS_HADOOP = {
    "Mediciones por sensor": "q1_mediciones_por_sensor.tsv",
    "Sensor con más datos": "q2_sensor_mas_datos.tsv",
    "Temperatura promedio": "q3_temperatura_promedio.tsv",
    "Eventos por zona": "q4_eventos_por_zona.tsv",
    "Comportamiento por período": "q5_comportamiento_periodo.tsv",
}


@st.cache_data(ttl=120, show_spinner=False)
def leer_hadoop(ruta):
    """Lee los resultados TSV sin depender de Docker."""
    tabla = pd.read_csv(
        ruta,
        sep="\t",
        header=None,
        on_bad_lines="skip",
    )

    tabla.columns = [
        f"Columna {i + 1}"
        for i in range(len(tabla.columns))
    ]

    return tabla


with st.container(border=True):
    disponibles_hadoop = {
        nombre: RUTA_HADOOP / archivo
        for nombre, archivo in ARCHIVOS_HADOOP.items()
        if (RUTA_HADOOP / archivo).is_file()
    }

    if disponibles_hadoop:
        h1, h2 = st.columns([3, 1])

        with h1:
            consulta_hadoop = st.selectbox(
                "Consulta de Hadoop",
                list(disponibles_hadoop),
            )

        with h2:
            st.metric(
                "Resultados disponibles",
                len(disponibles_hadoop),
            )

        ruta = disponibles_hadoop[consulta_hadoop]

        try:
            resultado_hadoop = leer_hadoop(str(ruta))

            st.dataframe(
                resultado_hadoop.head(100),
                hide_index=True,
                width="stretch",
                height=300,
            )

            st.caption(
                f"Archivo: {ruta.name} · "
                "Datos leídos desde los resultados locales."
            )

        except Exception as error:
            st.warning(
                "No se pudo interpretar el resultado seleccionado."
            )
            st.caption(str(error))

    else:
        mensaje_vacio(
            "Todavía no hay archivos TSV disponibles "
            "en hadoop/resultados."
        )


# -------------------------------------------------------
# Resultados de Spark
# Spark produce los resultados analíticos previamente
# El conector enumera archivos y carga una muestra para explorarla
# Si hay columnas numéricas y categóricas, construimos una barra interactiva
# Este código no lanza trabajos de Spark ni recalcula el ETL
# -------------------------------------------------------

st.divider()

seccion(
    "Análisis con Apache Spark",
    "Exploración de los resultados del procesamiento distribuido.",
)

with st.container(border=True):
    try:
        disponibles_spark = list_spark_datasets()

        if disponibles_spark:
            nombres = [
                elemento["nombre"]
                for elemento in disponibles_spark
            ]

            elegido = st.selectbox(
                "Resultado de Spark",
                nombres,
            )

            resultado, origen = load_spark_dataset(
                elegido,
                limit=500,
            )

            resultado = pd.DataFrame(resultado)

            if not resultado.empty:
                numericas = resultado.select_dtypes(
                    include="number"
                ).columns.tolist()

                categoricas = [
                    columna
                    for columna in resultado.columns
                    if columna not in numericas
                ]

                if numericas and categoricas:
                    x1, x2 = st.columns(2)

                    eje_x = x1.selectbox(
                        "Agrupar por",
                        categoricas,
                    )

                    eje_y = x2.selectbox(
                        "Indicador",
                        numericas,
                    )

                    figura = px.bar(
                        resultado.head(40),
                        x=eje_x,
                        y=eje_y,
                        color_discrete_sequence=[AZUL],
                    )

                    dibujar_grafico(figura, altura=350)

                st.dataframe(
                    resultado.head(100),
                    hide_index=True,
                    width="stretch",
                )

                st.caption(f"Origen: {origen}")

            else:
                mensaje_vacio(
                    "El archivo seleccionado no contiene registros."
                )

        else:
            mensaje_vacio(
                "Los resultados de Spark todavía no están "
                "disponibles. Esta sección se habilitará "
                "cuando se agreguen los archivos del equipo."
            )

    except Exception as error:
        st.warning(
            "No se pudieron consultar los resultados de Spark."
        )
        st.caption(str(error))


# -------------------------------------------------------
# Tabla de mediciones
# La paginación muestra 25 filas por página para facilitar
# la inspección de los registros ya consultados
# -------------------------------------------------------

st.divider()

seccion(
    "Detalle de mediciones",
    "Registros obtenidos del motor seleccionado.",
)

with st.container(border=True):
    if not datos.empty:
        tamano_pagina = 25

        total_paginas = max(
            1,
            (len(datos) + tamano_pagina - 1)
            // tamano_pagina,
        )

        t1, t2 = st.columns([3, 1])

        with t1:
            st.caption(
                f"{formato_numero(len(datos))} registros "
                "en la muestra consultada"
            )

        with t2:
            pagina = st.number_input(
                "Página",
                min_value=1,
                max_value=total_paginas,
                value=1,
            )

        indice = (pagina - 1) * tamano_pagina

        st.dataframe(
            datos.iloc[
                indice:indice + tamano_pagina
            ],
            hide_index=True,
            width="stretch",
            height=420,
        )

        st.caption(
            f"Página {pagina} de {total_paginas}"
        )

    else:
        mensaje_vacio(
            "No hay lecturas para los filtros seleccionados."
        )


# -------------------------------------------------------
# estado de conexiones
# Distinguimos conexión real a PostgreSQL/MongoDB de la
# disponibilidad de archivos locales exportados por Hadoop/Spark
# -------------------------------------------------------

st.divider()

seccion(
    "Estado del sistema",
    "Comprobación de las fuentes de datos utilizadas.",
)

with st.expander("Ver diagnóstico de conexiones"):
    for nombre, funcion in [
        ("PostgreSQL", check_pg_connection),
        ("MongoDB", check_mongo_connection),
    ]:
        try:
            estado = funcion()

            if estado.get("ok"):
                st.success(
                    f"{nombre}: conectado"
                )
                st.caption(
                    str(estado.get("detalle", ""))
                )
            else:
                st.warning(
                    f"{nombre}: sin conexión"
                )
                st.caption(
                    str(estado.get("detalle", ""))
                )

        except Exception as error:
            st.warning(
                f"{nombre}: no se pudo comprobar la conexión"
            )
            st.caption(str(error))

    if disponibles_hadoop:
        st.success(
            "Hadoop: resultados locales disponibles"
        )
    else:
        st.warning(
            "Hadoop: no se encontraron resultados locales"
        )

    if "disponibles_spark" in locals() and disponibles_spark:
        st.success(
            "Spark: resultados disponibles"
        )
    else:
        st.info(
            "Spark: esperando archivos de resultados"
        )

st.caption(
    "SmartCity Analytics · PostgreSQL · MongoDB · Hadoop · Spark"
)