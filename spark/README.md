# Módulo Spark (ETL + Análisis de Datos) — SmartCity Analytics

Procesamiento y análisis de datos históricos con **Apache Spark 3.5.3**, PySpark, Python 3.11 y Java 17 sobre Docker, integrado con Hadoop HDFS.

## Estructura del módulo

```text
spark/
├── Dockerfile           # Entorno de ejecución
├── docker-compose.yml   # Contenedor Spark y red Hadoop
├── requirements.txt     # Dependencias
├── config.py            # Configuración Spark y HDFS
├── test_conexion.py     # Prueba de conexión con HDFS
├── etl.py               # Pipeline ETL por medidor
├── validar_etl.py       # Validación de datos procesados
├── datos.py             # Carga de datos y filtros
├── consultas.py         # 10 consultas analíticas
└── README.md
```

## Requisitos previos

- Docker Desktop en ejecución (WSL 2 en Windows).
- Clúster Hadoop activo y los cuatro archivos `trainM*.csv` cargados en `/smartcity/raw/`.

## 1. Levantar Spark

Desde `spark/`:

```powershell
docker compose up -d --build
docker exec smartcity-spark python -u /app/test_conexion.py
```

**Spark UI:** `http://localhost:4040` (durante la ejecución de una aplicación).

## 2. Ejecutar el ETL

Limpia y transforma los registros, elimina duplicados exactos y almacena los resultados en Parquet con compresión Snappy, separados por medidor y año.

```powershell
foreach ($i in 3,2,1,0) {
    docker exec -e PYSPARK_SUBMIT_ARGS="--driver-memory 1536m pyspark-shell" smartcity-spark python -u /app/etl.py --meter $i
    if ($LASTEXITCODE -ne 0) { break }
}
```

Validar los resultados:

```powershell
docker exec -e PYSPARK_SUBMIT_ARGS="--driver-memory 1536m pyspark-shell" smartcity-spark python -u /app/validar_etl.py
```

**Resultados:** 20.216.100 registros conservados (100 %), 2.380 sensores, 1.449 edificios y 16 zonas. El almacenamiento pasó de aproximadamente 1,6 GiB en CSV a 407,1 MiB en Parquet (reducción cercana al 74 %).

## 3. Ejecutar las 10 consultas

```powershell
docker exec -e PYSPARK_SUBMIT_ARGS="--driver-memory 1536m pyspark-shell" smartcity-spark python -u /app/consultas.py --consulta 1
```

- **Q1:** Sensores con mayor cantidad de registros.
- **Q2:** Eventos de alto consumo por zona (P95).
- **Q3:** Evolución mensual del consumo.
- **Q4:** Correlación entre temperatura y consumo.
- **Q5:** Ranking de zonas por actividad.
- **Q6:** Tendencias y variaciones mensuales.
- **Q7:** Anomalías mediante Z-score por sensor.
- **Q8:** Agrupación por categoría y uso del edificio.
- **Q9:** Comparación histórica entre años.
- **Q10:** Reporte consolidado por categoría.

Filtros disponibles: `--zona`, `--medidor`, `--categoria`, `--fecha-inicio`, `--fecha-fin` y `--limite`.

**Nota:** Los datos reales corresponden a 2016. Q9 admite `--simular-historico` (sin filtros de fecha) para generar un escenario agregado de 2017 con un incremento hipotético del 5 %, no mediciones reales.

## Integración con Hadoop y Dashboard

- **URL HDFS:** `hdfs://namenode:9000` (red `hadoop_default`).
- **Datos crudos:** `/smartcity/raw/trainM*.csv`.
- **Datos procesados:** `/smartcity/processed/lecturas/medidor_0` a `medidor_3`.
- **Funciones analíticas:** `consultas.py`, disponibles para integración con el Dashboard.

**Configuración actual:** Spark en modo `local[2]`, driver de 1536 MiB, 128 particiones de shuffle y particiones de lectura de 16 MiB. ETL y Q1 con filtros validados; pendientes las pruebas de Q2–Q10, ejecución con workers, comparativas de rendimiento e integración final con el Dashboard.

## Detener Spark

```powershell
docker compose down
```

Los datos permanecen en HDFS.
