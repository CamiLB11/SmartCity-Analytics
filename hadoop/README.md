# Módulo Hadoop (HDFS + MapReduce) — SmartCity Analytics

Implementación del repositorio distribuido de datos históricos sobre **Apache Hadoop 3.2.1** con Docker (1 NameNode, 2 DataNodes con factor de replicación 2, ResourceManager y NodeManager con Python 3 para Hadoop Streaming).

## Estructura del módulo

```text
hadoop/
├── Dockerfile.nodemanager     # Agrega Python 3 al contenedor NodeManager
├── docker-compose.yml         # Clúster Hadoop (2 DataNodes + YARN)
├── hadoop.env                 # Configuración HDFS (replicación = 2) y YARN
├── resultados/                # Copia liviana de resultados (.tsv) y evidencia fsck
└── scripts/
    ├── comandos_hdfs.sh       # Carga de CSV y demostración de 6 comandos HDFS + fsck
    ├── consultas_hadoop.sh    # Orquestador de los 5 jobs MapReduce en YARN
    └── mapreduce/             # Mappers y reducers en Python 3 (q1 a q5)
```

## Requisitos previos
1. Tener instalado y abierto **Docker Desktop** con al menos **5 GB libres** en el disco donde Docker guarda sus volúmenes (los ~1.67 GB de entrada ocupan ~3.34 GB en HDFS con replicación 2).
2. Colocar `trainM0.csv`, `trainM1.csv`, `trainM2.csv` y `trainM3.csv` (~1.67 GB, 20.2M de registros) dentro de `hadoop/data/` (carpeta ignorada en Git).

## 1. Levantar el clúster (2 nodos)
Desde la carpeta `hadoop/`:

```powershell
docker compose up -d --build
```

Interfaces web de monitoreo:
- **HDFS NameNode / Datanodes:** `http://localhost:9870`
- **YARN ResourceManager (jobs MapReduce):** `http://localhost:8088`

## 2. Cargar datos y demostrar los 6 comandos HDFS
Ejecuta `-mkdir`, `-put`, `-ls`, `-cat`, `-get`, `-rm` y valida la distribución de los 14 bloques replicados en 2 nodos (`hdfs fsck`):

```powershell
docker exec smartcity-namenode bash -c "sed -i 's/\r$//' /scripts/comandos_hdfs.sh && bash /scripts/comandos_hdfs.sh"
```

## 3. Ejecutar las 5 consultas obligatorias (MapReduce en Python)

```powershell
docker exec smartcity-namenode bash -c "sed -i 's/\r$//' /scripts/consultas_hadoop.sh /scripts/mapreduce/*.py && bash /scripts/consultas_hadoop.sh"
```

Consultas implementadas en `scripts/mapreduce/`:
- **Q1:** Mediciones por sensor (`/smartcity/output/q1_mediciones_por_sensor`)
- **Q2:** Sensor con mayor cantidad de datos (`/smartcity/output/q2_sensor_mas_datos`)
- **Q3:** Temperatura promedio histórica global y por zona (`/smartcity/output/q3_temperatura_promedio`)
- **Q4:** Cantidad de eventos de alto consumo por zona con umbrales P95/P99 (`/smartcity/output/q4_eventos_por_zona`)
- **Q5:** Comportamiento mensual de sensores por tipo de medidor (`/smartcity/output/q5_comportamiento_periodo`). Por defecto analiza todo 2016; el rango puede ajustarse pasando las variables Unix `PERIODO_INICIO` y `PERIODO_FIN`.

## Integración para Spark y Dashboard
- **URL HDFS (red Docker `hadoop_default`):** `hdfs://namenode:9000`
- **Datos crudos en HDFS:** `hdfs://namenode:9000/smartcity/raw/trainM*.csv`
- **Resultados MapReduce en HDFS:** `hdfs://namenode:9000/smartcity/output/`
- **Resultados exportados para referencia:** `hadoop/resultados/`

## Detener el clúster

```powershell
docker compose down
```

*(Usar `docker compose down -v` únicamente si se desea borrar los volúmenes de HDFS).*