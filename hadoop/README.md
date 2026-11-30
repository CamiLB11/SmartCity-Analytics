# Módulo Hadoop (HDFS + MapReduce) — SmartCity Analytics

Implementación del repositorio distribuido de datos históricos sobre **Apache Hadoop 3.2.1** con Docker (1 NameNode, 2 DataNodes con factor de replicación 2, ResourceManager y NodeManager).

## Requisitos previos
1. Tener instalado y abierto **Docker Desktop**.
2. Colocar los archivos `trainM0.csv`, `trainM1.csv`, `trainM2.csv` y `trainM3.csv` (~1.67 GB, 20.2M de registros) dentro de `hadoop/data/` (carpeta ignorada en Git).

## 1. Levantar el clúster (2 nodos)
Desde la carpeta `hadoop/`:

```powershell
docker compose up -d
```

Interfaces web de monitoreo:
- **HDFS NameNode / Datanodes:** `http://localhost:9870`
- **YARN ResourceManager (jobs MapReduce):** `http://localhost:8088`

## 2. Cargar datos y demostrar los 6 comandos HDFS
Ejecuta `-mkdir`, `-put`, `-ls`, `-cat`, `-get`, `-rm` y valida la distribución de los 14 bloques replicados en 2 nodos (`hdfs fsck`):

```powershell
docker exec smartcity-namenode bash -c "sed -i 's/\r$//' /scripts/comandos_hdfs.sh && bash /scripts/comandos_hdfs.sh"
```

## 3. Ejecutar las 5 consultas obligatorias (MapReduce / Hadoop Streaming)

```powershell
docker exec smartcity-namenode bash -c "sed -i 's/\r$//' /scripts/consultas_hadoop.sh && bash /scripts/consultas_hadoop.sh"
```

Consultas implementadas:
- **Q1:** Mediciones por sensor (`/smartcity/output/q1_mediciones_por_sensor`)
- **Q2:** Sensor con mayor cantidad de datos (`/smartcity/output/q2_sensor_mas_datos`)
- **Q3:** Temperatura promedio histórica global y por zona (`/smartcity/output/q3_temperatura_promedio`)
- **Q4:** Cantidad de eventos de alto consumo por zona (`/smartcity/output/q4_eventos_por_zona`)
- **Q5:** Comportamiento mensual de sensores por tipo de medidor (`/smartcity/output/q5_comportamiento_periodo`)

## Integración para Spark (Persona 2) y Dashboard (Persona 4)
- **URL HDFS:** `hdfs://namenode:9000` (desde la red Docker `hadoop_default`)
- **Datos crudos en HDFS:** `hdfs://namenode:9000/smartcity/raw/trainM*.csv`
- **Resultados MapReduce en HDFS:** `hdfs://namenode:9000/smartcity/output/`
- **Copia liviana de resultados:** `hadoop/resultados/`

## Detener el clúster

```powershell
docker compose down
```

*(Usar `docker compose down -v` únicamente si se desea borrar los volúmenes de HDFS).*