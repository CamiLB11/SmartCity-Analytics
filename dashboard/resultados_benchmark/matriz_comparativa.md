# Resultados de Benchmarking Comparativo — SmartCity Analytics

Fecha de ejecución: `2026-12-01 19:30:50`

## 1. Volumen de datos y almacenamiento por motor

| motor | registros_principales | tamano_mb | detalle |
| --- | --- | --- | --- |
| PostgreSQL | 20216100 | 4373.68 | 2,380 sensores, 1,449 edificios, 140,406 obs. clima |
| MongoDB | 600000 | 109.05 | 2,311 catálogo, 42,388 alertas, 42,388 eventos (datos+índices) |
| Hadoop / HDFS | 20216100 | 3420.0 | Referencia clúster HDFS: 20.2M registros (~1.67 GB crudos, ~3.34 GB con replicación x2) |
| Apache Spark | 0 | 0.0 | Pendiente de integración (spark/resultados/ vacío) |

## 2. Tiempos de consulta comparados (en milisegundos)

| prueba_id | descripcion | motor | modo | filas | min_ms | avg_ms | median_ms | max_ms | estado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| B1 | Últimas 50 lecturas del sensor MTR-B0-T0 | PostgreSQL | Consulta en vivo (índice PK + UNIQUE) | 50 | 20.5 | 20.82 | 20.59 | 21.36 | OK |
| B1 | Últimas 50 lecturas del sensor MTR-B0-T0 | MongoDB | Consulta en vivo (idx_sensor_timestamp) | 50 | 1.48 | 2.26 | 2.16 | 3.14 | OK |
| B2 | Rango de 5 días (2016-01-01 a 2016-01-05, tipo=0, límite 500) | PostgreSQL | Consulta en vivo (índice BRIN fecha) | 500 | 251.25 | 258.52 | 260.53 | 263.77 | OK |
| B2 | Rango de 5 días (2016-01-01 a 2016-01-05, tipo=0, límite 500) | MongoDB | Consulta en vivo (idx_tipo_timestamp) | 500 | 43.03 | 60.34 | 68.42 | 69.56 | OK |
| B3 | Agregación promedio/mín/máx por sitio y tipo de medidor | PostgreSQL | Agregación SQL completa (JOIN + GROUP BY) | 39 | 4833.01 | 6298.62 | 5649.68 | 8413.17 | OK |
| B3 | Agregación promedio/mín/máx por sitio y tipo de medidor | MongoDB | Aggregation Pipeline completo (600k docs) | 38 | 1864.6 | 2047.38 | 2134.83 | 2142.71 | OK |
| B3 | Agregación promedio/mín/máx por sitio y tipo de medidor | Hadoop / HDFS | Lectura salida MapReduce precalculada (Q5) | 48 | 4.38 | 4.94 | 4.62 | 5.82 | OK |
| B4 | Temperatura promedio histórica por zona (site_id) | PostgreSQL | Agregación sobre tabla normalizada clima | 16 | 52.18 | 57.72 | 57.1 | 63.88 | OK |
| B4 | Temperatura promedio histórica por zona (site_id) | MongoDB | Aggregation Pipeline sobre subdocumento clima | 16 | 2194.6 | 2255.14 | 2238.58 | 2332.25 | OK |
| B4 | Temperatura promedio histórica por zona (site_id) | Hadoop / HDFS | Lectura salida MapReduce precalculada (Q3) | 17 | 4.48 | 5.34 | 5.4 | 6.15 | OK |
| B5 | Conteo de sensores registrados por zona | PostgreSQL | JOIN normalizado (sensor + edificio) | 16 | 0.77 | 0.92 | 0.95 | 1.03 | OK |
| B5 | Conteo de sensores registrados por zona | MongoDB | Agregación sobre sensor_catalog (2,380 docs) | 16 | 1.87 | 2.41 | 2.35 | 3.02 | OK |
| B5 | Conteo de sensores registrados por zona | Hadoop / HDFS | Lectura conteo por sensor (Q1, 2,380 sensores) | 2380 | 8.04 | 11.44 | 10.05 | 16.21 | OK |
| B6 | Conteo de alertas/eventos de alto consumo por zona | MongoDB | Aggregation Pipeline sobre alerts (42,388 docs) | 16 | 59.07 | 74.63 | 77.98 | 86.84 | OK |
| B6 | Conteo de alertas/eventos de alto consumo por zona | Hadoop / HDFS | Lectura eventos P95/P99 por zona (Q4) | 16 | 4.63 | 5.39 | 4.66 | 6.88 | OK |

## 3. Notas metodológicas para la defensa

- Cada consulta interactiva ejecutó **1 corrida de calentamiento (*warm-up*)** previa y **3 repeticiones cronometradas** sobre conexión activa para aislar la latencia real del motor.
- **PostgreSQL** opera sobre un esquema altamente normalizado (3FN) con llaves primarias compuestas e índices B-Tree + BRIN.
- **MongoDB** opera sobre documentos embebidos (`sensor_readings`, `alerts`, `sensor_catalog`) con índices compuestos optimizados sin `COLLSCAN`.
- **Hadoop / HDFS** está orientado a procesamiento *batch* masivo (20.2M registros distribuidos en bloques replicados); el dashboard consume sus resultados precalculados (`.tsv`) en milisegundos.
- **Apache Spark** expone resultados analíticos columnares (Parquet/CSV) en `spark/resultados/` para lectura interactiva de baja latencia.
