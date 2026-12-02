# Integración Spark — Dashboard

Datos procesados: `hdfs://namenode:9000/smartcity/processed/lecturas/medidor_0` a `medidor_3` (leer cada ruta Parquet y combinar con `unionByName`, como en `datos.py`). Desde la red Docker `hadoop_default`. Datos validados: 20.216.100 lecturas de 2016, 2.380 sensores, 1.449 edificios y 16 zonas.

## Generar resultados

Copiar `consultas.py` y `actualizar_resultados.ps1` a `spark/`. Con Hadoop y Spark iniciados, desde PowerShell en esa carpeta ejecutar `powershell -ExecutionPolicy Bypass -File .\actualizar_resultados.ps1`. Los CSV UTF-8 con encabezados y JSON con esquema, filtros, conteo y fecha UTC quedan en `spark/resultados/`. `--limite` limita solo la muestra, no el CSV. Las ejecuciones filtradas van a `resultados/filtrados/<id>/` para no sobrescribir la salida general. Cada CSV se reemplaza tras terminar su escritura; el conjunto de diez no es una transacción, por lo que debe esperarse al final del script antes de publicar. Si falla, detener y revisar: algunos archivos pueden pertenecer a una ejecución previa. No se requiere instalar bibliotecas nuevas.

## Columnas de salida

### Q1 — `q1_sensores_activos.csv`

`sensor_id`, `building_id`, `zona`, `categoria`, `total_registros`, `primera_lectura`, `ultima_lectura`

### Q2 — `q2_eventos_por_zona.csv`

`site_id`, `zona`, `categoria`, `unidad`, `umbral_p95`, `total_eventos`, `sensores_afectados`, `consumo_promedio`

### Q3 — `q3_evolucion_temporal.csv`

`anio`, `mes`, `categoria`, `unidad`, `total_registros`, `consumo_total`, `consumo_promedio`, `consumo_maximo`, `consumo_minimo`

### Q4 — `q4_correlaciones.csv`

`categoria`, `unidad`, `registros_analizados`, `correlacion_pearson`, `temperatura_promedio`, `consumo_promedio`

### Q5 — `q5_ranking_zonas.csv`

`posicion`, `site_id`, `zona`, `total_registros`, `total_sensores`, `total_edificios`

### Q6 — `q6_tendencias.csv`

`anio`, `mes`, `categoria`, `unidad`, `total_registros`, `consumo_promedio`, `promedio_anterior`, `variacion_pct`, `tendencia`

### Q7 — `q7_anomalias.csv`

`sensor_id`, `zona`, `categoria`, `unidad`, `fecha`, `meter_reading`, `media_sensor`, `desviacion_sensor`, `z_score`

### Q8 — `q8_categorias.csv`

`categoria`, `unidad`, `primary_use`, `total_registros`, `total_sensores`, `consumo_total`, `consumo_promedio`, `consumo_minimo`, `consumo_maximo`

### Q9 — `q9_comparacion_historica.csv`

`anio`, `categoria`, `unidad`, `origen`, `total_registros`, `consumo_total`, `consumo_promedio`, `anio_anterior`, `origen_anterior`, `variacion_pct`, `estado_comparacion`

### Q10 — `q10_reporte_consolidado.csv`

`categoria`, `unidad`, `total_registros`, `total_sensores`, `total_edificios`, `total_zonas`, `consumo_total`, `consumo_promedio`, `fecha_inicial`, `fecha_final`

## Gráfico analítico recomendado

Q6: gráfico de líneas, eje X año/mes, eje Y `variacion_pct`, serie por `categoria`. Enero carece de período anterior (campo vacío); no convertirlo a cero. Alternativa Q4: barras de `correlacion_pearson` por categoría, escala -1 a 1. Q7: dispersión de fecha y z_score o conteo de anomalías por zona/categoría; contiene solo anomalías, no la serie normal. Q2 usa P95 por medidor sobre los datos filtrados, Q7 usa |z| >= 3 y al menos 30 muestras por sensor. No son límites oficiales. No sumar consumos con unidades diferentes; site_id identifica zonas sin coordenadas verificadas. Las unidades proceden del modelo actual y deben contrastarse con la fuente.

## Actualización

Si cambian los CSV, primero actualizar los archivos crudos en HDFS mediante el módulo Hadoop. Luego ejecutar `powershell -ExecutionPolicy Bypass -File .\actualizar_resultados.ps1 -ReprocesarETL`. Esto vuelve a procesar los cuatro medidores (sobrescribe sus Parquet) y exporta las diez consultas secuencialmente. Si los Parquet ya están actualizados, omitir `-ReprocesarETL`. No hay streaming ni actualización automática programada. El Dashboard debe releer los CSV tras terminar la ejecución. Los archivos generales son resultados estáticos; para filtros dinámicos que requieren recalcular estadísticas, ejecutar las funciones de Spark con filtros sobre los Parquet, no simplemente filtrar los agregados. Q9 real contiene solo 2016; `-SimularHistorico` añade un CSV separado de escenario 2017 (+5%), no datos observados. No mezclarlo con el resultado real.

## Estado

Código revisado sintácticamente; exportaciones pendientes de ejecutar en el entorno Docker del proyecto. No se incluyen resultados numéricos inventados. Los CSV completos de anomalías pueden ser grandes; compartirlos fuera de Git si exceden los límites del repositorio.
