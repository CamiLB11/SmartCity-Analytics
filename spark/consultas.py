import argparse
import csv
import json
import os
from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4
from datetime import date
from time import perf_counter

from config import crear_spark
from datos import cargar_lecturas, aplicar_filtros
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def consulta_1(df):
    return (df.groupBy('sensor_id', 'building_id', 'zona', 'categoria')
            .agg(F.count('*').alias('total_registros'),
                 F.min('fecha').alias('primera_lectura'),
                 F.max('fecha').alias('ultima_lectura'))
            .orderBy(F.desc('total_registros'), 'sensor_id'))


def consulta_2(df):

    umbrales = df.groupBy('meter').agg(
        F.percentile_approx('meter_reading', 0.95, 1000).alias('umbral_p95'))
    eventos = (df.join(F.broadcast(umbrales), 'meter', 'inner')
               .filter(F.col('meter_reading') > F.col('umbral_p95')))
    return (eventos.groupBy('site_id', 'zona', 'categoria', 'unidad', 'umbral_p95')
            .agg(F.count('*').alias('total_eventos'),
                 F.countDistinct('sensor_id').alias('sensores_afectados'),
                 F.round(F.avg('meter_reading'), 2).alias('consumo_promedio'))
            .orderBy(F.desc('total_eventos'), 'site_id', 'categoria'))


def consulta_3(df):
    return (df.groupBy('anio', 'mes', 'categoria', 'unidad')
            .agg(F.count('*').alias('total_registros'),
                 F.round(F.sum('meter_reading'), 2).alias('consumo_total'),
                 F.round(F.avg('meter_reading'), 2).alias('consumo_promedio'),
                 F.round(F.max('meter_reading'), 2).alias('consumo_maximo'),
                 F.round(F.min('meter_reading'), 2).alias('consumo_minimo'))
            .orderBy('anio', 'mes', 'categoria'))


def consulta_4(df):
    validos = (df.dropna(subset=['air_temperature', 'meter_reading'])
               .filter(F.abs(F.col('air_temperature')) != float('inf')))
    return (validos.groupBy('categoria', 'unidad')
            .agg(F.count('*').alias('registros_analizados'),
                 F.round(F.corr('air_temperature', 'meter_reading'), 4).alias('correlacion_pearson'),
                 F.round(F.avg('air_temperature'), 2).alias('temperatura_promedio'),
                 F.round(F.avg('meter_reading'), 2).alias('consumo_promedio'))
            .orderBy('categoria'))


def consulta_5(df):
    resumen = df.groupBy('site_id', 'zona').agg(
        F.count('*').alias('total_registros'),
        F.countDistinct('sensor_id').alias('total_sensores'),
        F.countDistinct('building_id').alias('total_edificios'))
    ventana = Window.orderBy(F.desc('total_registros'))
    return (resumen.withColumn('posicion', F.dense_rank().over(ventana))
            .select('posicion', 'site_id', 'zona', 'total_registros', 'total_sensores', 'total_edificios')
            .orderBy('posicion', 'site_id'))


def consulta_6(df):

    mensual = df.groupBy('anio', 'mes', 'categoria', 'unidad').agg(
        F.count('*').alias('total_registros'), F.avg('meter_reading').alias('promedio'))
    ventana = Window.partitionBy('categoria', 'unidad').orderBy('anio', 'mes')
    mensual = (mensual.withColumn('periodo', F.col('anio') * 12 + F.col('mes'))
               .withColumn('periodo_anterior', F.lag('periodo').over(ventana))
               .withColumn('promedio_anterior', F.lag('promedio').over(ventana)))
    mensual = mensual.withColumn('variacion_pct', F.when(
        (F.col('periodo') - F.col('periodo_anterior') == 1) & (F.col('promedio_anterior') != 0),
        100 * (F.col('promedio') - F.col('promedio_anterior')) / F.col('promedio_anterior')))
    return (mensual.withColumn('tendencia',
                F.when(F.col('variacion_pct').isNull(), 'Sin comparacion')
                 .when(F.col('variacion_pct') > 0, 'Aumento')
                 .when(F.col('variacion_pct') < 0, 'Disminucion').otherwise('Estable'))
            .select('anio', 'mes', 'categoria', 'unidad', 'total_registros',
                    F.round('promedio', 2).alias('consumo_promedio'),
                    F.round('promedio_anterior', 2).alias('promedio_anterior'),
                    F.round('variacion_pct', 2).alias('variacion_pct'), 'tendencia')
            .orderBy('anio', 'mes', 'categoria'))


def consulta_7(df):

    estadisticas = df.groupBy('sensor_id').agg(
        F.count('*').alias('muestras'), F.avg('meter_reading').alias('media'),
        F.stddev_samp('meter_reading').alias('desviacion'))
    estadisticas = estadisticas.filter((F.col('muestras') >= 30) & (F.col('desviacion') > 0))
    lecturas = df.select('sensor_id', 'zona', 'categoria', 'unidad', 'fecha', 'meter_reading')
    return (lecturas.join(F.broadcast(estadisticas), 'sensor_id', 'inner')
            .withColumn('z_score', (F.col('meter_reading') - F.col('media')) / F.col('desviacion'))
            .filter(F.abs(F.col('z_score')) >= 3)
            .orderBy(F.desc(F.abs(F.col('z_score'))), 'sensor_id', 'fecha')
            .select('sensor_id', 'zona', 'categoria', 'unidad', 'fecha', 'meter_reading',
                    F.round('media', 2).alias('media_sensor'),
                    F.round('desviacion', 2).alias('desviacion_sensor'),
                    F.round('z_score', 4).alias('z_score')))


def consulta_8(df):
    return (df.groupBy('categoria', 'unidad', 'primary_use')
            .agg(F.count('*').alias('total_registros'),
                 F.countDistinct('sensor_id').alias('total_sensores'),
                 F.round(F.sum('meter_reading'), 2).alias('consumo_total'),
                 F.round(F.avg('meter_reading'), 2).alias('consumo_promedio'),
                 F.round(F.min('meter_reading'), 2).alias('consumo_minimo'),
                 F.round(F.max('meter_reading'), 2).alias('consumo_maximo'))
            .orderBy('categoria', F.desc('total_registros'), 'primary_use'))


def consulta_9(df, simular=False):

    anual = (df.groupBy('anio', 'categoria', 'unidad')
             .agg(F.count('*').alias('total_registros'),
                  F.sum('meter_reading').alias('consumo_total'),
                  F.avg('meter_reading').alias('consumo_promedio'))
             .withColumn('origen', F.lit('REAL')))
    if simular:

        reales_2017 = anual.filter(F.col('anio') == 2017).select('categoria', 'unidad')
        escenario = (anual.filter(F.col('anio') == 2016)
                     .join(reales_2017, ['categoria', 'unidad'], 'left_anti')
                     .withColumn('anio', F.lit(2017))
                     .withColumn('consumo_total', F.col('consumo_total') * 1.05)
                     .withColumn('consumo_promedio', F.col('consumo_promedio') * 1.05)
                     .withColumn('origen', F.lit('SIMULADO_5_PCT')))
        anual = anual.unionByName(escenario)
    ventana = Window.partitionBy('categoria', 'unidad').orderBy('anio')
    anual = (anual.withColumn('anio_anterior', F.lag('anio').over(ventana))
             .withColumn('origen_anterior', F.lag('origen').over(ventana))
             .withColumn('promedio_anterior', F.lag('consumo_promedio').over(ventana)))
    anual = anual.withColumn('variacion_pct', F.when(
        (F.col('anio') - F.col('anio_anterior') == 1) & (F.col('promedio_anterior') != 0),
        100 * (F.col('consumo_promedio') - F.col('promedio_anterior')) / F.col('promedio_anterior')))
    return (anual.withColumn('estado_comparacion',
                F.when(F.col('variacion_pct').isNull(), 'Sin comparacion disponible')
                 .when((F.col('origen') != 'REAL') | (F.col('origen_anterior') != 'REAL'), 'Escenario simulado')
                 .otherwise('Comparacion real'))
            .select('anio', 'categoria', 'unidad', 'origen', 'total_registros',
                    F.round('consumo_total', 2).alias('consumo_total'),
                    F.round('consumo_promedio', 2).alias('consumo_promedio'),
                    'anio_anterior', 'origen_anterior',
                    F.round('variacion_pct', 2).alias('variacion_pct'), 'estado_comparacion')
            .orderBy('categoria', 'anio'))


def consulta_10(df):

    return (df.groupBy('categoria', 'unidad')
            .agg(F.count('*').alias('total_registros'),
                 F.countDistinct('sensor_id').alias('total_sensores'),
                 F.countDistinct('building_id').alias('total_edificios'),
                 F.countDistinct('site_id').alias('total_zonas'),
                 F.round(F.sum('meter_reading'), 2).alias('consumo_total'),
                 F.round(F.avg('meter_reading'), 2).alias('consumo_promedio'),
                 F.min('fecha').alias('fecha_inicial'), F.max('fecha').alias('fecha_final'))
            .orderBy(F.desc('total_registros'), 'categoria'))


CONSULTAS = {
    1: ('Sensores que generan mas informacion', consulta_1),
    2: ('Distribucion geografica de eventos', consulta_2),
    3: ('Evolucion temporal de las mediciones', consulta_3),
    4: ('Correlacion entre temperatura y consumo', consulta_4),
    5: ('Ranking de zonas', consulta_5),
    6: ('Identificacion de tendencias', consulta_6),
    7: ('Deteccion de anomalias', consulta_7),
    8: ('Agrupacion por categorias', consulta_8),
    9: ('Comparacion historica entre anos', consulta_9),
    10: ('Reporte consolidado', consulta_10),
}


NOMBRES_EXPORTACION = {
    1: 'q1_sensores_activos', 2: 'q2_eventos_por_zona',
    3: 'q3_evolucion_temporal', 4: 'q4_correlaciones',
    5: 'q5_ranking_zonas', 6: 'q6_tendencias', 7: 'q7_anomalias',
    8: 'q8_categorias', 9: 'q9_comparacion_historica',
    10: 'q10_reporte_consolidado',
}


def exportar_resultado(resultado, args):

    carpeta = Path('/app/resultados')
    carpeta.mkdir(parents=True, exist_ok=True)
    filtros = {k: getattr(args, k) for k in (
        'fecha_inicio', 'fecha_fin', 'zona', 'categoria', 'medidor')}
    nombre = NOMBRES_EXPORTACION[args.consulta]
    if args.simular_historico:
        nombre += '_simulado'
    if any(v is not None for v in filtros.values()):
        carpeta = carpeta / 'filtrados' / uuid4().hex
        carpeta.mkdir(parents=True, exist_ok=True)
    destino = carpeta / (nombre + '.csv')
    temporal = carpeta / (nombre + '.' + uuid4().hex + '.tmp')
    inicio = perf_counter()
    filas = 0
    muestra = []
    try:
        with temporal.open('w', encoding='utf-8', newline='') as archivo:
            escritor = csv.writer(archivo)
            escritor.writerow(resultado.columns)
            for fila in resultado.toLocalIterator(prefetchPartitions=False):
                escritor.writerow(list(fila))
                filas += 1
                if len(muestra) < min(args.limite, 100):
                    muestra.append(fila)
        os.replace(temporal, destino)
    finally:
        temporal.unlink(missing_ok=True)
    metadatos = {
        'consulta': args.consulta, 'archivo': destino.name,
        'filas': filas, 'columnas': resultado.schema.jsonValue()['fields'],
        'filtros': filtros, 'simulacion': args.simular_historico,
        'generado_utc': datetime.now(timezone.utc).isoformat(),
        'tiempo_exportacion_segundos': round(perf_counter() - inicio, 2),
    }
    meta = destino.with_suffix('.json')
    tmp_meta = meta.with_suffix('.' + uuid4().hex + '.tmp')
    try:
        tmp_meta.write_text(json.dumps(metadatos, ensure_ascii=False, indent=2), encoding='utf-8')
        os.replace(tmp_meta, meta)
    finally:
        tmp_meta.unlink(missing_ok=True)
    print(f'CSV: {destino} | Filas exportadas: {filas}')
    print(f'Metadatos: {meta}')
    print('Columnas:', ', '.join(resultado.columns))
    print('Muestra (hasta 100 filas):')
    for fila in muestra:
        print(tuple(fila))


def ejecutar_consulta(spark, args):
    inicio = perf_counter()
    print('\nSMARTCITY ANALYTICS - APACHE SPARK')
    print('Cargando datos desde HDFS...')
    df = aplicar_filtros(cargar_lecturas(spark), fecha_inicio=args.fecha_inicio,
                         fecha_fin=args.fecha_fin, zona=args.zona,
                         categoria=args.categoria, medidor=args.medidor)
    nombre, funcion = CONSULTAS[args.consulta]
    print(f'\nCONSULTA {args.consulta}: {nombre}')
    if args.consulta == 9:
        if args.simular_historico:
            print('AVISO: escenario agregado 2017 simulado a partir de 2016 (+5%).')
        else:
            print('Solo datos reales; sin otro ano no existe comparacion interanual.')
        resultado = funcion(df, simular=args.simular_historico)
    else:
        resultado = funcion(df)
    if args.exportar:
        exportar_resultado(resultado, args)
    else:
        resultado.show(args.limite, truncate=False)
    print(f'\nTiempo de ejecucion: {perf_counter() - inicio:.2f} segundos')
    print('CONSULTA COMPLETADA CORRECTAMENTE')


def fecha_iso(valor):
    try:
        return date.fromisoformat(valor).isoformat()
    except ValueError:
        raise argparse.ArgumentTypeError('Use una fecha valida AAAA-MM-DD')


def main():
    parser = argparse.ArgumentParser(description='Consultas analiticas SmartCity')
    parser.add_argument('--consulta', type=int, choices=list(CONSULTAS), required=True)
    parser.add_argument('--fecha-inicio', type=fecha_iso)
    parser.add_argument('--fecha-fin', type=fecha_iso)
    parser.add_argument('--zona', type=int, choices=range(16))
    parser.add_argument('--categoria', type=str)
    parser.add_argument('--medidor', type=int, choices=range(4))
    parser.add_argument('--limite', type=int, default=20)
    parser.add_argument('--exportar', action='store_true', help='Exporta todas las filas a CSV local y metadatos JSON')
    parser.add_argument('--simular-historico', action='store_true',
                        help='Consulta 9: escenario agregado 2017 con +5%% respecto de 2016')
    args = parser.parse_args()
    if args.limite < 1:
        parser.error('--limite debe ser mayor que cero')
    if args.fecha_inicio and args.fecha_fin and args.fecha_inicio > args.fecha_fin:
        parser.error('--fecha-inicio no puede ser posterior a --fecha-fin')
    if args.simular_historico and args.consulta != 9:
        parser.error('--simular-historico solo se admite en la consulta 9')
    if args.simular_historico and (args.fecha_inicio or args.fecha_fin):
        parser.error('La simulacion anual requiere ejecutar sin filtros de fecha')
    spark = crear_spark()
    try:
        ejecutar_consulta(spark, args)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
