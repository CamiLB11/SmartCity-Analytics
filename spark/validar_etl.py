from config import crear_spark, HDFS_PROCESSED
from pyspark.sql import functions as F
from time import perf_counter


def validar_etl(spark):

    inicio = perf_counter()

    print("\n=== VALIDACION DEL DATASET CONSOLIDADO ===")

    rutas = [
        f"{HDFS_PROCESSED}/lecturas/medidor_{i}"
        for i in range(4)
    ]

    dataframes = [
        spark.read.parquet(ruta)
        for ruta in rutas
    ]

    # Consolidar los cuatro medidores
    df = dataframes[0]

    for datos in dataframes[1:]:
        df = df.unionByName(datos)

    print("\n=== ESQUEMA CONSOLIDADO ===")

    df.printSchema()

    print("\n=== RESUMEN GENERAL ===")

    resumen = df.agg(
        F.count("*").alias("total_registros"),
        F.countDistinct("sensor_id").alias("total_sensores"),
        F.countDistinct("building_id").alias("total_edificios"),
        F.countDistinct("site_id").alias("total_zonas"),
        F.min("fecha").alias("fecha_inicial"),
        F.max("fecha").alias("fecha_final")
    ).first()

    for campo, valor in resumen.asDict().items():
        print(f"{campo}: {valor}")

    total = resumen["total_registros"]
    originales = 20216100

    print("\n=== CALIDAD DE LOS DATOS ===")

    print("Registros originales:", originales)
    print("Registros procesados:", total)
    print("Registros eliminados:", originales - total)

    porcentaje = total / originales * 100

    print(f"Datos conservados: {porcentaje:.2f}%")

    print("\n=== REGISTROS POR MEDIDOR ===")

    df.groupBy(
        "meter",
        "categoria",
        "unidad"
    ).count().orderBy("meter").show(truncate=False)

    print("\n=== REGISTROS POR ANIO ===")

    df.groupBy(
        "anio"
    ).count().orderBy("anio").show(truncate=False)

    print("\n=== REGISTROS POR ZONA ===")

    df.groupBy(
        "site_id",
        "zona"
    ).count().orderBy("site_id").show(30, truncate=False)

    print("\n=== VALIDACION DEL REQUISITO MINIMO ===")

    if total >= 1000000:
        print("REQUISITO CUMPLIDO")
        print("Mas de un millon de registros procesados")
    else:
        print("REQUISITO NO CUMPLIDO")

    duracion = perf_counter() - inicio

    print(f"\nTiempo de validacion: {duracion:.2f} segundos")

    print("\nVALIDACION COMPLETADA CORRECTAMENTE")


if __name__ == "__main__":

    spark = crear_spark()

    try:
        validar_etl(spark)

    finally:
        spark.stop()