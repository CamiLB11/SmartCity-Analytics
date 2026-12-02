from config import crear_spark, HDFS_RAW, HDFS_PROCESSED
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    LongType,
    DoubleType,
    StringType
)
from pyspark import StorageLevel
from time import perf_counter


# Esquema de los archivos CSV originales
ESQUEMA = StructType([
    StructField("building_id", IntegerType(), True),
    StructField("meter", IntegerType(), True),
    StructField("meter_reading", DoubleType(), True),
    StructField("site_id", IntegerType(), True),
    StructField("primary_use", StringType(), True),
    StructField("square_feet", LongType(), True),
    StructField("year_built", DoubleType(), True),
    StructField("floor_count", DoubleType(), True),
    StructField("air_temperature", DoubleType(), True),
    StructField("cloud_coverage", DoubleType(), True),
    StructField("dew_temperature", DoubleType(), True),
    StructField("precip_depth_1_hr", DoubleType(), True),
    StructField("sea_level_pressure", DoubleType(), True),
    StructField("wind_direction", DoubleType(), True),
    StructField("wind_speed", DoubleType(), True),
    StructField("unixtimestamp", LongType(), True)
])


def extraer_datos(spark):

    print("\n=== 1. EXTRACCION DE DATOS ===")

    df = (
        spark.read
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "PERMISSIVE")
        .schema(ESQUEMA)
        .csv(f"{HDFS_RAW}/trainM*.csv")
    )

    print("Datos cargados desde HDFS")
    print("Particiones de entrada:", df.rdd.getNumPartitions())

    df.printSchema()

    return df


def transformar_datos(df):

    print("\n=== 2. TRANSFORMACION DE DATOS ===")

    # Eliminar registros sin campos indispensables
    df = df.dropna(subset=[
        "building_id",
        "meter",
        "meter_reading",
        "site_id",
        "unixtimestamp"
    ])

    # Conservar solamente mediciones validas
    df = df.filter(
        (F.col("building_id") >= 0) &
        (F.col("site_id") >= 0) &
        (F.col("meter_reading") >= 0) &
        (~F.isnan("meter_reading")) &
        (F.col("meter_reading") != float("inf")) &
        (F.col("meter").isin(0, 1, 2, 3)) &
        (F.col("unixtimestamp") > 0)
    )

    # Eliminar filas completamente duplicadas
    df = df.dropDuplicates()

    # Convertir columnas numericas
    df = (
        df.withColumn(
            "year_built",
            F.col("year_built").cast("int")
        )
        .withColumn(
            "floor_count",
            F.col("floor_count").cast("int")
        )
    )

    # Identificador unico del medidor
    df = df.withColumn(
        "sensor_id",
        F.concat_ws("_", "building_id", "meter")
    )

    # Identificador de zona
    df = df.withColumn(
        "zona",
        F.concat(F.lit("site_"), F.col("site_id"))
    )

    # Conversion de fecha Unix
    df = df.withColumn(
        "fecha",
        F.to_timestamp(F.from_unixtime("unixtimestamp"))
    )

    # Columnas para analisis temporal
    df = (
        df.withColumn("anio", F.year("fecha"))
        .withColumn("mes", F.month("fecha"))
        .withColumn("dia", F.dayofmonth("fecha"))
        .withColumn("hora", F.hour("fecha"))
        .withColumn("dia_semana", F.dayofweek("fecha"))
    )

    # Clasificacion de medidores
    df = df.withColumn(
        "categoria",
        F.when(F.col("meter") == 0, "Electricidad")
        .when(F.col("meter") == 1, "Agua helada")
        .when(F.col("meter") == 2, "Vapor")
        .when(F.col("meter") == 3, "Agua caliente")
    )

    # Unidades de medicion segun el modelo del equipo
    df = df.withColumn(
        "unidad",
        F.when(F.col("meter") == 0, "kWh")
        .when(F.col("meter") == 1, "ton-hours")
        .when(F.col("meter") == 2, "lb")
        .when(F.col("meter") == 3, "kBtu")
    )

    print("Transformaciones definidas correctamente")

    return df


def cargar_datos(df):

    print("\n=== 3. CARGA DE DATOS ===")

    ruta = f"{HDFS_PROCESSED}/lecturas"

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("anio", "meter")
        .parquet(ruta)
    )

    print("Datos guardados en:", ruta)


def ejecutar_etl(spark):

    inicio = perf_counter()

    originales = extraer_datos(spark)

    total_original = originales.count()

    print("Registros originales:", total_original)

    limpios = transformar_datos(originales)

    # Utilizar disco para evitar saturar la memoria RAM
    limpios.persist(StorageLevel.DISK_ONLY)

    try:

        total_limpio = limpios.count()

        if total_limpio == 0:
            raise ValueError("No existen registros validos")

        cargar_datos(limpios)

        print("\n=== 4. RESULTADOS DEL ETL ===")

        print("Registros originales:", total_original)
        print("Registros procesados:", total_limpio)
        print("Registros eliminados:", total_original - total_limpio)

        porcentaje = (total_limpio / total_original) * 100

        print(f"Datos conservados: {porcentaje:.2f}%")

        print("\n=== DISTRIBUCION POR MEDIDOR ===")

        (
            limpios.groupBy("categoria", "unidad")
            .count()
            .orderBy("categoria")
            .show(truncate=False)
        )

        print("\n=== PERIODO DE LOS DATOS ===")

        limpios.agg(
            F.min("fecha").alias("fecha_inicial"),
            F.max("fecha").alias("fecha_final")
        ).show(truncate=False)

        print("\n=== MUESTRA DE DATOS PROCESADOS ===")

        limpios.select(
            "sensor_id",
            "zona",
            "categoria",
            "meter_reading",
            "unidad",
            "air_temperature",
            "fecha"
        ).show(10, truncate=False)

        duracion = perf_counter() - inicio

        print(f"\nTiempo total del ETL: {duracion:.2f} segundos")
        print("PIPELINE ETL COMPLETADO CORRECTAMENTE")

    finally:

        limpios.unpersist()


if __name__ == "__main__":

    spark = crear_spark()

    try:

        ejecutar_etl(spark)

    finally:

        spark.stop()