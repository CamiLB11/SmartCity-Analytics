import argparse
from time import perf_counter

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


# Esquema original de los CSV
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


MEDIDORES = {
    0: ("Electricidad", "kWh"),
    1: ("Agua helada", "ton-hours"),
    2: ("Vapor", "lb"),
    3: ("Agua caliente", "kBtu")
}


def extraer_datos(spark, medidor):

    archivo = f"trainM{medidor}.csv"

    print(f"\nExtrayendo: {archivo}")

    df = (
        spark.read
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "PERMISSIVE")
        .schema(ESQUEMA)
        .csv(f"{HDFS_RAW}/{archivo}")
    )

    print("Particiones de entrada:",
          df.rdd.getNumPartitions())

    return df


def transformar_datos(df, medidor):

    print("\nLimpiando y transformando registros")

    categoria, unidad = MEDIDORES[medidor]

    df = df.dropna(subset=[
        "building_id",
        "site_id",
        "meter",
        "meter_reading",
        "unixtimestamp"
    ])

    df = df.filter(
        (F.col("building_id") >= 0) &
        (F.col("site_id") >= 0) &
        (F.col("meter") == medidor) &
        (F.col("meter_reading") >= 0) &
        (~F.isnan("meter_reading")) &
        (F.col("meter_reading") != float("inf")) &
        (F.col("unixtimestamp") > 0)
    )

    # Eliminar duplicados exactos
    df = df.dropDuplicates()

    df = (
        df.withColumn(
            "year_built",
            F.col("year_built").cast("int")
        )
        .withColumn(
            "floor_count",
            F.col("floor_count").cast("int")
        )
        .withColumn(
            "sensor_id",
            F.concat_ws("_", "building_id", "meter")
        )
        .withColumn(
            "zona",
            F.concat(F.lit("site_"), F.col("site_id"))
        )
        .withColumn(
            "fecha",
            F.to_timestamp(
                F.from_unixtime("unixtimestamp")
            )
        )
        .withColumn("anio", F.year("fecha"))
        .withColumn("mes", F.month("fecha"))
        .withColumn("dia", F.dayofmonth("fecha"))
        .withColumn("hora", F.hour("fecha"))
        .withColumn(
            "dia_semana",
            F.dayofweek("fecha")
        )
        .withColumn("categoria", F.lit(categoria))
        .withColumn("unidad", F.lit(unidad))
    )

    return df


def procesar_medidor(spark, medidor):

    inicio = perf_counter()

    print("\n====================================")
    print(f"PROCESANDO MEDIDOR {medidor}")
    print("====================================")

    originales = extraer_datos(spark, medidor)

    total_original = originales.count()

    print("Registros originales:", total_original)

    limpios = transformar_datos(originales, medidor)

    ruta = (
        f"{HDFS_PROCESSED}/lecturas/"
        f"medidor_{medidor}"
    )

    print("\nGuardando datos en HDFS")

    (
        limpios.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("anio")
        .parquet(ruta)
    )

    print("Datos guardados correctamente")

    # Leer el resultado almacenado sin repetir
    # las transformaciones anteriores
    resultado = spark.read.parquet(ruta)

    total_limpio = resultado.count()

    if total_limpio == 0:
        raise ValueError("No se generaron registros validos")

    eliminados = total_original - total_limpio

    print("\n=== RESULTADOS DEL MEDIDOR ===")

    print("Medidor:", medidor)
    print("Registros originales:", total_original)
    print("Registros procesados:", total_limpio)
    print("Registros eliminados:", eliminados)

    if total_original > 0:
        porcentaje = total_limpio / total_original * 100
        print(f"Datos conservados: {porcentaje:.2f}%")

    resultado.agg(
        F.min("fecha").alias("fecha_inicial"),
        F.max("fecha").alias("fecha_final")
    ).show(truncate=False)

    resultado.select(
        "sensor_id",
        "zona",
        "categoria",
        "meter_reading",
        "unidad",
        "fecha"
    ).show(5, truncate=False)

    duracion = perf_counter() - inicio

    print(f"Tiempo de procesamiento: {duracion:.2f} segundos")

    print(f"MEDIDOR {medidor} COMPLETADO CORRECTAMENTE")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--meter",
        type=int,
        choices=[0, 1, 2, 3],
        required=True
    )

    args = parser.parse_args()

    spark = crear_spark()

    try:

        procesar_medidor(spark, args.meter)

    finally:

        spark.stop()