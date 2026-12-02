from config import HDFS_PROCESSED
from pyspark.sql import functions as F


def cargar_lecturas(spark):

    rutas = [
        f"{HDFS_PROCESSED}/lecturas/medidor_{i}"
        for i in range(4)
    ]

    dataframes = [
        spark.read.parquet(ruta)
        for ruta in rutas
    ]

    df = dataframes[0]

    for datos in dataframes[1:]:
        df = df.unionByName(datos)

    return df


def aplicar_filtros(
    df,
    fecha_inicio=None,
    fecha_fin=None,
    zona=None,
    categoria=None,
    medidor=None
):

    if fecha_inicio is not None:
        df = df.filter(
            F.to_date("fecha") >= F.lit(fecha_inicio).cast("date")
        )

    if fecha_fin is not None:
        df = df.filter(
            F.to_date("fecha") <= F.lit(fecha_fin).cast("date")
        )

    if zona is not None:
        df = df.filter(
            F.col("site_id") == int(zona)
        )

    if categoria is not None:
        df = df.filter(
            F.col("categoria") == categoria
        )

    if medidor is not None:
        df = df.filter(
            F.col("meter") == int(medidor)
        )

    return df