from config import crear_spark, HDFS_BASE

spark = crear_spark()

try:

    print("\n=== PRUEBA DE APACHE SPARK ===")

    print("Version de Spark:", spark.version)

    # Prueba de procesamiento
    datos = spark.range(1, 11)

    datos.show()

    print("Total de registros:", datos.count())

    # Prueba de conexion con HDFS
    print("\n=== PRUEBA DE CONEXION CON HADOOP ===")

    ruta = f"{HDFS_BASE}/smartcity/prueba_spark"

    # Escribir datos en HDFS
    datos.write.mode("overwrite").parquet(ruta)

    print("Escritura en HDFS exitosa")

    # Leer datos desde HDFS
    resultado = spark.read.parquet(ruta)

    resultado.show()

    assert resultado.count() == 10

    print("Lectura desde HDFS exitosa")

    print("\nCONEXION SPARK-HADOOP EXITOSA")

finally:

    spark.stop()