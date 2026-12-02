from pyspark.sql import SparkSession

HDFS_BASE = "hdfs://namenode:9000"
HDFS_RAW = f"{HDFS_BASE}/smartcity/raw"
HDFS_PROCESSED = f"{HDFS_BASE}/smartcity/processed"


def crear_spark():

    spark = (
        SparkSession.builder
        .appName("SmartCity Analytics")
        .master("local[2]")
        .config("spark.driver.memory", "1536m")
        .config("spark.sql.shuffle.partitions", "128")
        .config("spark.sql.files.maxPartitionBytes", "16777216")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.defaultFS", HDFS_BASE)
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark