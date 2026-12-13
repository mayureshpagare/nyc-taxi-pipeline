import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

DEFAULT_DRIVER_MEMORY = '4g'

def get_spark(app_name:str) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory",os.environ.get("SPARK_DRIVER_MEMORY", DEFAULT_DRIVER_MEMORY))
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone","UTC")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()