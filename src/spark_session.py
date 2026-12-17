import os
import sys

from pyspark.sql import DataFrame, SparkSession

DEFAULT_DRIVER_MEMORY = '4g'

def _is_managed(config:dict) -> bool:
    return config["storage"] == "catalog"

def get_spark(app_name:str, config:dict) -> SparkSession:
    if _is_managed(config):
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark

    from delta import configure_spark_with_delta_pip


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

def stop_spark(spark: SparkSession, config:dict) -> None:
    if not _is_managed(config): spark.stop()

def cache_if_local(df: DataFrame, config:dict) -> DataFrame:
    """Serverless supports cache() only as a preview, so skip it there. Same results, more recomputation."""
    return df if _is_managed(config) else df.cache()