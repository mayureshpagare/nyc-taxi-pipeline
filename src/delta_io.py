from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import layer_path
PARTITION_COLUMNS = ["_source_year","_source_month"]

@dataclass(frozen=True)
class TableRef:
    location:str
    is_path: bool

    def __str__(self):
        return self.location

def table_ref(config:dict, layer:str, table_key:str) -> TableRef:
    name = config["tables"][table_key]
    if config["storage"] == "catalog":
        return TableRef(f"{config['catalog']}.{layer}.{name}", is_path=False)
    return TableRef(str(layer_path(config, layer) / name), is_path=True)

def read_table(spark:SparkSession, ref: TableRef) -> DataFrame:
    if ref.is_path:
        return spark.read.format("delta").load(ref.location)
    return spark.read.table(ref.location)

def table_exists(spark: SparkSession, ref: TableRef) -> bool:
    if ref.is_path:
        return (Path(ref.location) / "_delta_log").exists()
    return spark.catalog.tableExists(ref.location)

def write_month(df:DataFrame, ref:TableRef, predicate:str, merge_schema: bool = False) -> None:
    merge = "true" if merge_schema else "false"
    if ref.is_path:
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere",predicate)
            .option("mergeSchema", merge)
            .partitionBy(PARTITION_COLUMNS)
            .save(ref.location)
        )
    elif table_exists(df.sparkSession, ref):
        df.writeTo(ref.location).option("mergeSchema",merge).overwrite(F.expr(predicate))
    else:
        partitions = [F.col(name) for name in PARTITION_COLUMNS]
        df.writeTo(ref.location).using("delta").partitionedBy(*partitions).create()

def overwrite_table(df: DataFrame, ref: TableRef) -> None:
    if ref.is_path:
        df.write.format("delta").mode("overwrite").save(ref.location)
    else:
        df.writeTo(ref.location).using("delta").createOrReplace()