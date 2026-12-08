from pathlib import Path

from pyspark.sql import DataFrame
PARTITION_COLUMNS = ["_source_year","_source_month"]


def write_month(df:DataFrame, path:str | Path, predicate:str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere",predicate)
        .partitionBy(PARTITION_COLUMNS)
        .save(str(path))
    )