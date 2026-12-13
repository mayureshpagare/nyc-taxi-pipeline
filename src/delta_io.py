from pathlib import Path

from pyspark.sql import DataFrame
PARTITION_COLUMNS = ["_source_year","_source_month"]


def write_month(df:DataFrame, path:str | Path, predicate:str, merge_schema: bool = False) -> None:
    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere",predicate)
        .partitionBy(PARTITION_COLUMNS)
    )
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    writer.save(str(path))