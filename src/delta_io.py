from pyspark.sql import DataFrame

from src.bronze.transform import PARTITION_COLUMNS


def write_month(df:DataFrame, path:str, predicate:str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere",predicate)
        .partitionBy(PARTITION_COLUMNS)
        .save(path)
    )