"""Entry point: python -m src.silver --year 2024 --month 1"""

import argparse
import logging
from operator import ge
import re
import sys

from pandas import isnull
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.bronze.transform import PARTITION_COLUMNS, month_predicate
from src.common import layer_path, load_config
from src.silver.transform import (
    DROP_REASON,
    DUPLICATE_RULE,
    RULE_ORDER,
    add_trip_durations,
    flag_invalid_rows,
    remove_duplicates,
    standardise
)

from src.spark_session import get_spark

log = logging.getLogger("silver")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Clean one month of Bronze into Silver Delta table")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required= True, choices=range(1,13))
    return parser.parse_args()

def write_month(df: DataFrame, path:str, predicate:str) -> None:
    """Idempotent: Replace only this month's partition (same pattern as Bronze)"""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere",predicate)
        .partitionBy(PARTITION_COLUMNS)
        .save(path)
    )

def rule_counts_frame(spark:SparkSession, counts:dict, bronze_rows:int, year:int, month:int) -> DataFrame:
    """One row per rule for this month, ready for the README's 'Rows Dropped' table"""
    rows = [
        (year, month, order, rule, counts.get(rule,0), round(100.0 * counts.get(rule,0)/bronze_rows,4))
        for order,rule in enumerate(RULE_ORDER, start=1)
    ]
    schema = "_source_year INT, _source_month INT, rule_order INT, rule STRING, rows_dropped LONG, pct_of_month DOUBLE"
    return spark.createDataFrame(rows,schema).withColumn("computed_at",F.current_timestamp())

def main() -> int:
    logging.basicConfig(level=logging.INFO, format = "%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()
    config = load_config()
    tables = config["tables"]

    bronze_table = str(layer_path(config, "bronze") / tables["bronze"])
    silver_table = str(layer_path(config, "silver") / tables["silver"])
    counts_table = str(layer_path(config, "silver") / tables["silver_rule_counts"]) 
    predicate = month_predicate(args.year, args.month)

    spark = get_spark("silver")
    try:
        bronze = spark.read.format("delta").load(bronze_table).where(predicate)

        flagged = flag_invalid_rows(standardise(bronze)).cache()
        bronze_rows = flagged.count()
        if bronze_rows == 0:
            log.error("No Bronze rows for %s - run: python -m src.bronze --year %s --month %s",predicate, args.year, args.month)
            return 2
        counts = {
            row[DROP_REASON]:row["count"]
            for row in flagged.where(F.col(DROP_REASON).isNotNull()).groupBy(DROP_REASON).count().collect()
        }

        valid = flagged.where(F.col(DROP_REASON).isNull()).drop(DROP_REASON)
        valid_rows = valid.count()
        silver = add_trip_durations(remove_duplicates(valid))
        silver_rows = silver.count()
        counts[DUPLICATE_RULE] = valid_rows - silver_rows

        for rule in RULE_ORDER:
            dropped = counts.get(rule,0)
            log.info("rule %-26s dropped %9s rows (%.4f%%)",rule, dropped, 100.0* dropped/ bronze_rows)

        total_dropped = sum(counts.values())
        if bronze_rows != silver_rows + total_dropped:
            log.error("Reconciliation failed : bronze=%s silver=%s dropped=%s",bronze_rows,silver_rows,total_dropped)
            return 1
        write_month(silver,silver_table,predicate)
        write_month(rule_counts_frame(spark,counts,bronze_rows, args.year, args.month), counts_table, predicate)

        written = spark.read.format("delta").load(silver_table).where(predicate)

        checks = written.agg(
            F.count("*").alias("rows"),
            F.count_if(F.col("trip_duration_min").isNull()).alias("null_duration"),
            F.count_if(F.col("trip_duration_min") < 0).alias("negative_duration")
        ).first()

        if checks["rows"] != silver_rows or checks["null_duration"] or checks["negative_duration"]:
            log.error("Silver assertions failed: %s (expected rows = %s)",checks.asDict(),silver_rows)
            return 1

        log.info("Silver %s-%02d OK: bronze=%s silver=%s dropped = %s",args.year,args.month,bronze_rows,silver_rows, total_dropped)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())