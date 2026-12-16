"""Entry point: python -m src.silver --year 2024 --month 1"""

import argparse
import logging
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.bronze.transform import month_predicate
from src.common import add_env_argument, layer_path, load_config
from src.delta_io import read_table, table_exists, table_ref, write_month
from src.silver.zones import add_zone_names, assert_unique_key
from src.silver.transform import (
    DROP_REASON,
    DUPLICATE_RULE,
    FLAG_COLUMNS,
    RULE_ORDER,
    add_trip_durations,
    add_quality_flags,
    flag_invalid_rows,
    remove_duplicates,
    standardise
)

from src.spark_session import cache_if_local, get_spark, stop_spark

log = logging.getLogger("silver")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Clean one month of Bronze into Silver Delta table")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required= True, choices=range(1,13))
    add_env_argument(parser)
    return parser.parse_args()

def rule_counts_frame(spark:SparkSession, dropped:dict, flagged:dict, bronze_rows:int, year:int, month:int) -> DataFrame:
    """One row per rule for this month, ready for the README's 'Rows Dropped' table"""
    entries = [("drop", rule, dropped.get(rule,0)) for rule in RULE_ORDER]
    entries += [("flag",flag,flagged[flag]) for flag in FLAG_COLUMNS]
    rows = [
        (year, month, order, action, rule, count, round(100.0 * count/bronze_rows,4))
        for order,(action, rule, count) in enumerate(entries, start=1)
    ]
    schema = "_source_year INT, _source_month INT, rule_order INT, action STRING, rule STRING, rows_affected LONG, pct_of_month DOUBLE"
    return spark.createDataFrame(rows,schema).withColumn("computed_at",F.current_timestamp())

def main() -> int:
    logging.basicConfig(level=logging.INFO, format = "%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()
    config = load_config(args.env)
    silver_config = config["silver"]

    bronze_table = table_ref(config, "bronze", "bronze")
    silver_table = table_ref(config, "silver", "silver")
    counts_table = table_ref(config, "silver", "silver_rule_counts") 
    zones_table = table_ref(config, "silver", "silver_zones")
    predicate = month_predicate(args.year, args.month)

    spark = get_spark("silver",config)
    try:
        if not table_exists(spark, zones_table):
            log.error("Zones table not found : %s - run: python -m src.ingest.zones then python -m src.silver.zones", zones_table)
            return 2
        zones = read_table(spark, zones_table)
        assert_unique_key(zones)
        bronze = read_table(spark, bronze_table).where(predicate)

        labelled = cache_if_local(flag_invalid_rows(standardise(bronze)), config)
        bronze_rows = labelled.count()
        if bronze_rows == 0:
            log.error("No Bronze rows for %s - run: python -m src.bronze --year %s --month %s",predicate, args.year, args.month)
            return 2
        dropped = {
            row[DROP_REASON]:row["count"]
            for row in labelled.where(F.col(DROP_REASON).isNotNull()).groupBy(DROP_REASON).count().collect()
        }

        valid = labelled.where(F.col(DROP_REASON).isNull()).drop(DROP_REASON)
        valid_rows = valid.count()
        deduped = remove_duplicates(valid)
        deduped_rows = deduped.count()
        dropped[DUPLICATE_RULE] = valid_rows - deduped_rows
        flagged_trips = add_quality_flags( add_trip_durations(deduped), max_trip_minutes = silver_config["max_trip_minutes"],max_trip_miles = silver_config["max_trip_miles"],max_speed_mph = silver_config["max_speed_mph"])
        silver = add_zone_names(flagged_trips,zones)

        stats = silver.agg(
            F.count("*").alias("rows"), 
            *[F.count_if(F.col(flag)).alias(flag) for flag in FLAG_COLUMNS],
            F.count_if(F.col("pu_borough").isNull()).alias("pu_unmatched"),
            F.count_if(F.col("do_borough").isNull()).alias("do_unmatched"),
        ).first()
        silver_rows = stats["rows"]
        flagged = {flag:stats[flag] for flag in FLAG_COLUMNS}

        if silver_rows != deduped_rows:
            log.error("Zone join changed the row count: before=%s after=%s", deduped_rows, silver_rows)
            return 1

        log.info("Zone lookup: %s pickup and %s dropoff IDs not found in the lookup (kept, zone = null)", stats["pu_unmatched"], stats["do_unmatched"])
        

        for rule in RULE_ORDER:
            count = dropped.get(rule,0)
            log.info("rule %-26s dropped %9s rows (%.4f%%)",rule, count, 100.0* count/ bronze_rows)

        for flag,count in flagged.items():
            log.info("flag %-26s %9s rows (%.4f%%)", flag, count, 100.0 * count/bronze_rows)

        total_dropped = sum(dropped.values())
        if bronze_rows != silver_rows + total_dropped:
            log.error("Reconciliation failed : bronze=%s silver=%s dropped=%s",bronze_rows,silver_rows,total_dropped)
            return 1
        write_month(silver,silver_table,predicate)
        write_month(rule_counts_frame(spark, dropped, flagged ,bronze_rows, args.year, args.month), counts_table, predicate)

        written = read_table(spark, silver_table).where(predicate)

        checks = written.agg(
            F.count("*").alias("rows"),
            F.count_if(F.col("trip_duration_min").isNull()).alias("null_duration"),
            F.count_if(F.col("trip_duration_min") < 0).alias("negative_duration"),
            *[F.count_if(F.col(flag).isNull()).alias(f"null_{flag}") for flag in FLAG_COLUMNS]
        ).first()

        failed = {name:value for name, value in checks.asDict().items() if name != "rows" and value}

        if checks["rows"] != silver_rows or failed:
            log.error("Silver assertions failed: %s (expected rows = %s), failures = %s",checks["rows"],silver_rows,failed)
            return 1

        log.info("Silver %s-%02d OK: bronze=%s silver=%s dropped = %s",args.year,args.month,bronze_rows,silver_rows, total_dropped)
        return 0
    finally:
        stop_spark(spark, config)


if __name__ == "__main__":
    sys.exit(main())