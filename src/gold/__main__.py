"""Entry point: python -m src.gold --year 2024 --month 1"""

import argparse
import logging
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.bronze.transform import month_predicate
from src.common import add_env_argument, layer_path, load_config
from src.delta_io import read_table, table_ref, write_month
from src.gold.transform import daily_borough, fare_per_mile, hourly_demand, routes
from src.spark_session import cache_if_local, get_spark, stop_spark

log = logging.getLogger("gold")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build one month of Gold aggregates from silver")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True, choices=range(1,13))
    add_env_argument(parser)
    return parser.parse_args()

def null_key_count(df:DataFrame, keys:list[str]) -> int:
    return df.where(" OR ".join(f"{key} IS NULL" for key in keys)).count()

def check_tables(silver_rows:int, silver_revenue:float, tables:dict[str, DataFrame], tolerance_usd:float) -> list[str]:
    failures = []
    for name in ("daily_borough", "hourly_demand"):
        trips = tables[name].agg(F.sum("trips")).first()[0]
        if trips != silver_rows:
            failures.append(f"{name}: sum(trips)={trips} but Silver has {silver_rows} rows")

    revenue = tables["daily_borough"].agg(F.sum("revenue_usd")).first()[0]
    if abs(revenue - silver_revenue) > tolerance_usd:
        failures.append(f"daily_borough: revenue {revenue:.2f} != Silver {silver_revenue:.2f}")

    keys = {
        "daily_borough":["trip_date","pu_borough"],
        "hourly_demand":["day_of_week","hour"],
        "fare_per_mile": ["pu_borough"],
        "routes":["pu_zone","do_zone"],
    }
    for name,columns in keys.items():
        nulls = null_key_count(tables[name],columns)
        if nulls:
            failures.append(f"{name}: {nulls} rows with a null key in {columns}")
    return failures

def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    config = load_config(args.env)
    table_names = config["tables"]
    gold_root = layer_path(config, "gold")
    silver_table = table_ref(config, "silver", "silver")
    predicate = month_predicate(args.year, args.month)

    spark = get_spark("gold", config)
    try:
        silver = cache_if_local(read_table(spark, silver_table).where(predicate),config)
        totals = silver.agg(F.count("*").alias("rows"), F.sum("total_amount").alias("revenue")).first()
        if totals["rows"] == 0:
            log.error("No Silver rows for %s - run: python -m src.silver --year %s --month %s", predicate, args.year, args.month)
            return 2
        tables = {
            "daily_borough": daily_borough(silver),
            "hourly_demand": hourly_demand(silver),
            "fare_per_mile": fare_per_mile(silver),
            "routes": routes(silver)
        }

        failures = check_tables(totals["rows"], totals["revenue"], tables, config["quality"]["revenue_tolerance_usd"])
        if failures:
            for failure in failures:
                log.error("Check failed: %s",failure)

            return 1

        for name,df in tables.items():
            gold_table = table_ref(config, "gold", f"gold_{name}")
            write_month(df, gold_table, predicate)
            log.info("Wrote %-14s %6s rows -> %s", name, read_table(spark, gold_table).where(predicate).count(), gold_table)

        log.info("Gold %s-%02d OK: %s trips, revenue_usd %.2f",args.year,args.month,totals["rows"],totals["revenue"])
        return 0

    finally:
        stop_spark(spark, config)



if __name__ == "__main__":
    sys.exit(main())