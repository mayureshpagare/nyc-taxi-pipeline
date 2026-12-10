"""Entry point: python -m src.quality --year 2024 --month 1

Independent auditor. Runs after Gold, reads every layer for one month, and checks that
they agree NOW, not just at the moment each layer was written.
"""

import argparse
import logging
from pathlib import Path
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.bronze.transform import month_predicate
from src.common import layer_path, load_config
from src.delta_io import write_month
from src.ingest.download import build_url, landing_file_path
from src.quality.checks import ERROR, WARN, FAIL, CheckResult, bronze_to_silver, drop_rate, dropped_rows, gold_revenue, gold_trips, landing_to_bronze, previous_month, silver_assertions, volume_drift, zone_coverage
from src.spark_session import get_spark

log = logging.getLogger("quality")

RESULTS_SCHEMA = (
    "_source_year INT, _source_month INT, check_order INT, check_name STRING, severity STRING, "
    "status STRING, observed DOUBLE, expected DOUBLE, detail STRING"
)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run cross-layer data-quality checks for one month")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True, choices=range(1,13))
    return parser.parse_args()

def delta_exists(path: Path) -> bool:
    return (path / "_delta_log").exists()

def read_month(spark:SparkSession, path: Path,predicate:str) -> DataFrame:
    return spark.read.format("delta").load(str(path)).where(predicate)

def results_frame(spark: SparkSession, results:list[CheckResult], year: int, month:int) -> DataFrame:
    rows = [
        (year, month, order, r.name, r.severity, r.status, r.observed, r.expected, r.detail)
        for order,r in enumerate(results, start=1)
    ]
    return spark.createDataFrame(rows,RESULTS_SCHEMA).withColumn("checked_at", F.current_timestamp())

def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()
    config = load_config()
    tables = config["tables"]
    limits = config["quality"]
    source = config["source"]

    url = build_url(source["url_template"], args.year, args.month)
    landing_file = landing_file_path(layer_path(config, "landing"), source["dataset"], args.year, args.month, url)
    silver_root = layer_path(config, "silver")
    gold_root = layer_path(config, "gold")
    paths = {
        "bronze": layer_path(config, "bronze") / tables["bronze"],
        "silver": silver_root / tables["silver"],
        "rule_counts": silver_root / tables["silver_rule_counts"],
        "zones": silver_root / tables["silver_zones"],
        "daily_borough": gold_root / tables["gold_daily_borough"],
        "hourly_demand": gold_root / tables["gold_hourly_demand"],
    }

    results_table = layer_path(config, "quality") / tables["quality_results"]
    predicate = month_predicate(args.year, args.month)

    missing = [name for name, path in paths.items() if not delta_exists(path)]
    if not landing_file.exists():
        missing.insert(0, "landing")
    if missing:
        log.error("Missing: %s - run the pipeline for %s-%02d first", missing, args.year, args.month)
        return 2

    spark = get_spark("quality")
    try:
        silver = read_month(spark, paths["silver"], predicate).cache()
        silver_totals = silver.agg(F.count("*").alias("rows"), F.sum("total_amount").alias("revenue")).first()
        silver_rows = silver_totals["rows"]
        bronze_rows = read_month(spark, paths["bronze"], predicate).count()
        rule_counts = read_month(spark, paths["rule_counts"], predicate)
        daily_borough = read_month(spark, paths["daily_borough"], predicate)
        hourly_demand = read_month(spark, paths["hourly_demand"], predicate)

        rows_counts = {
            "bronze": bronze_rows,
            "silver": silver_rows,
            "rule_counts": rule_counts.count(),
            "daily_borough": daily_borough.count(),
        }

        empty = [name for name,rows in rows_counts.items() if rows == 0]
        if empty:
            log.error("No rows for %s in %s - run those layers for this month first", predicate, empty)
            return 2
        landing_rows = spark.read.parquet(str(landing_file)).count()
        dropped = dropped_rows(rule_counts)
        previous_rows = read_month(spark, paths["silver"], month_predicate(*previous_month(args.year, args.month))).count()
        zones = spark.read.format("delta").load(str(paths["zones"]))

        results = [
            landing_to_bronze(landing_rows, bronze_rows),
            bronze_to_silver(bronze_rows, silver_rows, dropped),
            gold_trips("daily_borough", daily_borough, silver_rows),
            gold_trips("hourly_demand", hourly_demand, silver_rows),
            gold_revenue(daily_borough, silver_totals["revenue"], limits["revenue_tolerance_usd"]),
            silver_assertions(silver),
            zone_coverage(silver,zones),
            drop_rate(bronze_rows,dropped, limits["max_drop_pct"]),
            volume_drift(silver_rows, previous_rows, limits["max_row_change_pct"]),
        ]

        for r in results:
            level = logging.INFO
            if r.status == FAIL:
                level = logging.ERROR if r.severity == ERROR else logging.WARNING

            log.log(level, "%-7s %-5s %-26s %s", r.status.upper(), r.severity, r.name, r.detail)

        write_month(results_frame(spark, results, args.year, args.month), results_table, predicate)
        errors = sum(r.status == FAIL and r.severity == ERROR for r in results)
        warnings = sum(r.status == FAIL and r.severity == WARN for r in results)
        if errors:
            log.error("Quality %s-%02d FAILED: %s error(s), %s warning(s)", args.year, args.month, errors, warnings)
            return 1
        log.info("Quality %s-%02d OK: %s checks, %s warning(s)",args.year, args.month, len(results), warnings)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())