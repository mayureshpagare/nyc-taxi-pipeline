import argparse
import logging
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common import add_env_argument, layer_path, load_config
from src.delta_io import overwrite_table, read_table, table_ref
from src.spark_session import get_spark, stop_spark

log = logging.getLogger("silver.zones")

ZONES_CSV_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"

def standardise_zones(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.col("LocationID").alias("location_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone").alias("service_zone"),
    )


def assert_unique_key(zones:DataFrame) -> None:
    stats = zones.agg(F.count("*").alias("rows"), F.count_distinct("location_id").alias("ids")).first()
    if stats["rows"] != stats["ids"]:
        raise ValueError(f"Zone Lookup has duplicate location_id values: {stats['rows']} rows, {stats['ids']} ids ")



def add_zone_names(trips:DataFrame, zones: DataFrame) -> DataFrame:
    pickup = zones.select(
        F.col("location_id").alias("pu_location_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone")
    )
    dropoff = zones.select(
            F.col("location_id").alias("do_location_id"),
            F.col("borough").alias("do_borough"),
            F.col("zone").alias("do_zone")
        )

    return (
        trips.join(F.broadcast(pickup), on="pu_location_id", how="left")
        .join(F.broadcast(dropoff), on="do_location_id",how="left")
    )

def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser= argparse.ArgumentParser()
    add_env_argument(parser)
    args = parser.parse_args()
    config = load_config(args.env)
    reference = config["reference"]
    csv_path = layer_path(config, "landing") / reference["dataset"] / reference["zones_url"].rsplit("/",1)[-1]
    zones_table = table_ref(config, "silver", "silver_zones")

    if not csv_path.exists():
        log.error("Zone lookup not found: %s - run: python -m src.ingest.zones", csv_path)
        return 2

    spark = get_spark("silver_zones",config)
    try:
        raw = spark.read.csv(str(csv_path),header=True,schema = ZONES_CSV_SCHEMA, mode="FAILFAST")
        zones = standardise_zones(raw)
        assert_unique_key(zones)

        overwrite_table(zones, zones_table)

        log.info("Zones OK: %s rows -> %s", read_table(spark, zones_table).count(), zones_table)
        return 0
    except ValueError as err:
        log.error("%s",err)
        return 1
    finally:
        stop_spark(spark, config)

if __name__ == "__main__":
    sys.exit(main())