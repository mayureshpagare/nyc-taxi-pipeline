import logging
from logging import config
import sys

from h11 import Data
from pandas import date_range
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common import layer_path, load_config
from src.spark_session import get_spark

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
    config = load_config()
    reference = config["reference"]
    csv_path = layer_path(config, "landing") / reference["dataset"] / reference["zones_url"].rsplit("/",1)[-1]
    zones_table = str(layer_path(config,"silver") / config["tables"]["silver_zones"])

    if not csv_path.exists():
        log.error("Zone lookup not found: %s - run: python -m src.ingest.zones", csv_path)
        return 2

    spark = get_spark("silver_zones")
    try:
        raw = spark.read.csv(str(csv_path),header=True,schema = ZONES_CSV_SCHEMA, mode="FAILFAST")
        zones = standardise_zones(raw)
        assert_unique_key(zones)

        zones.write.format("delta").mode("overwrite").save(zones_table)

        log.info("Zones OK: %s rows -> %s", spark.read.format("delta").load(zones_table).count(), zones_table)
        return 0
    except ValueError as err:
        log.error("%s",err)
        return 1
    finally:
        spark.stop()

if __name__ == "__main__":
    sys.exit(main())