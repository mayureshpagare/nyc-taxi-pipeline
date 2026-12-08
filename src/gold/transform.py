"""Gold aggregates: one pure function per table (Silver DataFrame in, Gold DataFrame out).

Sums are stored unrounded: rounding each row would make the totals drift away from
Silver and break the reconciliation. Round in the dashboard, not in storage.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.delta_io import PARTITION_COLUMNS


MONTH_COLUMNS = PARTITION_COLUMNS
NOT_IN_LOOKUP = "Not in Lookup"

def _trusted_distance() -> F.Column:
    return ~F.col("is_zero_distance") & ~F.col("is_suspect_distance")

def _zone_label(column:str) -> F.Column:
    return F.coalesce(F.col(column), F.lit(NOT_IN_LOOKUP))

def daily_borough(silver: DataFrame) -> DataFrame:
    """Grain: pickup date x pickup borough. Uses every Silver row (flags included)."""
    return (
        silver.groupBy(*MONTH_COLUMNS, F.to_date("pickup_at").alias("trip_date"), _zone_label("pu_borough").alias("pu_borough"))
        .agg(
            F.count("*").alias("trips"),
            F.sum("total_amount").alias("revenue_usd"),
            F.sum("fare_amount").alias("fare_usd"),
            F.avg(F.when(~F.col("is_suspect_duration"),F.col("trip_duration_min"))).alias("avg_trip_minutes"),
        )
    )

def hourly_demand(silver:DataFrame) -> DataFrame:
    """Grain: day of week x hour of day. pickup_at is timestamp_ntz = New York local time."""
    return (
        silver.groupBy(
            *MONTH_COLUMNS,
            F.dayofweek("pickup_at").alias("day_of_week"),
            F.date_format("pickup_at","E").alias("day_name"),
            F.hour("pickup_at").alias("hour"),
        )
        .agg(F.count("*").alias("trips"))
    )

def fare_per_mile(silver: DataFrame) -> DataFrame:
    """Grain: pickup borough. Ratio of sums (not average of ratios), zero-distance trips excluded."""
    return (
        silver.where(_trusted_distance())
        .groupBy(*MONTH_COLUMNS,_zone_label("pu_borough").alias("pu_borough"))
        .agg(
            F.count("*").alias("trips_used"),
            F.sum("fare_amount").alias("fare_usd"),
            F.sum("trip_distance").alias("miles"),
        )
        .withColumn("fare_per_mile",F.col("fare_usd") / F.col("miles"))
    )

def routes(silver: DataFrame) -> DataFrame:
    """Grain: pickup zone x dropoff zone, ranked by trips within the month."""
    by_route = (
        silver.groupBy(
            *MONTH_COLUMNS,
            _zone_label("pu_zone").alias("pu_zone"),
            _zone_label("do_zone").alias("do_zone"),
        )
        .agg(
            F.count("*").alias("trips"),
            F.avg(F.when(_trusted_distance(),F.col("trip_distance"))).alias("avg_distance_miles"),
            F.avg(F.when(~F.col("is_suspect_duration"), F.col("trip_duration_min"))).alias("avg_trip_minutes"),
        )
    )

    by_trips = Window.partitionBy(*MONTH_COLUMNS).orderBy(F.desc("trips"))
    return by_route.withColumn("route_rank",F.rank().over(by_trips))