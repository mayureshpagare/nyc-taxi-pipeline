"""Cross-layer data-quality checks.

Each check is a plain function: numbers or DataFrames in, one CheckResult out.
No reads or writes here, so the same checks run locally, on Databricks and in the cloud.
"""

from calendar import c
from dataclasses import dataclass

from pandas import DataFrame
from pyspark.sql import Column
from pyspark.sql import functions as F

from src.silver.transform import FLAG_COLUMNS


ERROR = "error"
WARN = "warn"
PASS = "pass" 
FAIL = "fail"
SKIPPED = "skipped"

@dataclass(frozen=True)
class CheckResult:
    name:str
    severity: str
    status: str
    observed: float | None
    expected: float | None
    detail: str


def _result(name:str,severity:str, passed:bool, observed:float, expected:float,detail:str) -> CheckResult:
    return CheckResult(name, severity, PASS if passed else FAIL, float(observed), float(expected), detail)


def previous_month(year:int, month:int) -> int:
    return (year, month - 1) if month > 1 else (year - 1, 12)

def dropped_rows(rule_counts: DataFrame) -> int:
    return rule_counts.where(F.col("action") == "drop").agg(F.sum("rows_affected")).first()[0] or 0

def landing_to_bronze(landing_rows: int, bronze_rows:int) -> CheckResult:
    return _result("landing_to_bronze", ERROR, bronze_rows == landing_rows, bronze_rows, landing_rows, f"landing={landing_rows} bronze={bronze_rows}")

def bronze_to_silver(bronze_rows:int, silver_rows: int, dropped: int) -> CheckResult:
    expected = silver_rows + dropped
    return _result("bronze_to_silver", ERROR, bronze_rows == expected, bronze_rows, expected, f"bronze={bronze_rows} silver={silver_rows} dropped={dropped}")

def gold_trips(table_name:str, gold: DataFrame, silver_rows:int) -> CheckResult:
    trips = gold.agg(F.sum("trips")).first()[0] or 0
    return _result(f"gold_trips_{table_name}", ERROR, trips == silver_rows, trips, silver_rows, f"sum(trips)={trips} silver={silver_rows}")

def gold_revenue(daily_borough: DataFrame, silver_revenue:float, tolerance_usd: float) -> CheckResult:
    revenue = daily_borough.agg(F.sum("revenue_usd")).first()[0] or 0
    difference = abs(revenue - silver_revenue)
    return _result("gold_revenue", ERROR, difference <= tolerance_usd, revenue,silver_revenue, f"difference={difference:.6f} tolerance={tolerance_usd}")

def _silver_expectations() -> dict[str, Column]:
    expectations = {
        "timestamps_present": F.col("pickup_at").isNotNull() & F.col("dropoff_at").isNotNull(),
        "fare_positive": F.col("fare_amount") > 0,
        "distance_non_negative": F.col("trip_distance") >= 0,
        "duration_non_negative": F.col("trip_duration_min") >= 0,
        "pickup_in_source_month": (F.year("pickup_at") == F.col("_source_year")) & (F.month("pickup_at") == F.col("_source_month")),
    }
    for flag in FLAG_COLUMNS:
        expectations[f"{flag}_not_null"] = F.col(flag).isNotNull()
    return expectations

def silver_assertions(silver: DataFrame) -> CheckResult:
    counts = silver.agg(*[
        F.count_if(~F.coalesce(ok, F.lit(False))).alias(name)
        for name, ok in _silver_expectations.items()
    ]).first().asDict()
    broken = {name: n for name,n in counts.items() if n}
    total = sum(counts.values())
    return _result("silver_assertions", ERROR, total == 0, total, 0, f"violations={broken}" if broken else f"{len(counts)} expectations hold")

def zone_coverage(silver:DataFrame, zones:DataFrame) -> CheckResult:
    known = F.broadcast(zones.select("location_id"))
    missing = {
        column: silver.select(F.col(column).alias("location_id")).join(known, "location_id", "left_anti").count()
        for column in ("pu_location_id", "do_location_id")
    }
    total = sum(missing.values())
    return _result("zone_coverage", WARN, total == 0, total, 0, f"pickup = {missing['pu_location_id']} dropoff={missing['do_location_id']} not in lookup" + (" - refresh python -m src.ingest.zones, then python -m src.silver.zones" if total else ""))

def drop_rate(bronze_rows: int, dropped:int, max_pct:float) -> CheckResult:
    pct = 100.0* dropped / bronze_rows
    return _result("drop_rate", WARN, pct == max_pct, pct, max_pct, f"{dropped} of {bronze_rows} rows dropped ({pct:.2f}%, limit {max_pct}%)")

def volume_drift(silver_rows:int, previous_rows:int, max_change_pct:float) -> CheckResult:
    if not previous_rows:
        return CheckResult("volume_drift", WARN, SKIPPED, None, None, "no previous month in Silver")

    change = 100.0 * (silver_rows - previous_rows) / previous_rows
    return _result("volume_drift", WARN, abs(change)<= max_change_pct, change, max_change_pct, f"{silver_rows} vs {previous_rows} previous month ({change:.2f}% , limit +/-{max_change_pct}%)")