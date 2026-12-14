
import duckdb
import pandas as pd

from src.common import layer_path, load_config


MONTH = "_source_year = $year AND _source_month = $month"

def table_paths(config:dict) -> dict[str, str]:
    gold, tables = layer_path(config, "gold"), config["tables"]
    return {
        "daily_borough": (gold/ tables["gold_daily_borough"]).as_posix(),
        "hourly_demand": (gold / tables["gold_hourly_demand"]).as_posix(),
        "fare_per_mile": (gold / tables["gold_fare_per_mile"]).as_posix(),
        "routes": (gold / tables["gold_routes"]).as_posix(),
        "check_results": (layer_path(config, "quality") / tables["quality_results"]).as_posix()
    }

def connect() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with one view per table. Views re-read the latest Delta Commit on every query"""
    con = duckdb.connect()
    con.sql("INSTALL delta; LOAD delta;")
    for view, path in table_paths(load_config()).items():
        con.sql(f"CREATE VIEW {view} AS SELECT * FROM delta_scan('{path}')")
    return con

def _df(con:duckdb.DuckDBPyConnection, sql:str, year:int, month:int) -> pd.DataFrame:
    return con.execute(sql, {"year":year, "month":month}).df()

def available_months(con:duckdb.DuckDBPyConnection) -> list[tuple[int, int]]:
    rows = con.execute(
        "SELECT DISTINCT _source_year, _source_month from daily_borough ORDER BY 1 DESC, 2 DESC"
    ).fetchall()
    return [(int(y), int(m)) for y,m in rows]

def kpis(con:duckdb.DuckDBPyConnection, year:int, month:int) -> dict[str,float]:
    row= con.execute(
        f"""
        SELECT 
            (SELECT sum(trips) FROM daily_borough where {MONTH}) AS trips,
            (SELECT sum(revenue_usd) FROM daily_borough where {MONTH}) AS revenue_usd,
            -- ratio of sums not an average of per-borough ratios
            (SELECT sum(fare_usd) / sum(miles) from fare_per_mile where {MONTH}) as fare_per_mile
        """,
        {"year":year, "month":month},
    ).fetchone()
    return {"trips":row[0], "revenue_usd":row[1], "fare_per_mile":row[2]}

def daily_borough(con: duckdb.DuckDBPyConnection, year:int, month:int) -> pd.DataFrame:
    return _df(con, f"""
        SELECT trip_date, coalesce(pu_borough, 'Unknown') as pu_borough, trips
        FROM daily_borough WHERE {MONTH} ORDER BY trip_date, pu_borough
    """, year, month)

def hourly_demand(con:duckdb.DuckDBPyConnection, year:int, month:int) -> pd.DataFrame:
    return _df(con, f"""
        SELECT day_of_week, day_name, hour, trips
        FROM hourly_demand WHERE {MONTH} ORDER BY day_of_week, hour
    """, year, month)

def fare_per_mile(con:duckdb.DuckDBPyConnection, year:int, month:int) -> pd.DataFrame:
    return _df(con, f"""
        SELECT coalesce(pu_borough, 'Unknown') as pu_borough, fare_per_mile, trips_used
        FROM fare_per_mile WHERE {MONTH} ORDER BY fare_per_mile DESC
    """, year, month)

def top_routes(con:duckdb.DuckDBPyConnection, year:int, month:int, n:int = 10) -> pd.DataFrame:
    return con.execute(f"""
        SELECT route_rank, pu_zone, do_zone, trips, avg_distance_miles, avg_trip_minutes
        FROM routes WHERE {MONTH} and route_rank <= $n ORDER BY route_rank
    """, {"year":year, "month":month, "n":n}).df()

def quality(con:duckdb.DuckDBPyConnection, year:int, month:int) -> pd.DataFrame:
    return _df(con, f"""
        SELECT check_name, severity, status, observed, expected, detail, checked_at
        FROM check_results WHERE {MONTH} ORDER BY check_order
    """,year, month)