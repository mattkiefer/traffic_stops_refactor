import os
import duckdb
import polars as pl

# repo root = parent of this scripts/ folder, so it works from any cwd (e.g. IDLE)
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET = os.path.join(REPO, "parquet", "stops.parquet")

# DuckDB: query the file with plain SQL, no database server
print("Row count:")
duckdb.sql("SELECT count(*) FROM '" + PARQUET + "'").show()

print("Stops by year:")
duckdb.sql("SELECT year, count(*) AS stops FROM '" + PARQUET + "' GROUP BY year ORDER BY year").show()

# Polars: open it as a dataframe
print("First rows:")
print(pl.read_parquet(PARQUET, columns=["year", "driver_race", "search_conducted"]).head())

print("Stops by driver race:")
print(pl.scan_parquet(PARQUET).group_by("driver_race").len().sort("len", descending=True).collect())
