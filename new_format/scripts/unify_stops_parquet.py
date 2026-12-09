#!/usr/bin/env python3
"""Add missing year partitions to the monolithic stops Parquet file."""

import argparse
import glob
import os
import shutil

import duckdb


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_MONOLITH = os.path.join(REPO_ROOT, "parquet", "stops.parquet")
DEFAULT_YEAR_DIR = os.path.join(REPO_ROOT, "parquet", "stops")


def sql_path(path):
    return path.replace("'", "''")


def year_counts(con, path):
    return dict(con.execute(
        f'Select cast("year" as varchar) AS year, count(*) FROM read_parquet(?) '
        f'GROUP BY 1 ORDER BY 1',
        [path],
    ).fetchall())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--monolith", default=DEFAULT_MONOLITH)
    parser.add_argument("--year-dir", default=DEFAULT_YEAR_DIR)
    parser.add_argument("--apply", action="store_true", help="Write the unified Parquet file")
    parser.add_argument("--compression", default="zstd")
    args = parser.parse_args()

    monolith = os.path.abspath(args.monolith)
    year_dir = os.path.abspath(args.year_dir)

    if not os.path.exists(monolith):
        parser.error(f"Monolith not found: {monolith}")

    source_paths = sorted(glob.glob(os.path.join(year_dir, "*.parquet")))
    if not source_paths:
        parser.error(f"No yearly Parquet files found in {year_dir}")

    con = duckdb.connect()
    existing = dict(con.execute(
        f'Select cast("year" as varchar) AS year, count(*) FROM read_parquet(?) '
        f'GROUP BY 1 ORDER BY 1',
        [monolith],
    ).fetchall())

    missing = {}
    for path in source_paths:
        counts = year_counts(con, path)
        for year, count in counts.items():
            if year not in existing:
                missing.setdefault(year, []).append((path, count))

    print("Monolith:", monolith)
    print("Monolith years:", ", ".join(sorted(existing)))

    if not missing:
        print("No missing years found. The monolith is already unified.")
        return

    print("Missing years to add:")
    for year in sorted(missing):
        source_total = sum(count for _, count in missing[year])
        print(f"  {year}: {source_total:,} rows from {len(missing[year])} file(s)")
        for path, count in missing[year]:
            print(f"    {os.path.relpath(path, REPO_ROOT)}: {count:,}")

    if not args.apply:
        print("\nDry run only. Re-run with --apply to write the unified file.")
        return

    select_parts = [f'Select * FROM read_parquet(\'{sql_path(monolith)}\')']
    for year in sorted(missing):
        for path, _ in missing[year]:
            select_parts.append(
                f'Select * FROM read_parquet(\'{sql_path(path)}\') '
                f'WHERE cast("year" as varchar) = \'{year}\''
            )

    temp_path = monolith + ".unifying.tmp"
    if os.path.exists(temp_path):
        os.remove(temp_path)

    con.execute(
        f'COPY ({' UNION ALL '.join(select_parts)}) TO \'{sql_path(temp_path)}\' '
        f'(FORMAT parquet, COMPRESSION {args.compression})'
    )

    backup_path = monolith + ".bak"
    shutil.copy2(monolith, backup_path)
    os.replace(temp_path, monolith)

    final = dict(con.execute(
        f'Select cast("year" as varchar) AS year, count(*) FROM read_parquet(?) '
        f'GROUP BY 1 ORDER BY 1',
        [monolith],
    ).fetchall())

    print("\nWrote:", monolith)
    print("Backup:", backup_path)
    print("Final row count:", sum(final.values()))
    print("Final years:", ", ".join(sorted(final)))


if __name__ == "__main__":
    main()
