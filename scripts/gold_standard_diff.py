"""
Gold-standard fidelity check: diffs parquet/*.parquet against the original
SQLite archive it was exported from, row-for-row, column-for-column.

Row-count checks (Step 1) only prove the *counts* match. This proves the
*data* matches: every row in SQLite has an identical row in Parquet, and
vice versa, via DuckDB set difference (EXCEPT) in both directions.

Reuses the same zip-extraction / all-varchar convention as
export_sqlite_to_parquet.py so the comparison is apples-to-apples.
"""

import argparse
import glob
import os
import sys
import time
import zipfile
import tempfile

import duckdb

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ARCHIVE_DIR = os.path.join(REPO_ROOT, "db_archive")
PARQUET_DIR = os.path.join(REPO_ROOT, "parquet")

DOMAIN_TABLES = ("stops", "agencies", "agency_data")


def discover_db():
    for pattern in ("*.sqlite3", "*.sqlite3*.zip", "*.zip"):
        hits = sorted(glob.glob(os.path.join(ARCHIVE_DIR, pattern)))
        if hits:
            return hits[0]
    return None


def resolve_db_path(path):
    if not path.lower().endswith(".zip"):
        return path
    extract_dir = os.path.join(tempfile.gettempdir(), "traffic_stops_sqlite")
    os.makedirs(extract_dir, exist_ok=True)
    with zipfile.ZipFile(path) as zf:
        members = [n for n in zf.namelist() if n.endswith(".sqlite3") or "sqlite" in n.lower()]
        if not members:
            members = [n for n in zf.namelist() if not n.endswith("/")]
        if not members:
            sys.exit(f"No file found inside zip: {path}")
        member = members[0]
        target = os.path.join(extract_dir, os.path.basename(member))
        if os.path.exists(target) and os.path.getsize(target) > 0:
            print(f"  using already-extracted {target}")
        else:
            print(f"  extracting {member} -> {target}")
            with zf.open(member) as src, open(target, "wb") as dst:
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk:
                        break
                    dst.write(chunk)
        return target


def diff_table(con, table, out_path):
    n_sql = con.execute(f'SELECT count(*) FROM src."{table}"').fetchone()[0]
    n_pq = con.execute(f"SELECT count(*) FROM read_parquet('{out_path}')").fetchone()[0]
    print(f"  row counts: sqlite={n_sql:,} parquet={n_pq:,} "
          f"{'OK' if n_sql == n_pq else 'MISMATCH'}")

    t0 = time.time()
    in_sql_not_pq = con.execute(f"""
        SELECT count(*) FROM (
            SELECT * FROM src."{table}"
            EXCEPT
            SELECT * FROM read_parquet('{out_path}')
        )
    """).fetchone()[0]
    t1 = time.time()
    print(f"  rows in sqlite but not parquet: {in_sql_not_pq:,}  ({t1 - t0:.1f}s)")

    in_pq_not_sql = con.execute(f"""
        SELECT count(*) FROM (
            SELECT * FROM read_parquet('{out_path}')
            EXCEPT
            SELECT * FROM src."{table}"
        )
    """).fetchone()[0]
    t2 = time.time()
    print(f"  rows in parquet but not sqlite: {in_pq_not_sql:,}  ({t2 - t1:.1f}s)")

    ok = (n_sql == n_pq) and (in_sql_not_pq == 0) and (in_pq_not_sql == 0)
    print(f"  => {table}: {'PASS — byte-for-byte identical' if ok else 'FAIL — see counts above'}")
    return ok


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default=None,
                     help="Path to db.sqlite3 or a .zip containing it "
                          "(default: auto-discover in db_archive/)")
    ap.add_argument("--parquet-dir", default=PARQUET_DIR)
    ap.add_argument("--tables", nargs="+", default=list(DOMAIN_TABLES))
    args = ap.parse_args()

    source = args.db or discover_db()
    if not source:
        sys.exit(f"No --db given and nothing found in {ARCHIVE_DIR}")
    db_path = resolve_db_path(source)
    if not os.path.exists(db_path):
        sys.exit(f"Database not found: {db_path}")

    size_gb = os.path.getsize(db_path) / 1e9
    print(f"SQLite source: {db_path} ({size_gb:.2f} GB)\n")

    con = duckdb.connect()
    con.execute("INSTALL sqlite; LOAD sqlite;")
    con.execute("SET GLOBAL sqlite_all_varchar=true;")
    con.execute(f"ATTACH '{db_path}' AS src (TYPE sqlite);")
    # Give DuckDB room to spill/parallelize the big set-diff on `stops`.
    con.execute("PRAGMA temp_directory='/tmp/duckdb_gold_diff';")

    results = {}
    for table in args.tables:
        out_path = os.path.join(args.parquet_dir, f"{table}.parquet")
        if not os.path.exists(out_path):
            print(f"[{table}] SKIP — no parquet file at {out_path}")
            continue
        print(f"[{table}]")
        results[table] = diff_table(con, table, out_path)
        print()

    print("=== Gold-standard diff summary ===")
    all_ok = True
    for table, ok in results.items():
        print(f"  {table:15s} {'PASS' if ok else 'FAIL'}")
        all_ok = all_ok and ok
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
