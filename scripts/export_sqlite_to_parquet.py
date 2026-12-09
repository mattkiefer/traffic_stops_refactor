
import argparse
import glob
import os
import sys
import zipfile
import tempfile

import duckdb

# Repo root = parent of the scripts/ dir this file lives in.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ARCHIVE_DIR = os.path.join(REPO_ROOT, "db_archive")


def discover_db():
    for pattern in ("*.sqlite3", "*.sqlite3*.zip", "*.zip"):
        hits = sorted(glob.glob(os.path.join(ARCHIVE_DIR, pattern)))
        if hits:
            return hits[0]
    return None

# Tables that belong to Django itself, not the traffic-stops dataset.
INTERNAL_PREFIXES = ("django_", "auth_", "sqlite_")
DOMAIN_TABLES = ("stops", "agencies", "agency_data")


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
                # stream-copy so we don't hold the whole file in memory
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk:
                        break
                    dst.write(chunk)
        return target


def is_internal(table):
    return table.startswith(INTERNAL_PREFIXES)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default=None,
                    help="Path to db.sqlite3 or a .zip containing it "
                         "(default: auto-discover in db_archive/)")
    ap.add_argument("--out", default=os.path.join(REPO_ROOT, "parquet"),
                    help="Output directory for .parquet files")
    ap.add_argument("--domain-only", action="store_true",
                    help="Export only stops/agencies/agency_data, skip Django internals")
    ap.add_argument("--compression", default="zstd",
                    help="Parquet compression codec (zstd, snappy, gzip, none)")
    args = ap.parse_args()

    source = args.db or discover_db()
    if not source:
        sys.exit(f"No --db given and nothing found in {ARCHIVE_DIR}")
    db_path = resolve_db_path(source)
    if not os.path.exists(db_path):
        sys.exit(f"Database not found: {db_path}")
    os.makedirs(args.out, exist_ok=True)

    size_gb = os.path.getsize(db_path) / 1e9
    print(f"SQLite source: {db_path} ({size_gb:.2f} GB)")

    con = duckdb.connect()
    con.execute("INSTALL sqlite; LOAD sqlite;")
    # Read every SQLite column as VARCHAR, i.e. exactly the bytes SQLite stored.
    con.execute("SET GLOBAL sqlite_all_varchar=true;")
    con.execute(f"ATTACH '{db_path}' AS src (TYPE sqlite);")

    tables = [r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    ).fetchall()]

    print(f"Found {len(tables)} tables.\n")
    summary = []
    for t in tables:
        internal = is_internal(t)
        if args.domain_only and internal:
            print(f"  skip (internal): {t}")
            continue

        n = con.execute(f'SELECT count(*) FROM src."{t}"').fetchone()[0]
        out_path = os.path.join(args.out, f"{t}.parquet")
        print(f"  exporting {t:20s} {n:>12,} rows -> {out_path}", flush=True)
        con.execute(
            f'COPY (SELECT * FROM src."{t}") TO \'{out_path}\' '
            f"(FORMAT parquet, COMPRESSION {args.compression});"
        )
        out_mb = os.path.getsize(out_path) / 1e6
        summary.append((t, n, out_mb, internal))

    print("\n=== Export summary ===")
    print(f"{'table':22s} {'rows':>12s} {'parquet MB':>12s}  kind")
    for t, n, mb, internal in summary:
        kind = "internal" if internal else "domain"
        print(f"{t:22s} {n:>12,} {mb:>12.1f}  {kind}")

    total_mb = sum(mb for _, _, mb, _ in summary)
    print(f"\nWrote {len(summary)} parquet files, {total_mb:.1f} MB total, to {args.out}/")
    print("Domain tables to use downstream:", ", ".join(
        t for t, *_ , internal in summary if not internal and t in DOMAIN_TABLES))


if __name__ == "__main__":
    main()
