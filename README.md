# Illinois Traffic Stops — Parquet / DuckDB / Ibis

Query layer for the Illinois traffic-stop dataset (≈44.7 million stops, 2004–2023,
plus 2025 loaded from the raw IDOT files by `parquet_migration/`).

This is the `new_format/` subtree: the entire Parquet/DuckDB/Ibis system lives here,
separate from the archived legacy Django project at the repository root
(`../traffic_stops/`). Run Python from this directory.

 The dataset is distributed as Parquet files hosted separately. See
[Getting the data](#getting-the-data). Once the Parquet files are in place, you
query them directly on disk: there is **no database to install, load, or run.**

The project is a port of a legacy Django + SQLite application onto a
Parquet + DuckDB + [Ibis](https://ibis-project.org/) stack.
The query API doc is in [USAGE.md](USAGE.md).

---

## Prerequisites

- **Python 3.10 or newer**
- **git**
- ~1 GB free disk for the Parquet data

## Setup

### 1. Clone

```bash
git clone <your-github-url>/traffic_stops.git
cd traffic_stops
```

### 2. Create a virtual environment and install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

This installs Ibis (with the DuckDB backend), DuckDB, Polars, pandas, and
PyArrow. Nothing else is required — no database server, no Django.

### 3. Getting the data

The Parquet files are **not** in this repository. Download them from the shared
location and place them in the `parquet/` directory so the layout is:

```
parquet/
├── stops.parquet          # 44.7M rows, 97 columns (~445 MB)
├── agencies.parquet       # 1,089 police agencies + census population
└── agency_data.parquet    # per-agency metrics
```

> **Data location:** https://drive.google.com/file/d/1csQwUwOdB8WpMVqtVuxQ4Z2BVO-Bb1Hw/view?usp=sharing
> (download and unpack into `parquet/`)

Only `stops.parquet` and `agencies.parquet` are needed for everyday querying.
The original SQLite database (`db_archive/…zip`) is also hosted separately and is
only required if you want to re-run the export or the gold-standard diff.

---

## Quickstart

Run Python **from `new_format/`** (so the `tslite_ibis` module is importable).

### Option A — the wrapper (readable, no SQL)

```python
from tslite_ibis import Agency, Stops

Stops().filter(year=2023).count()                                  # 2,260,727
Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race")  # breakdown
Stops().filter(year=2023).rate_by("driver_race", metric="search_hit")
Agency("CHICAGO POLICE").disparity(year=2023, race="Black")        # 1.82
```

Chain `.filter(...)` / `.select(...)` to narrow, then materialize with
`.count()`, `.count_by()`, `.rate_by()`, or `.to("polars" | "pandas" | "arrow")`.
Full method reference: **[USAGE.md](USAGE.md)**.

### Option B — SQL directly on the file (DuckDB)

```python
import duckdb
duckdb.sql("""
    SELECT driver_race, count(*) AS stops
    FROM 'parquet/stops.parquet'
    WHERE year = '2023'
    GROUP BY driver_race ORDER BY stops DESC
""").show()
```

Note: because the archive preserves values exactly as stored (all text), the raw
columns are strings. The wrapper re-derives normalized fields (`driver_race`,
`search_conducted`, `outcome`, …) for **every** year including 2023; querying the
raw Parquet with SQL gives you the underlying coded values.

---

## Repository layout

```
new_format/                    (working root for the Parquet system)
├── tslite_ibis.py             # PRIMARY query wrapper (Ibis → DuckDB); reads stops.parquet + parquet/stops/*.parquet
├── tslite.py                  # identical-API Polars twin (faster for small interactive queries)
├── agency_export_ibis.py      # builds the webapp's agencies.json from Parquet
├── examples.py                # runnable query recipes
├── scripts/
│   ├── export_sqlite_to_parquet.py     # STEP 1: legacy SQLite → Parquet
│   ├── validate_reconciliation_ibis.py # checks derived fields vs legacy values
│   ├── validate_reconciliation.py      # same check, Polars implementation
│   ├── gold_standard_diff.py           # full row/column diff: SQLite vs Parquet
│   └── demo_query.py                   # minimal end-to-end demo
├── parquet_migration/         # STEP 2: raw yearly IDOT files → parquet/stops/<year>.parquet
│   ├── load_year.py           #   the loader (statewide + CPD; see its README)
│   └── README.md
├── parquet/                   # <- place the downloaded Parquet files here
│   ├── stops.parquet          #   historical monolith (2004–2023)
│   └── stops/<year>.parquet   #   per-year files added by parquet_migration (e.g. 2025)
├── db_archive/                # legacy SQLite source (git-ignored; only for re-export)
└── USAGE.md                   # query API cheat-sheet

../traffic_stops/              # archived legacy Django project (provenance only)
../requirements.txt            # the query stack
../requirements-legacy.txt     # the old Django stack (only for the archived project)
```

---

## Scripts

Run each from the repository root. "Needs" indicates which data must be present.

| Command | Purpose | Needs |
|---|---|---|
| `python agency_export_ibis.py` | Build `output/agencies.json` (per-agency chart data, keyed by name) in ~5 s | `parquet/` |
| `python examples.py` | Print a set of example query results | `parquet/` |
| `python scripts/demo_query.py` | Minimal read/query demo | `parquet/` |
| `python scripts/validate_reconciliation_ibis.py` | Verify re-derived fields match legacy values (2004–2022) | `parquet/` |
| `python scripts/export_sqlite_to_parquet.py` | Regenerate the Parquet files from the SQLite archive | `db_archive/` |
| `python scripts/gold_standard_diff.py` | Full row-for-row diff of SQLite vs Parquet | `db_archive/` + `parquet/` |
| `python parquet_migration/load_year.py --src-dir <dir>... --year <yyyy>` | Load raw yearly IDOT files → `parquet/stops/<year>.parquet` | raw IDOT `.txt` |

---

## Notes

- **Run from `new_format/`.** All scripts resolve data paths relative to the
  project, but importing `tslite_ibis` requires `new_format/` on `sys.path`, which
  is automatic when you start Python there (or run a file from the folder in IDLE).
- **Data is hosted externally by design.** Parquet files, the SQLite archive, and
  legacy GIS assets are git-ignored (see `.gitignore`). Keep the repo to code and docs.
- **`tslite.py` vs `tslite_ibis.py`.** Identical API and identical results. Ibis is
  the default (SQL transparency via `.sql()`, portable to other backends); the
  Polars twin is faster for tight interactive loops.
