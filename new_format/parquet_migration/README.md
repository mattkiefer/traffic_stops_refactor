# parquet_migration

Parquet-native replacement for the Django `load_<year>` data-loading migrations
(`traffic_stops/stops/migrations/0024_load_2023_statewide.py` and
`0025_load_2023_cpd.py`).

The old flow built ~2M Django `Stop` objects and `bulk_create`d them into SQLite,
then ran extra passes to link agencies and compute summary fields. This does the
same *data* work as a single columnar transform: read the raw IDOT text files →
write one `parquet/stops/<year>.parquet` that is column-for-column compatible with
the historical `parquet/stops.parquet` (97 cols, all VARCHAR).

## Files

- `load_year.py` — the loader (config-driven by `--year` / `--src-dir`).

## What it keeps vs. drops (relative to `0024`/`0025`)

| Old migration step | Here |
|---|---|
| `csv.DictReader` over the raw file, clean `#REF!`/`''` → NULL | kept |
| parse date / time / duration | kept (stored as `YYYY-MM-DD` / `HH:MM:SS` strings) |
| `record_ref = "<year>-<counter>"`, `year` column | kept |
| build `Stop(...)` objects + `bulk_create` | **dropped** — columns written straight to parquet |
| agency-linking pass (`AgencyName`, FK) | **replaced** by `LEFT JOIN parquet/agencies.parquet ON code = AgencyCode` |
| summary fields (`driver_race`, `search_conducted`, `outcome`, …) | **dropped** — written NULL, derived at query time by `tslite_ibis.py` (matches how 2023 is stored) |

## Three file shapes it auto-detects (per header)

1. **Statewide main** — has `ID` + `AgencyCode` columns, header names already match the
   model fields (2025 statewide, split across row-capped files `1`/`2A`/`2B`).
2. **CPD** — Chicago PD ships separately with its own column names
   (`DATESTOP`, `DRRACE`, …) and no `AgencyCode`; loaded as the fixed agency `13194`
   using `CPD_COLMAP` (ported from `0025`).
3. **Per-agency revision** — a `Revised … .txt` with no `ID`/`AgencyCode`; its code is
   injected from `REVISIONS` and that agency's rows are excluded from the main files
   (the revision fully replaces them, e.g. Lake Bluff `13478`).

## Format quirks handled (IDOT changes the format most years)

- 2025 is **comma-delimited** (2023 was `~`-delimited); `ID` is IDOT's own record id,
  not a Django PK; values are numeric codes (`DriverRace` 1–6, etc.).
- **Three date/time formats appear in one year**, so dates/times are parsed with a
  coalesced list of candidate formats (`DATE_FORMATS` / `TIME_FORMATS`) rather than a
  single `strptime`: ISO `2025-01-01 00:00:00`, `8/19/2025 0:00`, and `1/1/2025` for
  dates; `00:06` (24h) and `5:01:00 PM` (12h) for times. Only the date part of
  `DateOfStop` is kept; the real time-of-day is in `TimeOfStop`.

## Run it (from `new_format/`)

```bash
# framework Python 3.11 has a compatible ibis+duckdb (anaconda's bundled ibis is too
# old for the query wrapper; the loader itself only needs duckdb).
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3

# statewide + CPD together -> one contiguous parquet/stops/2025.parquet
$PY parquet_migration/load_year.py \
    --src-dir "/Users/graceshao/Downloads/2025 Statewide Redacted/2025 Redacted Traffic" \
              "/Users/graceshao/Downloads/2025 CPD Redacted/2025 CPD Redacted  Traffic" \
    --year 2025

# add --dry-run to validate + print counts without writing
```

Output goes to `parquet/stops/<year>.parquet` (git-ignored, like all parquet). The
query layer (`tslite_ibis.py`) reads `parquet/stops.parquet` **plus** every
`parquet/stops/*.parquet`, so the new year is queryable immediately:

```python
from tslite_ibis import Stops, Agency
Stops().filter(year="2025").count_by("driver_race")          # derived at query time
Agency("CHICAGO POLICE").stops(year="2025").count()          # 224,851
```

## 2025 load result (verified)

- **2,062,325 rows** = 1,837,474 statewide + 224,851 CPD; schema identical to
  `stops.parquet` (97 cols, same order).
- **0** unparseable dates or times across all formats.
- IDs continue from the monolith's max (44,711,033 → …46,773,358).
- Lake Bluff (`13478`): 1,104 rows in the main files excluded, replaced by the
  1,517-row revision.
- Summary fields written NULL; `driver_race` / `outcome` / search rates derive
  correctly through `tslite_ibis` (statewide Black search rate 7.9% vs White 3.5%;
  CPD Black 2.1% vs White 0.4%).

## Known follow-ups

- **3 new agency codes** — `14162`, `14163`, `14164` (428 rows total) — are not in
  `parquet/agencies.parquet` (built from the 2023-era data), so their `AgencyName`
  is NULL and they have no census population for disparity math; add them to the
  agencies table if you need names/disparity for those agencies.
- The CPD "Supplementary" file is loaded as additional records (union), not
  deduped against the main CPD files.
- No 2025 gold-standard baseline exists to diff against; validation is row counts +
  parse-failure counts + reconciliation sanity, not a byte-for-byte `EXCEPT`.
