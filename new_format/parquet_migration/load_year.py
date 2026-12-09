#!/usr/bin/env python3
"""Parquet-native port of the Django load_<year> migrations: reads raw IDOT traffic files and writes one parquet/stops/<year>.parquet matching stops.parquet's 97-col schema."""

import argparse
import csv
import datetime
import glob
import os
import sys
import tempfile

import duckdb

# parquet_migration/ sits at the repo root, so the repo root is this file's grandparent dir.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STOPS_PARQUET = os.path.join(REPO_ROOT, "parquet", "stops.parquet")
AGENCIES_PARQUET = os.path.join(REPO_ROOT, "parquet", "agencies.parquet")
DEFAULT_OUT_DIR = os.path.join(REPO_ROOT, "parquet", "stops")

# Per-agency "Revised ..." files lack an AgencyCode column, so their code is matched by filename substring and that agency's rows are dropped from the main files as a full replacement.
REVISIONS = {
    "lake bluff": "13478",
}

# Chicago PD ships as a separate file with its own column names and no AgencyCode, so it is loaded as this fixed agency.
CPD_AGENCY_CODE = "13194"

# Maps each model field to its Chicago PD source column, ported from stops/migrations/0025_load_2023_cpd.py.
CPD_COLMAP = {
    "DateOfStop": "DATESTOP", "TimeOfStop": "TIMESTOP", "DurationOfStop": "DURATION",
    "ZIP": "ZIPCODE", "VehicleMake": "VEHMAKE", "VehicleYear": "VEHYEAR",
    "DriversYearofBirth": "YRBIRTH", "DriverSex": "DRSEX", "DriverRace": "DRRACE",
    "ReasonForStop": "REASSTOP", "TypeOfMovingViolation": "TYPEMOV", "ResultOfStop": "RESSTOP",
    "BeatLocationOfStop": "BEAT_I",
    "VehicleConsentSearchRequested": "VEHCONSREQ", "VehicleConsentGiven": "VEHCONSGIV",
    "VehicleSearchConducted": "VEHSRCHCOND", "VehicleSearchConductedBy": "VEHSRCHCONDBY",
    "VehicleContrabandFound": "VEHCONTRA", "VehicleDrugsFound": "VEHDRUGS",
    "VehicleDrugParaphernaliaFound": "VEHPARA", "VehicleAlcoholFound": "VEHALC",
    "VehicleWeaponFound": "VEHWEAP", "VehicleStolenPropertyFound": "VEHSTOLPROP",
    "VehicleOtherContrabandFound": "VEHOTHER", "VehicleDrugAmount": "VEHDRAMT",
    "DriverConsentSearchRequested": "DRCONSREQ", "DriverConsentGiven": "DRCONSGIV",
    "DriverSearchConducted": "DRVSRCHCOND", "DriverSearchConductedBy": "DRVSRCHCONDBY",
    "PassengerConsentSearchRequested": "PASSCONSREQ", "PassengerConsentGiven": "PASSCONSGIV",
    "PassengerSearchConducted": "PASSSRCHCOND", "PassengerSearchConductedBy": "PASSSRCHCONDBY",
    "DriverPassengerContrabandFound": "PASSDRVCONTRA", "DriverPassengerDrugsFound": "PASSDRVDRUGS",
    "DriverPassengerDrugParaphernaliaFound": "PASSDRVPARA", "DriverPassengerAlcoholFound": "PASSDRVALC",
    "DriverPassengerWeaponFound": "PASSDRVWEAP", "DriverPassengerStolenPropertyFound": "PASSDRVSTOLPROP",
    "DriverPassengerOtherContrabandFound": "PASSDRVOTHER", "DriverPassengerDrugAmount": "PASSDRVDRAMT",
    "PoliceDogPerformSniffOfVehicle": "DOGPERFSNIFF", "PoliceDogAlertIfSniffed": "DOGALERT",
    "PoliceDogVehicleSearched": "DOGALERTSRCH", "PoliceDogContrabandFound": "DOGALERTSRCHCONTRA",
    "PoliceDogDrugsFound": "DOGDRUG", "PoliceDogDrugParaphernaliaFound": "DOGPARA",
    "PoliceDogAlcoholFound": "DOGALC", "PoliceDogWeaponFound": "DOGWEAP",
    "PoliceDogStolenPropertyFound": "DOGSTOLPROP", "PoliceDogOtherContrabandFound": "DOGOTHER",
    "PoliceDogDrugAmount": "DOGDRAMT",
}

# Read as latin-1 so stray high bytes never break decoding.
CSV_ENCODING = "latin-1"

# Candidate date formats tried in order, keeping only the date part of DateOfStop.
DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y"]
# Candidate time formats tried in order, covering 24-hour and 12-hour AM/PM values.
TIME_FORMATS = ["%H:%M:%S", "%H:%M", "%I:%M:%S %p", "%I:%M %p"]


def read_header(path,delim=','):
    with open(path, encoding=CSV_ENCODING, newline="") as fh:
        return next(csv.reader(fh, delimiter=delim))


def convert_xlsx_to_txt(xlsx_path, out_dir, delim, encoding=CSV_ENCODING):
    """Convert the first (active) sheet of an .xlsx file to a delimited text file
    that read_csv() can consume. Dates/datetimes are written as plain strings so
    date_expr()/time_expr() can parse them the same way as the raw IDOT files.
    Returns the path to the written .txt file."""
    import openpyxl

    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    ws = wb.active

    name = os.path.splitext(os.path.basename(xlsx_path))[0] + ".txt"
    out_path = os.path.join(out_dir, name)

    with open(out_path, "w", encoding=encoding, newline="", errors="replace") as fh:
        writer = csv.writer(fh, delimiter=delim)
        for row in ws.iter_rows(values_only=True):
            cleaned = []
            for cell in row:
                if cell is None:
                    cleaned.append("")
                elif isinstance(cell, datetime.datetime):
                    if cell.time() == datetime.time(0, 0):
                        cleaned.append(cell.strftime("%Y-%m-%d"))
                    else:
                        cleaned.append(cell.strftime("%Y-%m-%d %H:%M:%S"))
                elif isinstance(cell, datetime.date):
                    cleaned.append(cell.strftime("%Y-%m-%d"))
                else:
                    cleaned.append(str(cell))
            writer.writerow(cleaned)

    wb.close()
    return out_path


def clean(col):
    """Return NULL for blank, whitespace-only, or '#REF!' cells and the original value otherwise."""
    return f"CASE WHEN trim(\"{col}\") IN ('', '#REF!') THEN NULL ELSE \"{col}\" END"


def date_expr(col):
    inner = ", ".join(f"try_strptime(split_part(trim(\"{col}\"), ' ', 1), '{f}')"
                       for f in DATE_FORMATS)
    return f"strftime(coalesce({inner}), '%Y-%m-%d')"


def time_expr(col):
    inner = ", ".join(f"try_strptime(trim(\"{col}\"), '{f}')" for f in TIME_FORMATS)
    return f"strftime(coalesce({inner}), '%H:%M:%S')"


def sql_str(path):
    return path.replace("'", "''")


def revision_code_for(filename):
    low = filename.lower()
    for token, code in REVISIONS.items():
        if token in low:
            return code
    return None


def classify(path, source_fields, delim=','):
    """Tag a file as CPD, statewide-main, or statewide-revision and return its agency code and column map."""
    name = os.path.basename(path)
    header = read_header(path, delim=delim)
    if "DATESTOP" in header:
        return {"path": path, "kind": "cpd", "code": CPD_AGENCY_CODE, "colmap": CPD_COLMAP, "delim":delim}
    if "AgencyCode" in header:
        missing = [f for f in source_fields if f not in header]
        if missing:
            sys.exit(f"{name}: missing expected columns {missing}")
        return {"path": path, "kind": "main", "code": None, "colmap": {}, "delim":delim}
    code = revision_code_for(name)
    if not code:
        sys.exit(f"{name}: no AgencyCode column and no REVISIONS entry matches the filename")
    return {"path": path, "kind": "revision", "code": code, "colmap": {}}


def build_staging_select(entry, source_fields, excluded_codes):
    """Build one SELECT that emits the common staging shape (AgencyCode plus the model fields) with cleaned, date/time-normalized cells."""
    colmap = entry["colmap"]
    parts = []
    if entry["code"] is not None:
        parts.append(f"'{entry['code']}' AS \"AgencyCode\"")
    else:
        parts.append(f"{clean('AgencyCode')} AS \"AgencyCode\"")

    for f in source_fields:
        src = colmap.get(f, f)
        if f == "DateOfStop":
            parts.append(f"{date_expr(src)} AS \"DateOfStop\"")
        elif f == "TimeOfStop":
            parts.append(f"{time_expr(src)} AS \"TimeOfStop\"")
        else:
            parts.append(f"{clean(src)} AS \"{f}\"")

    select = "  SELECT\n    " + ",\n    ".join(parts)
    frm = (f"\n  FROM read_csv('{sql_str(entry['path'])}', delim='{entry.get('delim', ',')}', header=true, "
           f"all_varchar=true, encoding='{CSV_ENCODING}')")
    where = ""
    if entry["kind"] == "main" and excluded_codes:
        codes = ", ".join(f"'{c}'" for c in sorted(excluded_codes))
        where = f'\n  WHERE "AgencyCode" NOT IN ({codes}) OR "AgencyCode" IS NULL'
    return select + frm + where


def max_existing_id(con, out_path):
    """Return the max stop id across the monolith and other per-year files, excluding the file being written."""
    sources = [STOPS_PARQUET]
    for p in sorted(glob.glob(os.path.join(DEFAULT_OUT_DIR, "*.parquet"))):
        if os.path.abspath(p) != os.path.abspath(out_path):
            sources.append(p)
    lits = ", ".join(f"'{sql_str(p)}'" for p in sources)
    return con.execute(
        f"SELECT max(CAST(id AS BIGINT)) FROM read_parquet([{lits}])").fetchone()[0] or 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--src-dir", required=True, nargs="+",
                    help="One or more directories of raw IDOT .txt files for the year")
    ap.add_argument("--year", required=True, help="Year label, e.g. 2025")
    ap.add_argument("--out", default=None,
                    help="Output parquet path (default: parquet/stops/<year>.parquet)")
    ap.add_argument("--glob", default="*.txt", help="Filename glob within each --src-dir")
    ap.add_argument("--dry-run", action="store_true", help="Validate and print counts without writing")
    ap.add_argument("--delim", default=",", help="Field delimiter in source files, e.g. '~'")
    args = ap.parse_args()

    out_path = args.out or os.path.join(DEFAULT_OUT_DIR, f"{args.year}.parquet")


    files = []
    for d in args.src_dir:
        files += glob.glob(os.path.join(d, args.glob))

    xlsx_files = []
    for d in args.src_dir:
        xlsx_files += glob.glob(os.path.join(d, "*.xlsx"))

    if xlsx_files:
        tmp_dir = tempfile.mkdtemp(prefix="xlsx_convert_")
        print(f"Found {len(xlsx_files)} .xlsx file(s) to convert:")
        for xlsx_path in sorted(xlsx_files):
            converted = convert_xlsx_to_txt(xlsx_path, tmp_dir, delim=args.delim)
            print(f"  {os.path.basename(xlsx_path)} -> {converted}")
            files.append(converted)

    files = sorted(files)

    if not files:
        sys.exit(f"No files matched {args.glob!r} (or .xlsx) in {args.src_dir}")



    con = duckdb.connect()

    # Read the 97-col target schema from the monolith so this loader never drifts from the query layer.
    target_cols = [r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM '{sql_str(STOPS_PARQUET)}'").fetchall()]

    # The raw 2012+ fields the files carry are everything between AgencyName and the first older-schema field.
    lo = target_cols.index("DateOfStop")
    hi = target_cols.index("SearchConducted")
    source_fields = target_cols[lo:hi]
    staged_cols = ["AgencyCode"] + source_fields

    entries = [classify(p, source_fields, delim=args.delim) for p in files]
    excluded_codes = {e["code"] for e in entries if e["kind"] == "revision"}

    print(f"Year {args.year}: {len(files)} file(s)")
    for e in entries:
        print(f"  {os.path.basename(e['path']):52s} {e['kind']}"
              + (f" -> agency {e['code']}" if e["code"] else ""))
    if excluded_codes:
        print(f"  excluded agency codes from main files: {sorted(excluded_codes)}")

    staging = "\n  UNION ALL\n".join(
        build_staging_select(e, source_fields, excluded_codes) for e in entries)

    max_id = max_existing_id(con, out_path)

    # Project the union into the exact 97-col order, joining agency names and writing summary fields NULL.
    final_parts = []
    for col in target_cols:
        if col == "id":
            expr = f"CAST({max_id} + rn AS VARCHAR)"
        elif col == "year":
            expr = f"'{args.year}'"
        elif col == "record_ref":
            expr = f"'{args.year}-' || CAST(rn AS VARCHAR)"
        elif col == "AgencyName":
            expr = "a.name"
        elif col == "Agency_id":
            expr = "CAST(a.id AS VARCHAR)"
        elif col in staged_cols:
            expr = f'n."{col}"'
        else:
            expr = "NULL"
        final_parts.append(f"    {expr} AS \"{col}\"")

    final_select = (
        "WITH staged AS (\n" + staging + "\n),\n"
        "numbered AS (SELECT *, row_number() OVER () AS rn FROM staged)\n"
        "SELECT\n" + ",\n".join(final_parts) + "\n"
        f"FROM numbered n\n"
        f"LEFT JOIN '{sql_str(AGENCIES_PARQUET)}' a ON a.code = n.\"AgencyCode\""
    )

    con.execute(f"CREATE TEMP VIEW final AS {final_select}")
    total = con.execute("SELECT count(*) FROM final").fetchone()[0]
    bad_date = con.execute('SELECT count(*) FROM final WHERE "DateOfStop" IS NULL').fetchone()[0]
    bad_time = con.execute('SELECT count(*) FROM final WHERE "TimeOfStop" IS NULL').fetchone()[0]
    no_agency = con.execute('SELECT count(*) FROM final WHERE "AgencyName" IS NULL').fetchone()[0]
    id_lo, id_hi = con.execute(
        'SELECT min(CAST(id AS BIGINT)), max(CAST(id AS BIGINT)) FROM final').fetchone()

    print("\n=== validation ===")
    print(f"  rows written .......... {total:,}")
    print(f"  id range .............. {id_lo:,} .. {id_hi:,} (continues max {max_id:,})")
    print(f"  unparseable DateOfStop  {bad_date:,}")
    print(f"  unparseable TimeOfStop  {bad_time:,}")
    print(f"  rows w/ no AgencyName .. {no_agency:,}")

    if args.dry_run:
        print("\n[dry-run] not writing parquet.")
        return

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    con.execute(f"COPY (SELECT * FROM final) TO '{sql_str(out_path)}' "
                f"(FORMAT parquet, COMPRESSION zstd)")
    print(f"\nWrote {total:,} rows -> {out_path} ({os.path.getsize(out_path)/1e6:.1f} MB)")


if __name__ == "__main__":
    main()
