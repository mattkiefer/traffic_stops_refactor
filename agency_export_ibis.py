"""
agency_export_ibis.py — build the webapp's agencies.json from Parquet via Ibis.

Port of traffic_stops/webapp/agency_export.py (Django ORM) with two changes:
  * ~120,000 nested per-agency/year/race count queries collapse into 2 grouped
    Ibis queries → runs in seconds instead of ~a day.
  * output is a dict KEYED by agency name (one entry per agency), the lookup
    table the static page reads, plus an "Illinois statewide" entry.

    python3 agency_export_ibis.py                 # -> output/agencies.json

The per-agency payload matches the original: name, census_name, a per-year
chart_time_series of stop counts by race, latest_year_pcts (for the segmented
bar chart), big_numbers, demographics, missing_years text, copy_block, drive_url.
"""
import json
import os
import statistics
from collections import OrderedDict

import ibis
import polars as pl

from tslite_ibis import STOPS_PARQUET, AGENCIES_PARQUET, _base_table, _num

ibis.options.interactive = False

# --- config (mirrors the original) ----------------------------------------
YEARS = []          # filled in build() from the years actually present in the data
OUT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "agencies.json")
KEY_FIELD = "name"          # what to key the JSON on; "name" | "name_cased" | "code"
ILLINOIS_NAME = "Illinois statewide"
BIGLOCAL_URL = "https://biglocalnews.org/#/project/UHJvamVjdDpiYWI2Mzg3ZC1iMmZjLTQ2ZjUtOWY0Zi1lOTg4ZmEzMmUwM2M="
ILLINOIS_DEMO_PCTS = OrderedDict({
    "latino": 16.2, "white_nh": 61.2, "black": 13.6, "ai_an": 0.1,
    "h_opi": 0, "asian": 6, "other": 0.3, "two_or_more": 2.6,
})
# normalized driver_race label -> the json field name used by the chart
_RACE_FIELDS = {
    "Hispanic": "latino_drv_stops", "White": "wh_drv_stops", "Black": "blk_drv_stops",
    "Native American": "na_drv_stops",
    "Native Hawaiian/Pacific Islander": "nhpi_drv_stops", "Asian": "asian_drv_stops",
}
_RACE_LABELS = list(_RACE_FIELDS)


# ===========================================================================
# 1) Two grouped queries do all the counting.
# ===========================================================================
def _aggregate():
    t = _base_table()
    totals = (t.group_by("AgencyCode", "year").aggregate(
        total_stops=ibis._.count(),
        searches=t.search_conducted.cast("int64").sum(),
        citations=(t.outcome == "Citation").cast("int64").sum(),
    ).to_polars())
    races = (t.group_by("AgencyCode", "year", "driver_race")
             .aggregate(n=ibis._.count()).to_polars())
    return totals, races


def _index(totals, races):
    """Turn the two result frames into fast lookup dicts."""
    tot = {(r["AgencyCode"], r["year"]): r for r in totals.iter_rows(named=True)}
    rac = {}
    for r in races.iter_rows(named=True):
        rac[(r["AgencyCode"], r["year"], r["driver_race"])] = r["n"]
    return tot, rac


# ===========================================================================
# 2) Reshape into the per-agency payload (pure Python, ported from original).
# ===========================================================================
def shorten_year(year):
    return "'" + str(year)[-2:]


def missing_years_text(name, years):
    base = "IDOT has no traffic stops on file for " + name + " in "
    if len(years) == 1:
        return base + str(years[0]) + "."
    if len(years) == 2:
        return base + str(years[0]) + " or " + str(years[1]) + "."
    if len(years) > 2:
        return base + ", ".join(str(x) for x in years[:-1]) + " or " + str(years[-1]) + "."


def most_recent_year_data(m):
    total = float(m["total_stops"])
    pct = lambda k: m[k] / total * 100 if total else 0
    return OrderedDict({
        "latino_drv_stops_pct": pct("latino_drv_stops"),
        "wh_drv_stops_pct": pct("wh_drv_stops"),
        "blk_drv_stops_pct": pct("blk_drv_stops"),
        "na_drv_stops_pct": pct("na_drv_stops"),
        "nhpi_drv_stops_pct": pct("nhpi_drv_stops"),
        "asian_drv_stops_pct": pct("asian_drv_stops"),
    })


def _year_row(code, year, tot, rac):
    """One chart_time_series entry for an agency/year (or the statewide agg)."""
    t = tot.get((code, year))
    entry = OrderedDict({"year": int(year), "short_year": shorten_year(year)})
    for label, field in _RACE_FIELDS.items():
        entry[field] = rac.get((code, year, label), 0)
    entry["total_stops"] = t["total_stops"] if t else 0
    return entry


def _build_row(display_name, census_name, code, tot, rac, demographics,
               drive_url, missing_is_none=False):
    series, missing = [], []
    for year in YEARS:
        row = _year_row(code, year, tot, rac)
        if not row["total_stops"]:
            missing.append(int(year))
        series.append(row)

    complete = [x for x in series if x["total_stops"]]
    if not complete:
        return None                       # garbage row, no data in any year

    max_year = max(x["year"] for x in complete)
    max_data = next(x for x in series if x["year"] == max_year)
    t = tot.get((code, str(max_year)), {})

    return OrderedDict({
        "name": display_name,
        "census_name": census_name,
        "chart_time_series": series,
        "latest_year_pcts": most_recent_year_data(max_data),
        "big_numbers": {"year": max_year,
                        "stops": t.get("total_stops", 0),
                        "searches": t.get("searches", 0),
                        "citations": t.get("citations", 0)},
        "demographics": demographics,
        "missing_years": None if missing_is_none else missing_years_text(display_name, missing),
        "drive_url": drive_url,
    })


def build_copy(row):
    """Ported verbatim: avg annual stops + change in Black-driver share."""
    ts = row["chart_time_series"]
    complete = [x for x in ts if x["total_stops"]]
    if not complete:
        return None
    median_stops = statistics.median([x["total_stops"] for x in complete])
    median_f = f"{int(median_stops):,}" if median_stops else None
    min_year = min(x["year"] for x in complete)
    max_year = max(x["year"] for x in complete)
    e_blk, e_tot = next((x["blk_drv_stops"], x["total_stops"]) for x in ts if x["year"] == min_year)
    l_blk, l_tot = next((x["blk_drv_stops"], x["total_stops"]) for x in ts if x["year"] == max_year)
    e_pct = round(e_blk / e_tot * 100, 1)
    l_pct = round(l_blk / l_tot * 100, 1)
    if abs(l_pct - e_pct) < 1:
        cmp = "stayed about the same"
    elif l_pct > e_pct:
        cmp = "increased"
    else:
        cmp = "decreased"
    name = "Police agencies statewide" if row["name"] == ILLINOIS_NAME else row["name"]
    min_year_q = (str(min_year) if min_year != 2004 or row["name"] == ILLINOIS_NAME
                  else "2004, the first year the state began collecting data")
    copy = f"{name} started participating in the Illinois Traffic Stop Study in {min_year_q}. "
    if median_f:
        copy += f"The median number of annual traffic stops is {median_f}. "
    if min_year != max_year and l_blk > 50 and l_pct >= 5:
        copy += (f"The percentage share of drivers stopped who are Black has {cmp} "
                 f"from {e_pct}% in {min_year} to {l_pct}% in {max_year}.")
    return copy


def demographics_of(agency_row):
    """Agency.adult_pop_by_race(pct=True), ported. Census cols are text -> float."""
    total = _num(agency_row.get("total_pop"))
    if not total:
        return {}
    mapping = OrderedDict([("latino", "latino"), ("white_nh", "white_nh"),
                           ("black", "black_nh"), ("ai_an", "aian_nh"),
                           ("h_opi", "nhpi_nh"), ("asian", "asian_nh"),
                           ("other", "other"), ("two_or_more", "two_or_more")])
    out = OrderedDict()
    for label, col in mapping.items():
        v = _num(agency_row.get(col))
        if v is not None:
            out[label] = round(v / total * 100, 1)
    return out


def _display_name(agency_row):
    if KEY_FIELD == "code":
        return agency_row["code"]
    nc = agency_row.get("name_cased")
    if KEY_FIELD == "name_cased" and nc:
        return nc
    name = agency_row.get("name") or ""
    return nc if nc else name.title().replace("Us ", "US").replace(" Pd", "PD")


# ===========================================================================
# 3) Assemble the keyed JSON.
# ===========================================================================
def build():
    print("running 2 grouped queries over 44.7M rows ...", flush=True)
    totals, races = _aggregate()
    # Use whatever years the data contains so newly loaded years (e.g. 2025) are included.
    global YEARS
    YEARS = sorted({r["year"] for r in totals.iter_rows(named=True) if str(r["year"]).isdigit()})
    tot, rac = _index(totals, races)
    agencies = pl.read_parquet(AGENCIES_PARQUET)

    out = OrderedDict()

    # statewide first (no agency filter): aggregate all codes per year
    print("assembling statewide ...", flush=True)
    sw_tot, sw_rac = {}, {}
    for (code, year), r in tot.items():
        agg = sw_tot.setdefault(("STATE", year),
                                {"total_stops": 0, "searches": 0, "citations": 0})
        for k in agg:
            agg[k] += r[k] or 0
    for (code, year, race), n in rac.items():
        sw_rac[("STATE", year, race)] = sw_rac.get(("STATE", year, race), 0) + n
    sw = _build_row(ILLINOIS_NAME, "state of Illinois", "STATE", sw_tot, sw_rac,
                    ILLINOIS_DEMO_PCTS, BIGLOCAL_URL, missing_is_none=True)
    sw["copy_block"] = build_copy(sw)
    out[ILLINOIS_NAME] = sw

    # then one entry per agency
    print(f"assembling {agencies.height} agencies ...", flush=True)
    skipped = 0
    for a in agencies.iter_rows(named=True):
        name = _display_name(a)
        drive = ("https://drive.google.com/file/d/" + a["public_drive_id"]
                 if a.get("public_drive_id") else "")
        row = _build_row(name, a.get("census_name"), a["code"], tot, rac,
                         demographics_of(a), drive)
        if row is None:
            skipped += 1
            continue
        row["copy_block"] = build_copy(row)
        out[name] = row

    print(f"  {len(out)} keys written, {skipped} agencies skipped (no data)")
    return out


def main():
    data = build()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(data, f)
    size_mb = os.path.getsize(OUT_PATH) / 1e6
    print(f"wrote {OUT_PATH}  ({size_mb:.1f} MB, {len(data)} keys)")


if __name__ == "__main__":
    main()
