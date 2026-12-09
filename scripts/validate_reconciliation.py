"""
Validate the tslite reconciliation expressions against the legacy stored
summary columns. For 2004-2022 the Django pipeline computed driver_race /
search_conducted / outcome; our re-derived values should match them row-for-row.
(2023 is excluded because the legacy pipeline never computed them there — that
gap is exactly why tslite re-derives instead of trusting the stored columns.)

    python3 scripts/validate_reconciliation.py
"""
import os
import sys
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tslite import (STOPS_PARQUET, _derive_driver_race, _derive_outcome,
                    _derive_search_conducted)

lf = pl.scan_parquet(STOPS_PARQUET).filter(pl.col("year") != "2023")

check = (
    lf.select(
        stored_race=pl.col("driver_race"),
        derived_race=_derive_driver_race(),
        stored_outcome=pl.col("outcome"),
        derived_outcome=_derive_outcome(),
        stored_search=(pl.col("search_conducted") == "1"),
        derived_search=_derive_search_conducted(),
    )
    .select(
        race_mismatch=(pl.col("stored_race") != pl.col("derived_race")).sum(),
        outcome_mismatch=(pl.col("stored_outcome") != pl.col("derived_outcome")).sum(),
        search_mismatch=(pl.col("stored_search") != pl.col("derived_search")).sum(),
        total=pl.len(),
    )
    .collect()
)

row = check.row(0, named=True)
total = row["total"]
print(f"Validated {total:,} rows (2004-2022)\n")
for field in ("race", "outcome", "search"):
    n = row[f"{field}_mismatch"] or 0
    pct = 100 * n / total
    flag = "OK" if n == 0 else "DIFF"
    print(f"  {field:8s} mismatches: {n:>12,}  ({pct:.4f}%)  [{flag}]")

print("\nNote: null-vs-null counts as a match here; small nonzero counts are\n"
      "usually stored-column nulls the legacy code left behind (e.g. it skipped\n"
      "rows) vs. our uniform derivation. Investigate any large mismatch.")
