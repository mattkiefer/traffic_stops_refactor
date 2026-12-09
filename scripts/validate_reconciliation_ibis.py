"""
Validate every tslite_ibis reconciliation field against the legacy stored
summary columns, for 2004-2022 (the years the Django pipeline computed them;
2023 is excluded because it was left null — the reason we re-derive).

    python3 scripts/validate_reconciliation_ibis.py

Uses null-safe equality (null-vs-null counts as a match). Any large mismatch is
a real divergence to investigate; tiny ones are usually the port being a strict
superset (e.g. the PassengersSearchType fix).
"""
import os
import sys

import ibis

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tslite_ibis as T

t = ibis.read_parquet(T.STOPS_PARQUET).filter(ibis._.year != "2023")


def ne_nullsafe(a, b):
    """Null-safe inequality: both-null=match, exactly-one-null=mismatch.
    (Ibis .identical_to misbehaves on compound boolean expressions, so we
    build the null-safe compare explicitly.)"""
    return (a != b).fill_null(a.isnull() != b.isnull())

# derived expr, stored expr (stored bools are text "0"/"1")
fields = {
    "driver_race":              (T._driver_race(t),                       t.driver_race),
    "outcome":                  (T._outcome(t),                           t.outcome),
    "search_conducted":         (T._search_conducted(t),                  t.search_conducted == "1"),
    "search_hit":               (T._search_hit(t),                        t.search_hit == "1"),
    "consent_search_requested": (T._any_true(t, T._CONSENT_REQUESTED),    t.consent_search_requested == "1"),
    "consent_search_conducted": (T._consent_search_conducted(t),          t.consent_search_conducted == "1"),
    "dog_sniff":                (t[T._DOG_SNIFF].isin(T._TRUES).fill_null(False),   t.dog_sniff == "1"),
    "dog_search_conducted":     (t[T._DOG_SEARCHED].isin(T._TRUES).fill_null(False), t.dog_search_conducted == "1"),
    "dog_search_hit":           (T._dog_search_hit(t),                    t.dog_search_hit == "1"),
}

aggs = {name: ne_nullsafe(derived, stored).cast("int64").sum().name(name)
        for name, (derived, stored) in fields.items()}
aggs["total"] = t.count().name("total")

res = t.aggregate(**aggs).to_polars().row(0, named=True)
total = res["total"]
print(f"Validated {total:,} rows (2004-2022)\n")
print(f"{'field':26s} {'mismatches':>12s}  {'pct':>9s}  status")
worst = 0
for name in fields:
    n = res[name] or 0
    worst = max(worst, n)
    pct = 100 * n / total
    print(f"{name:26s} {n:>12,}  {pct:>8.4f}%  {'OK' if n == 0 else 'DIFF'}")
print(f"\nlargest mismatch: {worst:,} rows ({100*worst/total:.4f}%)")
