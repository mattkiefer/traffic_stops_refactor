"""
SQL-transparent query layer over the traffic-stops
Parquet, built on Ibis (deferred expressions compiled to DuckDB, swappable to
Postgres/BigQuery/Snowflake).

    from tslite_ibis import Agency, Stops

    Agency("CHICAGO POLICE").stops(year=2023).count()
    Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race")
    Stops().filter(year=2023, search_conducted=True).count()
    Stops().filter(year=2023).rate_by("driver_race", metric="search_conducted")
    Agency("CHICAGO POLICE").disparity(year=2023, race="Black")
    Stops().filter(year=2023).sql()

"""
import functools
import operator
import glob
import os

import duckdb
import ibis
import polars as pl

ibis.options.interactive = False

_HERE = os.path.dirname(os.path.abspath(__file__))
PARQUET_DIR = os.path.join(_HERE, "parquet")
STOPS_PARQUET = os.path.join(PARQUET_DIR, "stops.parquet")
# Per-year files added post-export live in parquet/stops/<year>.parquet
# (written by parquet_migration/load_year.py) and share stops.parquet's schema.
STOPS_YEAR_DIR = os.path.join(PARQUET_DIR, "stops")
AGENCIES_PARQUET = os.path.join(PARQUET_DIR, "agencies.parquet")


def _stops_sources():
    """Return yearly files whose year is not already represented in the monolith."""
    con = duckdb.connect()
    existing = {
        str(row[0])
        for row in con.execute(
            f'Select cast("year" as varchar) FROM read_parquet(\'{STOPS_PARQUET}\')'
            ' GROUP BY 1'
        ).fetchall()
    }

    sources = [STOPS_PARQUET]
    for path in sorted(glob.glob(os.path.join(STOPS_YEAR_DIR, "*.parquet"))):
        source_years = {
            str(row[0])
            for row in con.execute(
                f'Select cast("year" as varchar) FROM read_parquet(\'{path}\')'
                ' GROUP BY 1'
            ).fetchall()
        }
        if not source_years or source_years.isdisjoint(existing):
            sources.append(path)
    con.close()
    return sources


# Reconciliation layer — ported rule-for-rule from stops/models.py Stop.get_*.
# The raw data spans three schema eras with coded ("1") and worded ("Caucasian")
# values; these expressions normalize them. We re-derive (never read the stored
# summary columns) because the 2023 load left those null.

_TRUES = ["1", "1.00", "Yes", "True"]

# column groups (names as they exist in the Parquet)
_SEARCH_DIRECT = ["VehicleSearchConducted", "DriverSearchConducted",
                  "PassengerSearchConducted", "SearchConducted"]
_CONSENT_GIVEN = ["WasConsentSearchPerformed", "VehicleConsentGiven",
                  "DriverConsentGiven", "PassengerConsentGiven"]
# NB: real column is 'PassengersSearchType' (plural); legacy models.py referenced
# a non-existent singular 'PassengerSearchType' — a latent bug we fix here.
_CONSENT_TYPE = ["DriverSearchType", "PassengersSearchType", "VehicleSearchType",
                 "Passenger1SearchType", "Passenger2SearchType", "Passenger3SearchType",
                 "Passenger4SearchType", "Passenger5SearchType", "Passenger6SearchType"]
_CONSENT_REQUESTED = ["VehicleConsentSearchRequested", "DriverConsentSearchRequested",
                      "PassengerConsentSearchRequested", "ConsentSearchRequested"]
_CONSENT_HIT = ["WasConsentContrabandFound", "ConsentDrugsFound", "ConsentAlcoholFound",
                "ConsentParaphernaliaFound", "ConsentWeaponFound",
                "ConsentStolenPropertyFound", "ConsentOtherContrabandFound"]
# found-columns for a general search hit (matches get_search_hit exactly;
# note DriverPassengerContrabandFound is intentionally NOT in the legacy list)
_SEARCH_HIT_FOUND = [
    "VehicleContrabandFound", "VehicleDrugsFound", "VehicleDrugParaphernaliaFound",
    "VehicleAlcoholFound", "VehicleWeaponFound", "VehicleStolenPropertyFound",
    "VehicleOtherContrabandFound", "DriverPassengerDrugsFound",
    "DriverPassengerDrugParaphernaliaFound", "DriverPassengerAlcoholFound",
    "DriverPassengerWeaponFound", "DriverPassengerStolenPropertyFound",
    "DriverPassengerOtherContrabandFound", "DrugsFound", "AlcoholFound",
    "WeaponFound", "ParaphernaliaFound", "StolenPropertyFound", "OtherContrabandFound",
]
_DOG_SNIFF = "PoliceDogPerformSniffOfVehicle"
_DOG_SEARCHED = "PoliceDogVehicleSearched"
_DOG_HIT = ["PoliceDogContrabandFound", "PoliceDogDrugsFound",
            "PoliceDogDrugParaphernaliaFound", "PoliceDogAlcoholFound",
            "PoliceDogWeaponFound", "PoliceDogStolenPropertyFound",
            "PoliceDogOtherContrabandFound"]

# every derived boolean summary column, for filter() bool handling
_DERIVED_BOOL = {"search_conducted", "search_hit", "consent_search_requested",
                 "consent_search_conducted", "dog_sniff", "dog_search_conducted",
                 "dog_search_hit"}


def _any_true(t, cols):
    return functools.reduce(operator.or_, [t[c].isin(_TRUES).fill_null(False) for c in cols])


def _any_eq(t, cols, value):
    return functools.reduce(operator.or_, [(t[c] == value).fill_null(False) for c in cols])


def _consent_search_conducted(t):
    return _any_true(t, _CONSENT_GIVEN) | _any_eq(t, _CONSENT_TYPE, "Consent")


def _search_conducted(t):
    return _any_true(t, _SEARCH_DIRECT) | _consent_search_conducted(t)


def _consent_search_hit(t):
    return _any_true(t, _CONSENT_HIT)


def _dog_search_hit(t):
    return _any_true(t, _DOG_HIT)


def _search_hit(t):
    found = _any_true(t, _SEARCH_HIT_FOUND) | _consent_search_hit(t) | _dog_search_hit(t)
    return _search_conducted(t) & found


def _driver_race(t):
    c = t.DriverRace
    return ibis.cases(
        (c.isin(["Caucasian", "1", "1.00"]), "White"),
        (c.isin(["African American", "2", "2.00"]), "Black"),
        (c.isin(["Native American/Alaskan", "3", "3.00"]), "Native American"),
        (c.isin(["Hispanic", "4", "4.00"]), "Hispanic"),
        (c.isin(["Asian/Pacific Islander", "5", "5.00"]), "Asian"),
        (c.isin(["6", "6.00"]), "Native Hawaiian/Pacific Islander"),
        else_=None,
    )


def _outcome(t):
    c = t.ResultOfStop
    return ibis.cases(
        (c.isin(["1", "1.00", "Citation"]), "Citation"),
        (c.isin(["2", "2.00", "Written Warning"]), "Written Warning"),
        (c.isin(["3", "3.00", "Verbal Warning"]), "Verbal Warning"),
        else_=None,
    )


def _derive_all(t):
    """Add every normalized summary column to the base table."""
    return t.mutate(
        driver_race=_driver_race(t),
        outcome=_outcome(t),
        search_conducted=_search_conducted(t),
        search_hit=_search_hit(t),
        consent_search_requested=_any_true(t, _CONSENT_REQUESTED),
        consent_search_conducted=_consent_search_conducted(t),
        dog_sniff=t[_DOG_SNIFF].isin(_TRUES).fill_null(False),
        dog_search_conducted=t[_DOG_SEARCHED].isin(_TRUES).fill_null(False),
        dog_search_hit=_dog_search_hit(t),
    )


def _base_table():
    return _derive_all(ibis.read_parquet(_stops_sources()))


def _as_str(v):
    if isinstance(v, bool):
        return "1" if v else "0"
    return str(v)


def _num(v):
    """Coerce a text/None census value to float, or None."""
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# maps a driver_race label -> the agencies.parquet census population column
_RACE_TO_CENSUS = {
    "White": "white_nh", "Black": "black_nh", "Hispanic": "latino",
    "Asian": "asian_nh", "Native American": "aian_nh",
    "Native Hawaiian/Pacific Islander": "nhpi_nh",
}


class Stops:
    """Lazy, chainable, immutable view over stops.parquet (Ibis/DuckDB)."""

    def __init__(self, t=None):
        self._t = _base_table() if t is None else t

    # --- narrowing -------------------------------------------------------
    def filter(self, **kw):
        t = self._t
        for col, val in kw.items():
            if col in _DERIVED_BOOL and isinstance(val, bool):
                t = t.filter(t[col] == val)
            else:
                t = t.filter(t[col].cast("string") == _as_str(val))
        return Stops(t)

    def where(self, predicate):
        """Escape hatch: pass an Ibis predicate built from `.t`."""
        return Stops(self._t.filter(predicate))

    def select(self, *cols):
        return Stops(self._t.select(list(cols)))

    def searches(self):
        return self.filter(search_conducted=True)

    def typed(self):
        """Add typed companion columns on top of the lossless text archive:
        date, vehicle_year, driver_yob, duration_min, year_int. Bad/blank values
        become null (try_cast), never errors."""
        t = self._t
        return Stops(t.mutate(
            date=t.DateOfStop.try_cast("date"),
            year_int=t.year.try_cast("int32"),
            vehicle_year=t.VehicleYear.try_cast("int32"),
            driver_yob=t.DriversYearofBirth.try_cast("int32"),
            duration_min=t.DurationOfStop.try_cast("int32"),
        ))

    # --- aggregating -----------------------------------------------------
    def count(self):
        return self._t.count().to_pyarrow().as_py()

    def count_by(self, *cols):
        return (self._t.group_by(list(cols))
                .aggregate(len=ibis._.count())
                .order_by(ibis.desc("len")).to_polars())

    def _metric_expr(self, t, metric):
        """A boolean metric column: a derived bool field name, or 'citation'."""
        if metric == "citation":
            return t.outcome == "Citation"
        if metric in _DERIVED_BOOL:
            return t[metric]
        raise ValueError(f"metric must be one of {_DERIVED_BOOL | {'citation'}}, got {metric!r}")

    def rate_by(self, *cols, metric="search_conducted"):
        """Per-group stop count, metric count, and rate. e.g.
        .rate_by('driver_race', metric='search_hit')."""
        t = self._t
        m = self._metric_expr(t, metric)
        g = t.group_by(list(cols)).aggregate(
            stops=ibis._.count(),
            n=m.cast("int64").sum(),
        )
        g = g.mutate(rate=(g.n / g.stops).round(4)).order_by(ibis.desc("stops"))
        return g.rename({metric: "n"}).to_polars()

    # --- materializing ---------------------------------------------------
    def head(self, n=10):
        return Stops(self._t.limit(n))

    def to(self, frame="polars"):
        if frame == "polars":
            return self._t.to_polars()
        if frame == "pandas":
            return self._t.to_pandas()
        if frame == "arrow":
            return self._t.to_pyarrow()
        raise ValueError(f"frame must be polars|pandas|arrow, got {frame!r}")

    @property
    def t(self):
        """Underlying Ibis table expression, for building `.where` predicates."""
        return self._t

    def sql(self):
        """The exact SQL Ibis will compile and DuckDB will run."""
        return str(ibis.to_sql(self._t))

    def __repr__(self):
        return f"<Stops(ibis): {self._t.head(5).to_polars().height}-row preview>"


class Agency:
    _catalog = None

    def __init__(self, code_or_name):
        cat = self._agencies()
        key = str(code_or_name).strip().upper()
        hit = cat.filter(
            (pl.col("code").cast(pl.Utf8).str.to_uppercase() == key)
            | (pl.col("name").cast(pl.Utf8).str.to_uppercase() == key))
        if hit.height == 0:
            raise KeyError(f"No agency matching {code_or_name!r}; try Agency.find(...)")
        self._row = hit.row(0, named=True)
        self.code, self.name = self._row["code"], self._row["name"]

    @classmethod
    def _agencies(cls):
        if cls._catalog is None:
            cls._catalog = pl.read_parquet(AGENCIES_PARQUET)
        return cls._catalog

    @classmethod
    def all(cls):
        return cls._agencies()

    @classmethod
    def find(cls, substring):
        return cls._agencies().filter(
            pl.col("name").cast(pl.Utf8).str.to_uppercase()
            .str.contains(str(substring).upper(), literal=True))

    def stops(self, **kw):
        return Stops().filter(AgencyCode=self.code, **kw)

    # --- census-backed disparity metrics --------------------------------
    def pop_share(self, race="Black"):
        """Share of the agency's 18+ census population that is `race`.
        Census columns are text in the lossless archive, so coerce to float."""
        col = _RACE_TO_CENSUS.get(race)
        total = _num(self._row.get("total_pop"))
        race_pop = _num(self._row.get(col)) if col else None
        if not total or race_pop is None:
            return None
        return race_pop / total

    def stop_share(self, year, race="Black"):
        """Share of this agency's stops in `year` whose driver is `race`."""
        total = self.stops(year=year).count()
        if not total:
            return None
        return self.stops(year=year, driver_race=race).count() / total

    def disparity(self, year, race="Black"):
        """stop-share / population-share. >1 = stopped more than population share."""
        ps, ss = self.pop_share(race), self.stop_share(year, race)
        if not ps or ss is None:
            return None
        return round(ss / ps, 2)

    def __repr__(self):
        return f"<Agency code={self.code!r} name={self.name!r}>"
