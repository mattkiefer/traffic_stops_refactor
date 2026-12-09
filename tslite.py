"""
tslite — a lightweight, object-flavored query wrapper over the traffic-stops
Parquet files. NOT an ORM: there is no database and no row-to-object mapping.
Each object just builds a *lazy* Polars query and only touches data when you
materialize it, so `Agency("CHICAGO POLICE").stops(year=2023)` shrinks 44.7M
rows to the slice you want before anything is read into memory.

Everything is Apache-Arrow backed, so you can hand the result back as Polars
(default), pandas, or Arrow at zero copy:

    from tslite import Agency, Stops

    Agency("CHICAGO POLICE").stops(year=2023).count()
    Agency("CHICAGO POLICE").stops(year=2023, driver_race="Black").to("pandas")
    Stops().filter(year=2023).count_by("driver_race")
    Stops().filter(year=2023, search_conducted=True).count()
"""
import glob
import os
import polars as pl

_HERE = os.path.dirname(os.path.abspath(__file__))
PARQUET_DIR = os.path.join(_HERE, "parquet")
STOPS_PARQUET = os.path.join(PARQUET_DIR, "stops.parquet")
# Per-year files added post-export live in parquet/stops/<year>.parquet and share the schema.
STOPS_YEAR_DIR = os.path.join(PARQUET_DIR, "stops")
AGENCIES_PARQUET = os.path.join(PARQUET_DIR, "agencies.parquet")


def _stops_sources():
    """The historical monolith plus any per-year files, all sharing one schema."""
    return [STOPS_PARQUET] + sorted(glob.glob(os.path.join(STOPS_YEAR_DIR, "*.parquet")))

# ---------------------------------------------------------------------------
# Reconciliation layer.  Ported from the legacy Django Stop.get_* methods
# (stops/models.py).  The raw files use three different schema eras and a mix
# of coded ("1") and worded ("Caucasian") values; these expressions normalize
# them.  We ALWAYS re-derive rather than read the stored summary columns,
# because the 2023 load never had them computed (all null) — and 2023+ is the
# whole point of the investigation.  For 2004-2022 the derived values should
# match the stored ones (see scripts/validate_reconciliation.py).
# ---------------------------------------------------------------------------
_TRUES = ["1", "1.00", "Yes", "True"]

# columns whose value-in-_TRUES means "a search happened"
_SEARCH_TRUE_COLS = [
    "VehicleSearchConducted", "DriverSearchConducted", "PassengerSearchConducted",
    "SearchConducted", "WasConsentSearchPerformed",
    "VehicleConsentGiven", "DriverConsentGiven", "PassengerConsentGiven",
]
# columns whose value == 'Consent' means a (consent) search happened
_CONSENT_TYPE_COLS = [
    # NB: the real column is 'PassengersSearchType' (plural). Legacy
    # models.py referenced 'PassengerSearchType' (singular), which was never
    # an actual field — a latent bug in the original get_consent_search logic.
    "DriverSearchType", "PassengersSearchType", "VehicleSearchType",
    "Passenger1SearchType", "Passenger2SearchType", "Passenger3SearchType",
    "Passenger4SearchType", "Passenger5SearchType", "Passenger6SearchType",
]


def _derive_driver_race():
    c = pl.col("DriverRace")
    return (
        pl.when(c.is_in(["Caucasian", "1", "1.00"])).then(pl.lit("White"))
        .when(c.is_in(["African American", "2", "2.00"])).then(pl.lit("Black"))
        .when(c.is_in(["Native American/Alaskan", "3", "3.00"])).then(pl.lit("Native American"))
        .when(c.is_in(["Hispanic", "4", "4.00"])).then(pl.lit("Hispanic"))
        .when(c.is_in(["Asian/Pacific Islander", "5", "5.00"])).then(pl.lit("Asian"))
        .when(c.is_in(["6", "6.00"])).then(pl.lit("Native Hawaiian/Pacific Islander"))
        .otherwise(None).alias("driver_race")
    )


def _derive_outcome():
    c = pl.col("ResultOfStop")
    return (
        pl.when(c.is_in(["1", "1.00", "Citation"])).then(pl.lit("Citation"))
        .when(c.is_in(["2", "2.00", "Written Warning"])).then(pl.lit("Written Warning"))
        .when(c.is_in(["3", "3.00", "Verbal Warning"])).then(pl.lit("Verbal Warning"))
        .otherwise(None).alias("outcome")
    )


def _derive_search_conducted():
    parts = [pl.col(c).is_in(_TRUES).fill_null(False) for c in _SEARCH_TRUE_COLS]
    parts += [(pl.col(c) == "Consent").fill_null(False) for c in _CONSENT_TYPE_COLS]
    return pl.any_horizontal(*parts).alias("search_conducted")


def _derive_summary(lf):
    """Re-derive the normalized summary columns from raw fields, overriding any
    stored (and for 2023, missing) values."""
    return lf.with_columns(
        _derive_driver_race(),
        _derive_outcome(),
        _derive_search_conducted(),
    )


def _as_str(v):
    """Match the all-varchar Parquet: booleans -> '1'/'0', everything -> str."""
    if isinstance(v, bool):
        return "1" if v else "0"
    return str(v)


class Stops:
    """A lazy, chainable view over stops.parquet. Immutable: each call returns
    a new Stops so you can branch queries without side effects."""

    # summary columns re-derived as real dtypes (see _derive_summary)
    _DERIVED_BOOL = {"search_conducted"}

    def __init__(self, lf=None):
        # Only derive when opening the base file; internal chaining passes an
        # already-derived LazyFrame through untouched.
        self._lf = _derive_summary(pl.scan_parquet(_stops_sources())) if lf is None else lf

    # --- narrowing -------------------------------------------------------
    def filter(self, **kw):
        """Equality filters, e.g. .filter(year=2023, driver_race='Black') or
        .filter(search_conducted=True). Text columns compare as text (matching
        the archive); the re-derived boolean columns compare as real booleans."""
        lf = self._lf
        for col, val in kw.items():
            if col in self._DERIVED_BOOL and isinstance(val, bool):
                lf = lf.filter(pl.col(col) == pl.lit(val))
            else:
                lf = lf.filter(pl.col(col).cast(pl.Utf8) == _as_str(val))
        return Stops(lf)

    def where(self, expr):
        """Escape hatch: pass a raw Polars expression for anything filter()
        can't express (ranges, OR, contains, ...)."""
        return Stops(self._lf.filter(expr))

    def select(self, *cols):
        return Stops(self._lf.select(list(cols)))

    def searches(self):
        """Convenience: only stops where a search was conducted."""
        return self.filter(search_conducted=True)

    # --- aggregating -----------------------------------------------------
    def count(self):
        """Total matching rows (int)."""
        return self._lf.select(pl.len()).collect().item()

    def count_by(self, *cols):
        """Group counts as a Polars DataFrame, biggest first."""
        return (self._lf.group_by(list(cols)).len()
                .sort("len", descending=True).collect())

    # --- materializing ---------------------------------------------------
    def head(self, n=10):
        return Stops(self._lf.head(n))

    def to(self, frame="polars"):
        """Materialize as 'polars' (default), 'pandas', or 'arrow'."""
        df = self._lf.collect()
        if frame == "polars":
            return df
        if frame == "pandas":
            return df.to_pandas()
        if frame == "arrow":
            return df.to_arrow()
        raise ValueError(f"frame must be polars|pandas|arrow, got {frame!r}")

    @property
    def lazy(self):
        """The underlying Polars LazyFrame, for power users."""
        return self._lf

    def __repr__(self):
        head = self._lf.head(5).collect()
        return f"<Stops: preview of first {head.height} rows>\n{head}"


class Agency:
    """One police agency, looked up by IDOT code or name (case-insensitive)."""

    _catalog = None  # cached small agencies table

    def __init__(self, code_or_name):
        cat = self._agencies()
        key = str(code_or_name).strip().upper()
        hit = cat.filter(
            (pl.col("code").cast(pl.Utf8).str.to_uppercase() == key)
            | (pl.col("name").cast(pl.Utf8).str.to_uppercase() == key)
        )
        if hit.height == 0:
            raise KeyError(f"No agency matching {code_or_name!r}. "
                           f"Try Agency.find('{code_or_name}') to search.")
        row = hit.row(0, named=True)
        self.code = row["code"]
        self.name = row["name"]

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
        """Search agencies whose name contains `substring` (case-insensitive)."""
        return cls._agencies().filter(
            pl.col("name").cast(pl.Utf8).str.to_uppercase()
            .str.contains(str(substring).upper(), literal=True))

    def stops(self, **kw):
        """This agency's stops, optionally narrowed: .stops(year=2023)."""
        return Stops().filter(AgencyCode=self.code, **kw)

    def __repr__(self):
        return f"<Agency code={self.code!r} name={self.name!r}>"
