# Using `tslite_ibis`

A query layer over the Illinois traffic-stops data (44.7M stops, 2004–2023).
No database, no Django — just import and ask questions.

## Setup

First make sure the Parquet data files are in `parquet/` (they are not in the
repo). Download them here and unpack into `parquet/`:
https://drive.google.com/file/d/1csQwUwOdB8WpMVqtVuxQ4Z2BVO-Bb1Hw/view?usp=sharing

Open Python **in the project folder** and import the two objects:

```python
from tslite_ibis import Agency, Stops
```

(If you get `ModuleNotFoundError: No module named 'tslite_ibis'`, you're not in the
project folder — `cd` there first, or in IDLE open a file from the folder and press F5.)

## The mental model

- **`Stops()`** = all traffic stops, ready to narrow.
- **`Agency("CHICAGO POLICE")`** = one police department.
- You **chain** methods to build a query (instant, reads nothing), then
  **materialize** it at the end (`.count()`, `.count_by()`, `.rate_by()`, `.to()`).
  Nothing touches the data until you materialize.

## Narrowing (returns another query)

- `.filter(year=2023, driver_race="Black")`: keep rows matching every field (AND)
- `.searches()`: keep only stops where a search happened
- `.select("year", "AgencyName")`: keep only these columns
- `.typed()`: add real date/int columns (`date`, `vehicle_year`, …)
- `.where(predicate)`: escape hatch for ranges/OR (see bottom)

## Getting answers (materializes)

- `.count()`: a number
- `.count_by("driver_race")`: a breakdown table (Polars)
- `.count_by("driver_race", "outcome")`: a cross-tab
- `.rate_by("driver_race", metric="search_hit")`: per-group count + rate
- `.to("polars" | "pandas" | "arrow")`: the rows as a dataframe
- `.head(10)`: first N rows (still a query; add `.to(...)`)
- `.sql()`: the exact SQL the query compiles to

`rate_by` metrics: `search_conducted`, `search_hit`, `consent_search_conducted`,
`consent_search_requested`, `dog_sniff`, `dog_search_conducted`, `dog_search_hit`,
or `"citation"`.

## Agency-specific

```python
a = Agency("CHICAGO POLICE")
a.stops(year=2023)                 # this agency's stops (a Stops query)
a.disparity(year=2023, race="Black")   # stop-share ÷ population-share  -> 1.82
a.pop_share("Black")               # share of driving-age pop that is Black
a.stop_share(2023, "Black")        # share of stops with a Black driver

Agency.find("NAPERVILLE")          # search when unsure of the exact name
Agency.all()                       # the full agency table
```

## The value vocabulary

- **`driver_race`**: `White`, `Black`, `Hispanic`, `Asian`, `Native American`,
  `Native Hawaiian/Pacific Islander`
- **`outcome`**: `Citation`, `Written Warning`, `Verbal Warning`
- **boolean fields** (`search_conducted`, `search_hit`, …): `True` / `False`
- **`year`**: `2023` or `"2023"` (both work), range 2004–2023

## Common recipes

```python
# how many stops?
Stops().filter(year=2023).count()                          # statewide
Agency("CHICAGO POLICE").stops(year=2023).count()          # one agency

# breakdown by race
Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race")

# search & hit rates by race (the disparity signal)
Stops().filter(year=2023).rate_by("driver_race", metric="search_hit")

# a number tracked over time
for yr in range(2004, 2024):
    print(yr, Agency("CICERO POLICE").stops(year=yr, driver_race="Black").count())

# population disparity
Agency("NAPERVILLE POLICE").disparity(year=2023, race="Black")

# get rows out / save to a spreadsheet
df = Agency("CHICAGO POLICE").stops(year=2023, driver_race="Black").to("pandas")
Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race") \
    .write_csv("preview/cpd_2023_by_race.csv")

# see the exact SQL behind a result (for fact-checking)
print(Stops().filter(year=2023, driver_race="Black").sql())
```

## Escape hatches

For a range or an OR that `.filter()` can't express, build an Ibis predicate off `.t`:

```python
s = Stops()
s.where(s.t.year.isin(["2021", "2022", "2023"])).count()
# use try_cast (not cast) on raw text columns — bad values become null instead
# of erroring, since the archive is all text and some values are messy:
s.where(s.t.DriversYearofBirth.try_cast("int32") < 1950).count()
```

## Two reminders

- **At a `>>>` prompt**, typing an expression prints its result. **In a script file**,
  wrap it in `print(...)` or you'll see nothing.
- `tslite_ibis` re-derives `driver_race` / `search_*` / `outcome` from the raw data,
  so they're correct for **every** year including 2023 (where the old stored values
  were blank).
```
