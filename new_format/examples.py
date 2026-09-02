# Ibis examples
from tslite_ibis import Agency, Stops

# Return count
Stops().filter(year=2023).count()

# One agency's stops in 2023
Agency("CHICAGO POLICE").stops(year=2023).count()

# Narrowing by fields
Agency("CHICAGO POLICE").stops(year=2023, driver_race="Black", search_conducted=True).count()

# Stops by race for one agency/year:
Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race")

# Cross-tab: race x outcome:
Stops().filter(year=2023).count_by("driver_race", "outcome")


# Rates 
# Search rate, hit rate, and citation rate by race, statewide 2023:
Stops().filter(year=2023).rate_by("driver_race", metric="search_conducted")
Stops().filter(year=2023).rate_by("driver_race", metric="search_hit")
Stops().filter(year=2023).rate_by("driver_race", metric="citation")
# metric can be any summary flag or "citation".


# Track number over several years
for yr in range(2019, 2024):
    rate = Stops().filter(year=yr, driver_race="Black") \
                  .rate_by("driver_race", metric="search_hit")["rate"][0]
    print(yr, "Black search-hit rate:", rate)

# Save any result to CSV for a spreadsheet:
Agency("CHICAGO POLICE").stops(year=2023).count_by("driver_race") \
    .write_csv("preview/cpd_2023_by_race.csv")


# Fuzzy match: Find an agency when you don't know the exact name
# Returns matches or the whole table
Agency.find("NAPERVILLE").select("code", "name")
Agency.all()

# See the exact SQL any query compiles to (for auditing / reproducibility):
print(Stops().filter(year=2023, driver_race="Black").sql())

if __name__ == "__main__":
    print("CPD 2023 stops:", Agency("CHICAGO POLICE").stops(year=2023).count())
    print(Stops().filter(year=2023).rate_by("driver_race", metric="search_hit"))


