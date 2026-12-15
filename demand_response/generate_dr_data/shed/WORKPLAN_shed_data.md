# Work Plan: Generate DR Shift data
Create a python script(s) that generates DR shed data:
- hourly shed profile (h5)
- supply curve capacity (csv)
- supply curve cost (csv)
- availability scalar to derate DR shed capacity (csv)
- capcost scalars (csv)
- capacity scalars (csv)
- fom and vom costs (csvs)
Example input data for the dr shed scenario = demo_data_January_2025 are saved at `demand_response\generate_dr_data\shed\example_reeds_inputs`

Use the following user-specified variables:
- WEATHER_YEARS, defaults to 2007-2013 + 2015-2023
- MODEL_YEARS, defaults to 2026-2050
- SHED_HOURS, defaults to 00:00-23:00
- SHED_CLASS, defaults to 1
- REGIONS, defaults to all values in r column in inputs/hierarchy.csv
- FILENAME, defaults to ex_dr
- DISAGG, defaults to EIA-based method
- EIA_DATA_YEAR, defaults to 2024
- AGG_REGION, defailts to MISO (options are values in BA Code column of EIA data)
- DR_GROWTH, defaults to 5% each year
- DR_CAPCOST, defaults to $1000/MW
- DR_CAPCOST_GROWTH, defaults to 1% decline each year
- DR_FOM, defaults to $0.1/MW-yr
- DR_VOM, defaults to $0.1/MWh

Allow REGIONS to be defined using the columns in `ReEDS_Input_Processing\zones\z90_20260216\hierarchy.csv`. For example, REGIONS = transreg/MISO should filter the hierarchy file to only rows where the transreg column is populated with MISO and create a list of all the unique st columns values from the filtered dataframe. 

## Hourly profile
Write shed profile h5 file : generate_DR_data/shed/reeds_dr_data/dr_shed_hourly_{FILENAME}.h5
The shed profile columns are:
- a datetime index populated with hourly chronological timestamps for each WEATHER_YEARS
- a year column populated for each year in MODEL_YEARS
- a column for each item in REGIONS formatted as "year" and "dr_shed_{SHED_CLASS}|st"
For every year in MODEL_YEARS, the dataframe will contain 8760 hourly data for every weather year in WEATHER_YEARS. Each of the region columns will be populated based on the DEFER_HOURS and PAYBACK_HOURS. For example, for the configuration:
WEATHER_YEARS = [2007,2008,2009,2010]
MODEL_YEARS = [2020,2025,2030]
REGIONS = [NY]
The resulting hourly profile h5 file should be 3 (number of model years) * 4 (number of weather years) * 8760 (or 8736 for leap years) rows long. The dataframe index should be the datetime from the weather year and the columns should be "year" and "dr_shed_{SHED_CLASS}|NY"

## Supply curve capacity
Write supply curve capacity : generate_DR_data/shed/reeds_dr_data/dr_shed_cap_{FILENAME}.csv
The supply curve columns are:
- tech = SHED_CLASS
- one column for each region in REGIONS 
The value for each region should be determined using the DISAGG method specified by the user (only EIA-based for now)
- For the EIA-based method: 
    - run `generate_dr_data\EIA_data\read_eia_data.py` by passing EIA_DATA_YEAR and AGG_REGION. 
    - read `generate_dr_data\regional_reported_dr\installed_dr.csv` and pull the Summer MW column value for the AGG_REGION
    - scale the value from the installed_dr.csv by the share column value to get the MW for each state
    - populate the supply curve csv with these values 

## Supply curve capacity scalar
Write supply curve capacity scalar : generate_DR_data/shed/reeds_dr_data/dr_shed_cap_scalar{FILENAME}.csv
The supply curve columns are:
- tech = SHED_CLASS
- r, the rows in this column are populated with each of the states in the supply curve capacity file
- one column for every year 2025-2050, populated based on DR_GROWTH
    - if DR_GROWTH is populated with a decimal, the 2025 scalar for all regions is populated with a 1, the 2026 value is populated with 1+DR_GROWTH, the 2027 value is populated with 1+DR_GROWTH+DR_GROWTH, and so on


## Supply curve cost
Write supply curve cost : generate_DR_data/shed/reeds_dr_data/dr_shed_cost_{FILENAME}.csv
The supply curve columns are (same format as the dr shed capacity file):
- tech = SHED_CLASS
- one column for each region in REGIONS 
The value for each region should be populated with the value assigned by DR_CAPCOST

## Supply curve cost scalar
Write supply curve cost scalar : generate_DR_data/shed/reeds_dr_data/dr_shed_capcost_scalar{FILENAME}.csv
The supply curve columns are:
- tech = SHED_CLASS
- r, the rows in this column are populated with each of the states in the supply curve cost file
- one column for every year 2025-2050, populated based on DR_CAPCOST_GROWTH
    - if DR_CAPCOST_GROWTH is populated with a decimal, the 2025 scalar for all regions is populated with a 1, the 2026 value is populated with 1-DR_CAPCOST_GROWTH, the 2027 value is populated with 1-DR_CAPCOST_GROWTH-DR_CAPCOST_GROWTH, and so on

## DR Shed FOM and VOM costs
Write dr shed fom and vom costs : generate_DR_data/shed/reeds_dr_data/dr_shed_fom_{FILENAME}.csv generate_DR_data/shed/reeds_dr_data/dr_shed_vom_{FILENAME}.csv
Both files should have the same format as the supply curve cost scalar, but the values will be assigned based on DR_FOM and DR_VOM. 