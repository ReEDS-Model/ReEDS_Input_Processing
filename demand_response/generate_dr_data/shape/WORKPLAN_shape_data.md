# Work Plan: Generate DR Shape data
Create a python script that generates DR shape data:
- increase profile (h5)
- decrease profile (h5)

Use the following user-specified variables:
- WEATHER_YEARS, defaults to 2007-2013 + 2015-2023
- MODEL_YEARS, defaults to 2026-2050
- DEFER_HOURS_DRSHAPE, defaults to 16:00-19:00
- PAYBACK_HOURS_DRSHAPE, defaults to 12:00-15:00
- REGIONS, defaults to all values in r column in inputs/hierarchy.csv
- FILENAME, defaults to ex_dr


Write increase profile h5 file : Generate_DR_data/shape/reeds_dr_data/increase_profile_{FILENAME}.h5
Write decrease profile h5 file : Generate_DR_data/shape/reeds_dr_data/decrease_profile_{FILENAME}.h5
The increase and decrease profile columns are:
- a datetime index populated with hourly chronologival timestamps for each WEATHER_YEARS
- a year column populated for each year in MODEL_YEARS
- a column for each item in REGIONS
For every year in MODEL_YEARS, the dataframe will contain 8760 hourly data for every weather year in WEATHER_YEARS. Each of the region columns will be populated based on the DEFER_HOURS and PAYBACK_HOURS. For example:
WEATHER_YEARS = [2007,2008,2009,2010]
MODEL_YEARS = [2026,2027,2028,2029,2030]
DEFER_HOURS_DRSHAPE: 16:00-19:00
PAYBACK_HOURS_DRSHAPE: 12:00-15:00
REGIONS: WA_W,WA_E,OR_W,OR_E,CA_N,CA_S,CA_LA,CA_SE
FILENAME: ex_dr_pacific

Should create a dataframe with 5 (number of model years) x 4 (number of weather years) x 8760 (hours in each year) rows and 9 columns (year + each region). The year column will be populated with the model year and the data in the region columns will be populated based on the DEFER and PAYBACK hours. The increase profile will populate the timestamps that match DEFER_HOURS_DRSHAPE with a 1, and all other timestamps with a 0. Repeat for every day across all weather years and model years. The decrease profile will be populated with the PAYBACK_HOURS_DRSHAPE. 



