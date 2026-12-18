# AEO (Annual Energy Outlook) Data Processing Module

This module processes data from the Annual Energy Outlook (AEO) published by the U.S. Energy Information Administration (EIA) to create demand projections, fuel price data, and other economic inputs for the ReEDS model.

## Key Scripts

### AEO_Load_Projections.py
This script creates state-level demand multiplier files for AEO scenarios. For historical years (2010–lastyear), state-level demand is derived from EIA retail electricity sales, behind-the-meter PV generation, and direct use via the EIA API. For projected years (lastyear+1 through 2050), retail sales grow with AEO delivered electricity by census division (CSVs in the outputs/ folder), and on-site use (PV generation + direct use) grows with AEO generation for own use by Electricity Market Module (EMM) region.

### AEO_scraper.ipynb
The scraper will grab the following data from EIA's API: 
* Electricity growth by region for high, low, and Counterfactual Baseline economic growth. 
* Natural gas prices by region for high, low, and reference oil and gas growth.
* Total natural gas use by region for high, low, and reference oil and gas resource
* Natural gas use for electricity by region for high, low, and reference oil and gas resource.
* Coal prices by region for the Counterfactual Baseline scenario.
* Uranium/Nuclear Fuel prices for the US for the Counterfactual Baseline scenario.

This can be run as is. You will want to adjust the default AEO year.
Sometimes the scenario names change from one year to the next, so if a scenario is not populated, its name has likely changed.
In the AEO 2026, "Uranium" became "Nuclear Fuel", but only for real prices (nominal prices still use Uranium)--so you can check for similar name changes if you run into an error.

These results will be written out as csv files to the outputs directory (it will be created if it does not already exist).

If more data sets are desired, search for the API url here: https://www.eia.gov/opendata/qb.php?category=371


### _eia_api_functions.py
Helper functions to retrieve and process data from the EIA API.

## Setup and Configuration

### EIA API Key Setup
Register for an API key here: [https://www.eia.gov/opendata/register.php](https://www.eia.gov/opendata/register.php)

Once you have obtained your api key, create a new environment variable to store your key: 

1. Add the following line to `~/.bash_profile` (or `/.bashrc` if you're on Windows): `export EIA_API_KEY='your unique api key from EIA'`
2. Run `source ~/.bash_profile` or (`source ~/.bashrc` if you're on Windows)
3. Verify the api key was set correctly with the following command: `echo $EIA_API_KEY`

### Input Data Changes When Updating AEO Data
#### Natural Gas Prices and Demand
Natural gas prices and demand are updated using the files in natural_gas_price_regression.
See the README.md in that folder for more information.

#### Coal Prices
Pulled using the EIA data grabber. Coal data are input into the coal_AEO_{year}_reference.csv.

#### Uranium Prices
Pulled using the EIA data grabber. Uranium prices are input into uranium_AEO_{year}_reference.csv.

#### Demand Growth
Pulled using the EIA AEO data grabber. The demand growth data reports electricity consumption after on-site generation (such as rooftop PV) has supplied a portion of the load, so on-site use is added separately as described below. The regional rooftop PV file from EIA ("AEO2026_bldgs_pv_gen_cb_high_low_economic_growth_2026-04-27.xlsx"), which we received by asking Kevin Jarzomski (Kevin.Jarzomski@eia.gov), is no longer used by AEO_Load_Projections.py.[^1]

The projections through 2050 are created using AEO_Load_Projections.py, which reads the AEO electricity consumption CSVs from the outputs/ folder. The script calibrates historical years (2010–lastyear) to EIA data via the EIA API, then applies growth ratios from the AEO scenarios for projected years. Historical PV generation comes from SEDS. SEDS lags the other EIA data (it ends in 2024, while lastyear is 2025), so PV generation after the last SEDS year is estimated by growing each state's last SEDS value with EIA small-scale PV generation. Once SEDS covers lastyear, the script uses SEDS directly.

Demand also includes direct use (electricity generated and used on site, mostly industrial combined heat and power), so that it matches the historical state load in ReEDS (`inputs/load/EIA_loadbystate.csv`), which is retail sales + direct use + distributed PV. Historical direct use by state comes from the EIA State Electricity Profiles via the EIA API.

For projected years, each state's demand in lastyear is split into two parts that grow separately:

* Retail sales grow with AEO delivered electricity (Table 2) for the state's census division.
* On-site use (PV generation + direct use) grows with AEO generation for own use (Table 54, electric power sector + end-use sectors), which is reported by EMM region and includes rooftop PV. EMM regions do not follow state borders, so each region's value is split to counties by population and summed to states.

AEO delivered electricity excludes generation for own use, so the two parts cover all demand without counting PV twice. Table 54 does not separate rooftop PV from other on-site generation, so both grow at the same rate within a state.

`inputs/county_emm.csv` lists the EMM region number (1–25, the same as in the EIA map and the Table 54 region IDs) and 2021 population of each county. We did not find a county list from EIA, so counties were assigned by overlaying county boundaries on the [EIA map of EMM regions](https://www.eia.gov/outlooks/aeo/pdf/nerc_map.pdf) and taking the region that covers most of each county. New York City and Long Island are set to region 8 and DC to region 10. DC is listed under MD. Population is from `inputs/disaggregation/county_population.csv` in ReEDS (U.S. Census Bureau).

The output multipliers are ratios of demand in the specified year to demand in 2010, i.e. Demand<sub>year</sub> / Demand<sub>2010</sub>. Output files are written to the Outputs/ folder:

* demand_AEO_{year}_baseline.csv (Counterfactual Baseline scenario)
* demand_AEO_{year}_low.csv (Low Economic Growth scenario)
* demand_AEO_{year}_high.csv (High Economic Growth scenario)

#### Capital Costs
You can get the Table 123 data from table 55 at
[https://www.eia.gov/outlooks/aeo/tables_ref.php](https://www.eia.gov/outlooks/aeo/tables_ref.php).

Current capital costs, O&M costs, and heat rates are found in table 8.2. 
The table is found at the bottom of the AEO webpage under the "Documentation and Assumptions" section. 
There is a link called "Cost and performance characteristics" that takes you to table 8.2.

The capital costs in table 123 or table 55 are divided by the `AnnCostAdd` (annual cost adder), which is also sent by EIA upon request.


#### Dollar Year
Make sure to update the dollaryear.csv files otherwise the runs will
fail.

#### Syncing Up Historical Years
In order to not have deviations in historical or early years, we always
copy the historical data form the reference case into the high/low cases
of other scenarios. For example, the current year might be slightly
different in the high/low cases, but we'll overwrite those values using
historical values.

[^1]: If these numbers are not available regionally from EIA, then they
    can be estimated using the rooftop PV generation, which is available
    regionally (see Renewable Energy Generation by Fuel). The regional
    PV generation was mapped to the census regions using Mapping of EMM
    Regions to Census Regions.xlsx, and then the generation was used to
    scale the total rooftop PV consumption to the census regions. The
    rooftop PV consumption in quads had to be decremented before being
    added to the total demand. We determined the decremented amount
    using the ratio of the rooftop PV generation to the total
    electricity sector generation. See "Electricity Demand met by
    Rooftop PV - AEO 2016 - Not Used.xlsx" in
    \\\\nrelnas01\\ReEDS\\\_ReEDS Documentation\\AEO 2016 Update.
