# Overview
This repo includes scripts and inputs to clean and process AEO-NEMS generator capacity data and EIA860M generator inventory data, merge them together and perform additional adjustment and clean-up to generate final EIA-NEMS generator database input file that is used to run ReEDS.

# Running scripts
All the scripts are run sequentially from `run.sh`

# run.sh
`run.sh` runs 5 python scripts sequentially to generate final EIA-NEMS input data file:
* `a_data_cleaning.py`: This script cleans raw AEO-NEMS (https://github.com/EIAgov/NEMS/blob/main/input/emm/emm_db/PLTF860_RDB.xlsx) and EIA860M (https://www.eia.gov/electricity/data/eia860m/) files, appends planned, retired, and missing operating EIA860M units into AEO-NEMS, and updates unit online and retire years according to specified version of EIA860M
* `b_geospatial_mapping.py`: This script maps the lon/lats of units database established in step a to their FIPS. For any units that are missing lon/lats, please look up their lon/lats and manually add these units with their lon/lats to in `/inputs/user_adjusted_units_missing_lon_lats.csv`. This step will incur errors until all units are mapped to their FIPS. Any units that need manually adjusted locations should be done in this step.
* `c_hydro_classification.py`: This script determines which ReEDS hydro units are dispatchable or non-dispatchable using input hydro unit data from ORNL.
* `d_additional_inputs.py`, which includes `d1_set_retire_years.py`, `d2_fix_upgrades.py`, and `d3_merge_psh_dbs.py`, and handles other additional adjustments and clean up before generating final EIA-NEMS dataset. 
  * `d1_set_retire_years.py`: This script handles updated retire years that are outdated or missing in AEO-NEMS and EIA860M, using the coal retirement file, `coal_unit_updates.csv`, and online articles announcing specific plants' early retirements, restarts, and retrofits. Any manually adjusted retirement years should be included in this step. See "Retirement years" below for how units without an announced retirement year are handled.
  * `d2_fix_upgrades.py`: This script updates online and retire dates for units that are upgraded.
  * `d3_merge_psh_dbs.py`: This script merges the two hydro databases from ORNL and uses the merged database to reclassify various hydro units.
* `e_comparison_plotting.py`: This script generates comparison figures between previous version of NEMS and the newly updated version for validation.

# Input files and params to run run.sh
All the input files to run all 5 python scripts are now specified upfront in run.sh. All inputs files are loacted in `inputs` folder.
| Input | Description |
| --- | --- |
| `current_year` | Specify current year. Right now it is `2026` |
| `aeo_file` | Most recent version of AEO file. Right now it is `PLTF860_RDB.xlsx` |
| `eia860M_ver_mon` | Most recent EIA 860M version month (all lower case). Right now it's `june`  |
| `eia860M_ver_year` | Most recent EIA 860M version year (number). Right now is `2026`|
| `ornl_hydro_plant_ver` | Most recent version of EHA hydro plants from ORNL used in `c_hydro_classification.py`. Right now it is `ORNL_EHAHydroPlant_PublicFY2024.xlsx`|
| `hydro_dispatchability` | Most recent version of EHA units dispatchability used in `c_hydro_classification.py`. Right now it is `EHA_dispatchability.csv`|
| `coal_plant_retirement` | List of coal plant retirement data that are exempt from general coal retirement rules, used in `d1_set_retire_year.py`. Right now it is `EIA860_2025ER_CoalRetirements.csv`|
| `coal_unit_updates` | Coal units with newer information than `coal_plant_retirement`, used in `d1_set_retire_years.py`. Right now it is `coal_unit_updates.csv` |
| `retire_wait_years` | Number of years after `current_year` before any operating unit without an announced retirement year can retire, used in `d1_set_retire_years.py`. Right now it is `8` |
| `retire_spread_years` | Number of years that those retirements are spread over, used in `d1_set_retire_years.py`. Right now it is `10` |
| `ornl_hydro_unit_ver` | Most recent version of EHA hydro plants from ORN used in `d3_merge_psh_dbs.py`. Right now it is `ORNL_EHAHydroUnit_PublicFY2024.xlsx`|
| `hydro_prjtype` | Most recent version EHA hydro unit classification updates, used in `d3_merge_psh_dbs.py`. Right now it is `EHA_FY22_post2009_prjtype.xlsx`|


# Other input files that probably are updated less frequently
All located in `inputs/tech_mappings` folder:
* `aeo_reeds_tech_map.csv`: Mapping between AOE-NEMS tech names and ReEDS tech names
* `eia_reeds_tech_map.csv`: Mapping between EIA860M tech names and ReEDS tech names
* `tech_to_cooling_tech_map`: Mapping cooling techs to ReEDS techs

# Output file
Located in `outputs` folder. This is the final file that will be used to run ReEDS:
* `ReEDS_generator_database_final_EIA-NEMS.csv`

The database includes units from all EIA860M sectors: electric utility, independent power producer (IPP), commercial, and industrial, each split into CHP and non-CHP where applicable.
Commercial and industrial units are not in AEO-NEMS, so their data come from EIA860M only, with heat rates and FOM/VOM filled from similar units.
CHP units without heat rates get the capacity-weighted median heat rate of CHP units in AEO-NEMS for that technology (coal technologies are pooled). Other units without heat rates get the capacity-weighted average of units of that technology that came online in the last 5 years.
Thermal units not in AEO-NEMS also have no capital-addition (`T_CAPAD`) or CCS retrofit (`T_CCS*`) data. These are copied from the same similar unit used to fill FOM. ReEDS drops units with blanks in these columns when it builds hintage bins. AEO-NEMS units with unusable CCS retrofit data (a negative CCS heat rate or a retrofit cost above $10,000/kW) are filled the same way.
ReEDS load already includes the onsite "direct use" load these units serve.
Two columns describe this:
* `sector`: EIA860M sector of the unit. Units found only in AEO-NEMS default to `Electric Utility`.
* `chp`: 1 if the unit is a combined heat and power (cogeneration) unit, else 0. A unit is flagged if it is in the `IPP CHP`, `Commercial CHP`, or `Industrial CHP` sector and burns fuel. EIA860M assigns sectors by plant, so non-thermal units at CHP plants (solar, batteries, hydro, wind) keep their plant's sector but have `chp` = 0.

# Retirement years
Retirement years are set in `d1_set_retire_years.py`, in this order:
1. Use the announced retirement year. A year in the coal retirement file replaces the year in EIA860M, which replaces the year in AEO-NEMS. If the coal file has no year for a unit, the unit keeps its EIA860M or AEO-NEMS year. Units in `coal_unit_updates.csv` ignore the coal retirement file.
2. If there is no announced year, the unit's lifetime ends at its start year (or its refurbishment year, if an operating unit was refurbished after it started) plus the lifetime in `maxage.csv` in ReEDS.
3. Operating units without an announced year never retire in the first `retire_wait_years` after `current_year`. For each technology, units whose lifetime ends before the spread is over are lined up by the year their lifetime ends and spread by capacity over `retire_spread_years`. With `current_year=2026`, `retire_wait_years=8`, and `retire_spread_years=10`, the spread covers 2034-2043.
   * Units of the same technology whose lifetimes end in the same year always get the same retirement year.
   * Older units never retire after newer units of the same technology, and no unit retires before its lifetime ends.
   * Units whose lifetime ends after the spread retire when their lifetime ends.
4. Repower years and manual changes to specific units are applied last.

To update for a new year, change `current_year` in `run.sh`; the years above shift with it. To change the method, change `retire_wait_years` or `retire_spread_years` in `run.sh`. The script stops with an error if a rule in step 3 is broken or if a technology has no lifetime.

Each row of `inputs/coal_retirements/coal_unit_updates.csv` is a coal unit:
* Leave `coal_retire_year` and `gas_start_year` blank to ignore the coal retirement file. The unit then uses its EIA860M or AEO-NEMS year, or its lifetime.
* Fill in both to convert the unit from coal to gas. The coal unit retires and a gas steam (`o-g-s`) unit with the same capacity and heat rate starts. ReEDS retires units at the beginning of the year. Leave `gas_retire_year` blank to use the gas start year plus the `o-g-s` lifetime.
* When EIA860M shows that a unit no longer burns coal, the script skips its row and prints a note. Remove the row at the next update.

Plants with Mercury and Air Toxics Standards (MATS) exemptions get no extra years. The `MATS Exemptions` column in the coal retirement file is not used.

# Output comparison figures
Located in `outputs/figures`. This folder includes figures of online/retire capacity by year for different NEMS versions and their differences. Figures are both national and at `z90` resolution. The figures are generated from `e_comparison_plotting.py`.

# Debugging
A `debug` folder, which stores the FIPS that have mismatched online/retire capacity between two NEMS versions, is created for easy debugging. If the two NEMS versions have no changes at all at FIPS-level, this folder is not created or is empty.

`debug_spread_retire_years.csv` lists the operating units without an announced retirement year that retire later than their lifetime. `life_end` is the year the lifetime ends and `T_RYR` is the retirement year (before repowering and manual changes).

# Note
- When read in EIA860M csv file, make sure to check if the file has empty first row and empty last two rows to drop them out of the dataframe before processing.
- Sometimes when running `b_geospatial_mapping.py`, geopandas operation results in invalid geometry - point (inf, inf) or polygon (inf, inf). If this occurs, run `conda install -c conda-forge proj-data` to pre-download projection data in the current environment before rerunning the script.
