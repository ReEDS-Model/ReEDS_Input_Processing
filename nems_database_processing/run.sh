#! /usr/bin/env sh

############## Input parameters ##############
##############################################
# Specify reeds_path (to get data from ReEDS repo, locally or on HPC):
reeds_path='~/Documents/GitHub/ReEDS/public_ReEDS/ReEDS/'

# Specify current year:
current_year=2026
# Specify AEO-NEMS data file: 
# (source: https://github.com/EIAgov/NEMS/blob/main/input/emm/emm_db/PLTF860_RDB.xlsx)
aeo_file='PLTF860_RDB.xlsx'

# Specify most recent EIA860M version by month and year:
eia860M_ver_mon='june'
eia860M_ver_year=2026                                 

# Specify hydro units data files:
ornl_hydro_plant_ver='ORNL_EHAHydroPlant_PublicFY2024.xlsx'
ornl_hydro_unit_ver='ORNL_EHAHydroUnit_PublicFY2024.xlsx'
hydro_dispatchability='EHA_dispatchability.csv'
hydro_prjtype='EHA_FY22_post2009_prjtype.xlsx'

# Specify file of coal units that convert to gas:
coal_conversions='coal_to_gas_conversions.csv'

############## Run scripts to process fleet ##############
##########################################################
python a_data_cleaning.py "$aeo_file" "$eia860M_ver_mon" "$eia860M_ver_year" "$current_year"
python b_geospatial_mapping.py "$reeds_path"
python c_hydro_classification.py "$ornl_hydro_plant_ver" "$hydro_dispatchability"
python d_additional_inputs.py "$hydro_prjtype" "$ornl_hydro_unit_ver" "$reeds_path" "$coal_conversions"
python e_comparison_plotting.py "$reeds_path"
