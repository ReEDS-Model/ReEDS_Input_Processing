"""
Updated Aug 15 2026

This script:
    1. Assigns retire years to units without retire years from AEO-NEMS and EIA860M
    2. Update start years and retire years for units that are retired and upgraded
    3. Reclassify hydro units using ONRL's EHA hydro databases
"""

import pandas as pd
import os
import sys
import numpy as np
from d1_set_retire_years import set_retire_years
from d2_fix_upgrades import fix_upgrades
from d3_merge_psh_dbs import merge_psh_dbs

#%%
hydro_prjtype = sys.argv[1]
ornl_hydro_unit_ver = sys.argv[2]
coal_plant_retirement = sys.argv[3]
current_year = int(sys.argv[4])
reeds_path = sys.argv[5]

# For debugging
#reeds_path = '~/Documents/GitHub/ReEDS/public_ReEDS/ReEDS/'
#current_year=2026
#hydro_prjtype='EHA_FY22_post2009_prjtype.xlsx'
#ornl_hydro_unit_ver='ORNL_EHAHydroUnit_PublicFY2024.xlsx'
#coal_plant_retirement='EIA860_2025ER_CoalRetirements.csv'

reeds_path = os.path.expanduser(reeds_path)
sys.path.append(reeds_path)
import reeds

debug_path = os.path.join('outputs','debug')
os.makedirs(debug_path, exist_ok=True)
os.system('rm -rf '+os.path.expanduser(debug_path)+'/*')

gdboldname = 'ReEDS_generator_database_final_EIA-NEMS.csv'

gdbinputname = 'c_to_d.csv'
gdbfinalname = 'ReEDS_generator_database_final_EIA-NEMS.csv'

verbose = True

# FUNCTIONS #
def vprint(print_string,verbose=verbose):
    "Prints the desired string if verbose is set to True"
    if verbose:
        print(print_string)

print("Starting d_additional_inputs.py")

dfin = pd.read_csv(os.path.join('outputs','intermediate_outputs',gdbinputname), low_memory=False)

df2 = set_retire_years(dfin,reeds_path, coal_plant_retirement,current_year)

df2b = fix_upgrades(df2)

df3 = merge_psh_dbs(df2b,hydro_prjtype,ornl_hydro_unit_ver)

#%% Map water techs to those that do not have any

# Read current AEO-NEMS dataset
dfold = pd.read_csv(os.path.join(reeds_path,'inputs','capacity_exogenous',gdboldname), low_memory=False)

# Retain columns to keep in final dataset
columns_to_keep = dfold.columns.tolist()
if 'T_CID' in columns_to_keep:
    columns_to_keep.remove('T_CID')
# Add new columns that may not be in the previous version
for col in ['sector', 'chp','pump_capacity_MW']:
    if col not in columns_to_keep:
        columns_to_keep.append(col)

dfold['merge_id'] = dfold['T_PID'].astype(str).str.strip() + "_" + dfold['T_UID'].astype(str).str.strip()

# Gather as many water techs from the original database as possible
dfold = dfold[['merge_id','ctt','wst']].copy()
dfold_ct = dfold.groupby(by = 'merge_id').first().reset_index()

# create a list of plant names from the old database
existing_plants = list(dfold['merge_id'].unique())

# Find rows with missing cooling tech data
missing_ct = df3['ctt'].isnull()

df3['merge_id'] = df3['T_PID'].astype(str).str.strip() + "_" + df3['T_UID'].astype(str).str.strip()

# Subest the data for plants that existed in the old database but don't have a cooling tech assigned
df_noCT = df3[missing_ct & df3['merge_id'].isin(existing_plants)][['Unique ID','merge_id']]

# Merge the old data onto the new data
temp = pd.merge(df_noCT, dfold_ct, how = 'left', on = 'merge_id')
temp.drop('merge_id', inplace = True, axis = 1)
df3.drop('merge_id', inplace = True, axis = 1)

# Merge this new mapping onto the new database
df4 = pd.merge(df3, temp, how = 'left', on = 'Unique ID')

# Re-find the rows with missing cooling tech data
missing_ct = df4['ctt_x'].isnull()

# Assign cooling tech data from the old database to the new database and drop merged rows
df4.loc[missing_ct,'ctt_x'] = df4.loc[missing_ct,'ctt_y']
df4.loc[missing_ct,'wst_x'] = df4.loc[missing_ct,'wst_y']
df4.drop(['ctt_y','wst_y'], inplace = True, axis = 1)
df4.rename(columns={'ctt_x':'ctt', 'wst_x':'wst'}, inplace=True)

tech_ct_map = pd.read_csv(os.path.join('inputs','tech_mappings','tech_to_cooling_tech_map.csv'))
tech_ct_map['tech'] = tech_ct_map['tech'].str.lower()

# Find the rows with missing cooling tech data
missing_ct = df4['ctt'].isnull()

# Merge on default cooling tech mapping
df5 = pd.merge(df4, tech_ct_map, how = 'left', on = 'tech')

# Assign cooling tech data from the default mapping to the dataframe and drop merged rows
df5.loc[missing_ct,'ctt_x'] = df5.loc[missing_ct,'ctt_y']
df5.loc[missing_ct,'wst_x'] = df5.loc[missing_ct,'wst_y']
df5.drop(['ctt_y','wst_y'], inplace = True, axis = 1)
df5.rename(columns={'ctt_x':'ctt', 'wst_x':'wst'}, inplace=True)

df5.loc[df5['tech'].str.contains('battery'), 'HeatRate'] = 0
df5.loc[(df5['tech']== 'hydED') | (df5['tech']== 'hydEND') | (df5['tech']== 'hydNPND') | (df5['tech']== 'hydND'), 'ctt'] = 'n'
df5.loc[(df5['tech']== 'hydED') | (df5['tech']== 'hydEND') | (df5['tech']== 'hydNPND') | (df5['tech']== 'hydND'), 'wst'] = 'fsa'
df5['coolingwatertech'] = df5['tech'] + '_' + df5['ctt'] + '_' + df5['wst']

#%% Assign missing FOM/VOM data based on similar units

## This step prevents runs with high or unit-level hintage bins from throwing errors in 
## check_inputs.py due to missing FOM/VOM data
df6 = df5.copy()
print('Locating units with missing FOM/VOM data:\n')
noFVOM = df6.loc[
    ((~df6['HeatRate'].isnull()) & (df6['HeatRate']>0))
    & ((df6['T_FOM']==0) | (df6['T_VOM']==0) | (df6['T_FOM'].isna()) | (df6['T_VOM'].isna()))
    ]
fixedFVOM = noFVOM.copy()
closest_index_df = pd.DataFrame(
    index=noFVOM.index.copy(),
    columns=['from_index_VOM','from_index_FOM']
    )
distance_columns = ['summer_power_capacity_MW', 'HeatRate']
candidate_groups = {}
for om_type in ['T_FOM', 'T_VOM']:
    candidates = df6.loc[df6[om_type] > 0].dropna(subset=distance_columns)
    candidates = candidates.loc[
        np.isfinite(candidates[distance_columns].to_numpy(dtype=float)).all(axis=1)
    ]
    by_tech = {tech: group for tech, group in candidates.groupby('tech', sort=False)}
    by_tech_region = {}
    for (tech, region), group in candidates.groupby(['tech', 'FIPS'], sort=False, dropna=False):
        region = None if pd.isna(region) else region
        by_tech_region[(tech, region)] = group
    use_all_regions = {}
    for (tech, region), group in df6.groupby(['tech', 'FIPS'], sort=False, dropna=False):
        region = None if pd.isna(region) else region
        regional_values = group[om_type]
        use_all_regions[(tech, region)] = (
            regional_values.eq(0).any() or regional_values.isna().all()
        )
    candidate_groups[om_type] = by_tech, by_tech_region, use_all_regions

for i,row in noFVOM.iterrows():
    vprint(f'[{i: >5}]   [{row["tech"]}] {row["T_PNM"]}')
    ## Fix FOM first, then VOM
    for om_type in ['T_FOM', 'T_VOM']:
        if (row[om_type] == 0) or (pd.isnull(row[om_type])):
            by_tech, by_tech_region, use_all_regions = candidate_groups[om_type]
            region = None if pd.isna(row['FIPS']) else row['FIPS']
            ### If there are no units in the target units' region with FOM/VOM data, search across all regions
            if use_all_regions.get((row['tech'], region), True):
                tech_candidates = by_tech.get(row['tech'])
                df_use = (
                    tech_candidates.loc[~tech_candidates.index.isin([i])]
                    if tech_candidates is not None else pd.DataFrame()
                )
            ### Otherwise, use local candidates
            else:
                local_candidates = by_tech_region.get((row['tech'], region))
                df_use = (
                    local_candidates.loc[~local_candidates.index.isin([i])]
                    if local_candidates is not None else pd.DataFrame()
                )
            if df_use.empty:
                raise ValueError(
                    f'No other units with positive {om_type} and valid '
                    f'capacity/HeatRate found for index {i} ({row["tech"]}, {region}).'
                )

            ### Compute distances
            ref = row[distance_columns].to_numpy(dtype=float)
            if not np.isfinite(ref).all():
                raise ValueError(f'Invalid capacity/HeatRate values for index {i}.')
            distances = np.linalg.norm(
                df_use[distance_columns].to_numpy(dtype=float) - ref,
                axis=1,
            )
            ### Find index of "closest" unit i.e. lowest distance, keeping the first index in the event of a tie
            closest_index = df_use.index[np.argmin(distances)]
            closest_uniqueID = df_use.loc[closest_index,'Unique ID']
            closest_PNM = df_use.loc[closest_index,'T_PNM']
            closest_OM = df_use.loc[closest_index, om_type]
            vprint(f'            └→{om_type}: Using [{closest_index: >5}]: {closest_PNM} data == {closest_OM}')
            ### Apply FOM/VOM of closest unit to the target unit
            fixedFVOM.loc[i,om_type] = df_use.loc[closest_index,om_type]
            ### Lastly, collect Unique ID of "closest unit" 
            closest_index_df.loc[i,f'{om_type}_from_Unique_ID'] = closest_uniqueID
            closest_index_df.loc[i,f'from_index_{om_type}'] = closest_index
        else:
            # No fix necesary for FOM/VOM - assign empty cell
            closest_index_df.loc[i,f'{om_type}_from_Unique_ID'] = np.nan
                
# Replace data in df6 with fixed FOM/VOM data
df6.loc[fixedFVOM.index] = fixedFVOM.copy()

# Check that no more units require FOM/VOM assignments.
# If units with missing FOM/VOM exist, quit script and output list of units 
checkFVOM = df6.loc[
    ((~df6['HeatRate'].isnull()) & (df6['HeatRate']>0))
    & ((df6['T_FOM']==0) | (df6['T_VOM']==0) | (df6['T_FOM'].isna()) | (df6['T_VOM'].isna()))
    ]
if len(checkFVOM):
    print('Some units requiring FOM/VOM assignments still exist. Printing list '
        'of units out to outputs/debug/debug_fix_FOM_VOM.csv')
    checkFVOM.to_csv(os.path.join('outputs','debug', 'debug_fix_FOM_VOM.csv'))
    sys.exit()
else:
    if os.path.exists(os.path.join('outputs','debug','debug_fix_FOM_VOM.csv')):
        os.remove(os.path.join('outputs','debug','debug_fix_FOM_VOM.csv'))

#%% Assign missing capital-addition and CCS retrofit data based on similar units

## Units not in AEO-NEMS have no capital additions (T_CAPAD) or CCS retrofit data.
## ReEDS groups units on these columns when it builds hintage bins (WriteHintage.py),
## and rows with missing values are dropped there, so fill them for all thermal units.
## Values are copied from the same "similar unit" whose FOM was used above. Units that
## did not need a FOM fill use the median of AEO-NEMS units of the same tech, then 0
## (in ReEDS, 0 CCS retrofit values mean the generic retrofit cost is used).
retro_cols = ['T_CAPAD','T_CCSROV','T_CCSF','T_CCSV','T_CCSHR','T_CCSCAPA','T_CCSLOC']
ccs_cols = [c for c in retro_cols if c.startswith('T_CCS')]
## Filter out outlier CCS retrofit data
outlier_ccs = (df6['T_CCSHR'] < 0) | (df6['T_CCSROV'] > 10000)
if outlier_ccs.any():
    print(f'Replacing unusable CCS retrofit data for {outlier_ccs.sum()} units: '
          + ', '.join(df6.loc[outlier_ccs,'T_PNM'].astype(str).unique()))
    df6.loc[outlier_ccs, ccs_cols] = np.nan
noRetro = (df6['HeatRate'].notna() & (df6['HeatRate']>0)
           & df6[retro_cols].isna().any(axis=1))
similar_unit = closest_index_df['from_index_FOM'].reindex(df6.index)
retro_median = df6.loc[df6['nems']==1].groupby('tech')[retro_cols].median()
for col in retro_cols:
    missing = noRetro & df6[col].isna()
    has_similar = missing & similar_unit.notna()
    df6.loc[has_similar, col] = df6.loc[similar_unit[has_similar].astype(int), col].values
    still_missing = missing & df6[col].isna()
    df6.loc[still_missing, col] = df6.loc[still_missing, 'tech'].map(retro_median[col])
    df6.loc[missing & df6[col].isna(), col] = 0
n_similar = (noRetro & similar_unit.notna()).sum()
print(f'Filled capital-addition/CCS retrofit data for {noRetro.sum()} units '
      f'({df6.loc[noRetro,"summer_power_capacity_MW"].sum()/1e3:.1f} GW): '
      f'{n_similar} from the similar unit used for FOM, '
      f'{noRetro.sum()-n_similar} from tech medians or 0')

# Output changes to FOM/VOM if desired:
changes = fixedFVOM[['T_VOM','T_FOM']]
changes.columns = ['new_VOM','new_FOM']
dfout_OMchange = df5.loc[noFVOM.index,['summer_power_capacity_MW','T_PID','T_UID','T_PNM','T_VOM','T_FOM']]
dfout_OMchange = dfout_OMchange.rename(columns={'T_VOM':'old_VOM','T_FOM':'old_FOM'})
## Add new OM columns and mapping to closest unit via Unique ID
dfout_OMchange = pd.concat([dfout_OMchange,changes,closest_index_df],axis=1)
dfout_OMchange = dfout_OMchange[['summer_power_capacity_MW','T_PID','T_UID','T_PNM',
                                    'old_VOM','new_VOM','T_VOM_from_Unique_ID',
                                    'old_FOM','new_FOM','T_FOM_from_Unique_ID']]
dfout_OMchange.to_csv(os.path.join('outputs','debug','debug_OM_changes.csv'),
                        index=True)

dfout = df6.copy()

#%%
## Further clean up
# Format years and region ans integers:
dfout['StartYear'] = dfout['StartYear'].astype(int)
dfout['RetireYear'] = dfout['RetireYear'].astype(int)
dfout['StartYear2'] = dfout['StartYear']
dfout['TRFURB'] = dfout['TRFURB'].fillna(dfout.pop('StartYear2')).astype(int)

dfout['nems'] = dfout['nems'].fillna(0)
dfout['eia860'] = dfout['eia860'].fillna(0)

# Replace all battery tech's HR with 0:
dfout.loc[dfout['tech'].str.contains('battery'), 'HeatRate'] = np.nan
dfout['HeatRate'] = dfout['HeatRate'].replace({'0':np.nan, 0:np.nan})

# Replace all geothermal tech with geohydro_allkm:
dfout.loc[dfout['tech'].str.contains('geothermal'), 'tech'] = 'geohydro_allkm'

# Clean up columns names:
dfout.rename(columns={'nems': 'in_nems', 'eia860': 'in_eia860M'}, inplace=True)
dfout['in_nems'] = dfout['in_nems'].astype(int)
dfout['in_eia860M'] = dfout['in_eia860M'].astype(int)

# Replace all character '#' in T_PNM and T_UID as 'no. '
dfout['T_PNM'] = dfout['T_PNM'].str.replace('#', 'no. ')
dfout['T_UID'] = dfout['T_UID'].str.replace('#', 'no. ')

# Reset index and Unique ID
dfout = dfout.reset_index(drop=True)
dfout['Unique ID'] = dfout.index

# Reorder columns to be consistent with previous version
dfout = dfout[columns_to_keep]

# Save output
dfout.to_csv(os.path.join('outputs',gdbfinalname),index=False)

print("Finished d_additional_inputs.py")
