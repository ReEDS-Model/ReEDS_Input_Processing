"""
Updated Aug 1 2026

This script cleans the original generator fleet data from AEO and merges it with EIA860M,
"""

import sys
import os
import pandas as pd
import numpy as np
from difflib import get_close_matches

################################### MAIN FUNCTION ###################################
# This script does the following:
## 1. Process AEO-NEMS data
## 2. Process EIA860M files and append operating, planned, and retired EIA860M units
## 3. Merge AEO NEMS and EIA860M together. Only planned units in EIA860M with these 
## planning statuses below are merged:
#### i.   (V) Under construction, more than 50 percent complete
#### ii.  (U) Under construction, less than or equal to 50 percent complete
#### iii. (TS) Construction complete, but not yet in commercial operation
#####################################################################################

verbose = False

# Define parameters
def params():
    # Main directory
    dir = os.getcwd()                                                                   

    # Key parameters:
    aeo_file = sys.argv[1]
    eia860M_ver_mon = sys.argv[2]                                                 
    eia860M_ver_year = int(sys.argv[3]) 
    current_year = int(sys.argv[4])                                                

    # For testing:
    #aeo_file = 'PLTF860_RDB.xlsx'
    # Most recent EIA 860M version month
    #eia860M_ver_mon = 'june'
    # Most recent EIA 860M version year                                                 
    #eia860M_ver_year = 2026                                           
    #current_year = 2026

    gdbinputname = aeo_file
    gdboutname   = 'a_to_b.csv'

    return (dir, current_year, eia860M_ver_mon, eia860M_ver_year, gdbinputname, gdboutname)

def processAEOandEIA860(dir, current_year, eia860M_ver_mon, eia860M_ver_year, gdbinputname, verbose=verbose):

    # ====================================================================================
    ## 1. Process AEO file
    (aeo_data, aeo_cols) = cleanAEOData(dir, current_year, gdbinputname)
    # ====================================================================================

    # ====================================================================================
    ## 2. Process EIA860M files and append operating, planned, and retired EIA860M units
    # Operating
    (eia860M_data_operating,storage_duration_op,eia_cols) = cleanEIA860MData(dir,eia860M_ver_mon,eia860M_ver_year,current_year,
                                                                             storage_duration=None,status='Operating')
    # Planned
    (eia860M_data_planned,_,eia_cols) = cleanEIA860MData(dir,eia860M_ver_mon,eia860M_ver_year,current_year,
                                                         storage_duration=storage_duration_op,status='Planned')
    # Retired
    (eia860M_data_retired,_,eia_cols) = cleanEIA860MData(dir,eia860M_ver_mon,eia860M_ver_year,current_year,
                                                         storage_duration=storage_duration_op,status='Retired')
    # Append them together
    eia860M_data = pd.concat([eia860M_data_operating,eia860M_data_planned,eia860M_data_retired],
                             ignore_index=True)
    # If summer capacity is missing, replace it with nameplate capacity
    eia860M_data.loc[eia860M_data['Net Summer Capacity (MW)'].isna(),
                     'Net Summer Capacity (MW)'] = eia860M_data['Nameplate Capacity (MW)']
    # If winter capacity is missing, replace it with nameplate capacity
    eia860M_data.loc[eia860M_data['Net Winter Capacity (MW)'].isna(),
                     'Net Winter Capacity (MW)'] = eia860M_data['Nameplate Capacity (MW)']
    # ====================================================================================
    
    # ====================================================================================
    ## 3. Merge AEO NEMS and EIA860M together
    nems_eia860 = mergeAEOandEIA860M(aeo_data,eia860M_data,aeo_cols,eia_cols)

    # ====================================================================================
    ## 4. Clean up final merged nems_eia file
    nems_eia860_operating_retired_planned_cleaned = cleanMergedAEOEIA860(aeo_data,nems_eia860,storage_duration=storage_duration_op,verbose=verbose)
    # ====================================================================================
    
    return nems_eia860_operating_retired_planned_cleaned

################################### CLEANING FUNCTIONS ###################################
#     These next two functions clean up the raw EIA 860M data and the AEO-NEMS data      #
##########################################################################################  

def cleanAEOData(dir, current_year, gdbinputname):
    """
    Processing unit data from the AEO-NEMS PLTF860 input file
    Processing steps include:
        - Formatting to align with the AEO-NEMS PLTF860 database (adding storage_duration column, 
          column renaming, adding wst)
        - Mapping tech names to ReEDS techs, adding scrubbers to post-1969 coal units
        - Assigning units with multiple owners into units with a single owner
    """
    
    aeo_data = pd.read_excel(os.path.join(dir,'inputs','aeo_nems',gdbinputname))
    aeo_data = aeo_data.astype({'T_PID':'string','T_UID':'string', 'T_SYR': 'int', 'T_RYR': 'int'})
    aeo_data['T_PID'] = aeo_data['T_PID'].str.replace(" ", "")
    aeo_data['T_UID'] = aeo_data['T_UID'].str.replace(" ", "")
    # Add a 'storage_duration' column
    aeo_data['storage_duration'] = pd.Series(np.nan, dtype=float, index=aeo_data.index)

    # Add techs to match with NEMS:
    aeo_data['tech'] = 'others'
    aeo_reeds_tech_map = pd.read_csv(os.path.join(dir,'inputs','tech_mappings','aeo_reeds_tech_map.csv'))
    aeo_data = aeo_data.merge(aeo_reeds_tech_map, on='EFDcd', how='left')
    aeo_data.loc[aeo_data['reeds_tech'].notna(), 'tech'] = aeo_data['reeds_tech']

    # Specify coal units with or without scrubbers
    # Coal units that came online prior to 1969 are without scrubbers
    coaluns = (aeo_data['tech'].str.contains("coal", na=False)) & (aeo_data['T_SYR']<=1969)
    # Coal units that came online after 1969 have installed scrubbers
    coalscrs = (aeo_data['tech'].str.contains("coal", na=False)) & (aeo_data['T_SYR']>1969)
    aeo_data.loc[coaluns,'tech'] = 'coalolduns'
    aeo_data.loc[coalscrs,'tech'] = 'coaloldscr'

    # Add wst to match with NEMS:
    cooling_tech = pd.read_csv(os.path.join(dir,'inputs','tech_mappings', 
                                            'tech_to_cooling_tech_map.csv'))
    aeo_data = aeo_data.merge(cooling_tech, on=['tech'], how='left')
    aeo_data = aeo_data.drop(columns='reeds_tech')
    aeo_data['status'] = '(OP) Operating'
    aeo_data.loc[aeo_data['T_RYR']<current_year,'status'] = '(R) Retired'
    aeo_data['sector'] = 'Electric Utility'
    aeo_data['nems'] = 1

    aeo_cols = ['T_PID','T_UID','tech','ctt','wst','T_SYR','T_RYR','THRATE','TCOUNT',
                'TC_SUM','TC_NP','TC_WIN','storage_duration','EFDcd','ECPcd',
                'T_CID','T_PNM','TVIN','T_PCA','TRFURB','T_VOM','T_FOM','T_SMO',
                'T_RMO','T_CCSROV','T_CCSF','T_CCSV','T_CCSHR','T_CAPAD','sector',
                'T_CCSCAPA','T_CCSLOC','T_LONG','T_LAT','status','nems']
    aeo_data = aeo_data[aeo_cols]

    # Handle units with multiple owners:
    # Set aside units with single owners
    aeo_data_single = aeo_data[aeo_data['TCOUNT']==1]
    # Units with multiple owners
    aeo_data_mult = aeo_data[aeo_data['TCOUNT']<1]
    
    # Collapse units that are shared across different owners into ones with single owners
    # First, retain the original online year for upgraded units
    aeo_data_mult_g = aeo_data_mult.groupby(['T_PID','T_UID','TVIN','T_CID'], as_index=False).first()
    # Then, collapse on T_PID, T_UID, and TVIN
    sum_cols = ['TC_SUM','TC_NP','TC_WIN','TCOUNT']
    mean_cols = ['THRATE','T_VOM','T_FOM','storage_duration']
    agg_cols = {col: 'first' for col in aeo_data_mult_g.columns if col not in ['T_PID','T_UID','TVIN'] + sum_cols + mean_cols}
    for col in sum_cols:
        agg_cols[col] = 'sum'
    for col in mean_cols:
        agg_cols[col] = 'mean'
    aeo_data_mult_g = aeo_data_mult_g.groupby(['T_PID','T_UID','TVIN'],as_index=False).agg(agg_cols)

    aeo_data_mult_g['TCOUNT'] = 1
    aeo_data_final = pd.concat([aeo_data_single,aeo_data_mult_g],ignore_index=True)
    return aeo_data_final, aeo_cols
  
def cleanEIA860MData(dir,ver_mon,ver_year,current_year,storage_duration,status,verbose=verbose):
    """
    Processes unit data from the "Operating", "Planned", and "Retired" sheets of the EIA-860M file.
    Processing steps include:
        - Calculating energy capacity and duration data for storage units
        - Mapping tech names to ReEDS techs, adding scrubbers to post-1969 coal units
        - Removal of units in AK and HI
        - Formatting to align with the AEO-NEMS PLTF860 database (column renaming, adding wst)
    """
    
    def _blank_converter(eia860M_input,column_name,to_float=False):
        "Converts empty cells ('' or only spaces) to NaN, then to float if desired"
        eia860M_input[column_name] = eia860M_data[column_name].replace(r'^\s*$', np.nan, regex=True)
        if to_float:
            eia860M_input[column_name] = eia860M_data[column_name].astype(float)
        return eia860M_input
    
    eia860M_data = pd.read_excel(os.path.join(dir,'inputs','eia860M',
                                              ver_mon+'_generator'+str(ver_year)+'.xlsx'), 
                                              sheet_name=status, header=1, index_col=False)
    # Check first row if it does not have any numeric value 
    # or it is empty, then drop it if that's the case
    if pd.to_numeric(eia860M_data.iloc[0], errors='coerce').isna().all():
        eia860M_data.columns = eia860M_data.iloc[0]
        eia860M_data = eia860M_data[1:]
    
    # Check last two rows if they are just note 
    # (do not have any numeric value), then drop them if that's the case
    if not eia860M_data.tail(2).map(lambda x: isinstance(x, (int, float)) and not pd.isna(x)).any().any():
        eia860M_data.drop(eia860M_data.tail(2).index,inplace = True)

    # Convert empty/blank capacity values to float type:
    for col in ['Net Summer Capacity (MW)','Net Winter Capacity (MW)','Nameplate Capacity (MW)']:
        eia860M_data = _blank_converter(eia860M_data,col,to_float=True)
    if status != 'Planned':
        eia860M_data = _blank_converter(eia860M_data,'Nameplate Energy Capacity (MWh)',to_float=True)

    # Calcuate capacity weighted average storage duration for all planned storage units 
    # based on battery units that came online in the last 5 years. We only use battery 
    # units here since other storage techs do not have energy capacity for most units
    storage_cats = ['Batteries','Flywheels','Natural Gas with Compressed Air Storage','Hydroelectric Pumped Storage']
    if status == 'Operating':
        storage_data = eia860M_data[(eia860M_data['Technology']=='Batteries') & 
                                    (eia860M_data['Operating Year']>=current_year-5)
                                    ].dropna(subset=['Nameplate Energy Capacity (MWh)'])
        storage_data['storage_duration'] = storage_data['Nameplate Energy Capacity (MWh)']/storage_data['Nameplate Capacity (MW)']
        # Weighted storage duration
        storage_duration = sum(storage_data['storage_duration']*storage_data['Nameplate Capacity (MW)']/storage_data['Nameplate Capacity (MW)'].sum())
    if status == 'Planned':
        eia860M_data.loc[eia860M_data['Technology'].isin(storage_cats),
                         'Nameplate Energy Capacity (MWh)'] = eia860M_data['Net Summer Capacity (MW)'] * storage_duration

    # Assign energy capacity to all (planned & operating) storage units that have missing values:
    eia860M_data.loc[(eia860M_data['Technology'].isin(storage_cats)) &
                     (eia860M_data['Nameplate Energy Capacity (MWh)'].isna()),
                     'Nameplate Energy Capacity (MWh)'] = eia860M_data['Net Summer Capacity (MW)'] * storage_duration
    # Calculate durations for all storage technologies
    eia860M_data['Storage Duration'] = eia860M_data['Nameplate Energy Capacity (MWh)']/eia860M_data['Net Summer Capacity (MW)']
    eia860M_data['Storage Duration'] = eia860M_data['Storage Duration'].round(2)
    eia860M_data = eia860M_data[eia860M_data['Plant ID'].notna()]

    # Only consider units in CONUS and in appropriate sectors
    eia860M_data = eia860M_data[(eia860M_data['Plant State'] != 'AK') & 
                                (eia860M_data['Plant State'] != 'HI') ]
    
    # Matching some columns' names with those in the AEO for merging later:
    eia860M_data = eia860M_data.rename({'Balancing Authority Code': 'T_PCA'}, axis=1)
    if status == 'Operating':
        eia860M_data = eia860M_data.rename({'Planned Retirement Year': 'T_RYR_EIA860', 
                                            'Operating Year': 'T_SYR_EIA860',
                                            'Planned Repower Year':'T_RPYR'}, axis=1)
        for col in ['T_SYR_EIA860','T_RYR_EIA860','T_RPYR']:
            eia860M_data = _blank_converter(eia860M_data,col,to_float=False)
        # If no retire year is given, give is 9999
        eia860M_data.loc[eia860M_data['T_RYR_EIA860'].isna(),'T_RYR_EIA860'] = 9999
    elif status == 'Planned':
        eia860M_data = eia860M_data.rename({'Planned Operation Year': 'T_SYR_EIA860'}, axis=1)
        eia860M_data = _blank_converter(eia860M_data,'T_SYR_EIA860',to_float=False)
        eia860M_data['T_RYR_EIA860'] = 9999
        eia860M_data['T_RPYR'] = np.nan
    elif status == 'Retired':
        eia860M_data = eia860M_data.rename({'Retirement Year': 'T_RYR_EIA860', 
                                            'Operating Year': 'T_SYR_EIA860'}, axis=1)
        for col in ['T_SYR_EIA860','T_RYR_EIA860']:
                    eia860M_data = _blank_converter(eia860M_data,col,to_float=False)
        eia860M_data['T_RPYR'] = np.nan

    eia860M_data = eia860M_data.reset_index(drop=True)

    # Add techs to match with NEMS:
    eia860M_data['tech'] = 'others'
    eia_reeds_tech_map = pd.read_csv(
        os.path.join(dir,'inputs','tech_mappings','eia_reeds_tech_map.csv')
    ).rename(columns={'eia_tech':'Technology'})
    eia860M_data = eia860M_data.merge(eia_reeds_tech_map, on='Technology', how='left')
    eia860M_data.loc[eia860M_data['reeds_tech'].notna(), 'tech'] = eia860M_data['reeds_tech']

    # Specify coal units with or without scrubbers
    # Coal units that came online prior to 1969 are without scrubbers
    coaluns = (eia860M_data['Technology'].str.contains("Conventional Steam Coal", na=False)) & (eia860M_data['T_SYR_EIA860']<=1969)
    # Coal units that came online after 1969 have installed scrubbers
    coalscrs = (eia860M_data['Technology'].str.contains("Conventional Steam Coal", na=False)) & (eia860M_data['T_SYR_EIA860']>1969)
    
    eia860M_data.loc[coaluns,'tech'] = 'coalolduns'
    eia860M_data.loc[coalscrs,'tech'] = 'coaloldscr'

    # Add wst to match with NEMS:
    cooling_tech = pd.read_csv(
        os.path.join(dir,'inputs','tech_mappings','tech_to_cooling_tech_map.csv'))
    eia860M_data = pd.merge(eia860M_data, cooling_tech, on=['tech'], how='left')

    # Clean up:
    # Note: if operating units are out of service but are out of service or on standby, 
    # we still consider them operating and available for dispatch
    if status == 'Retired':
        eia860M_data['Status'] = '(R) Retired'
    
    eia860M_data = eia860M_data.rename(columns={'Plant ID':'T_PID','Generator ID':'T_UID'})
    eia860M_data = eia860M_data.astype({'T_PID':'string','T_UID':'string'})
    eia860M_data['T_PID'] = eia860M_data['T_PID'].str.replace(" ", "")
    eia860M_data['T_UID'] = eia860M_data['T_UID'].str.replace(" ", "")
    
    eia860M_data = eia860M_data.reset_index(drop=True)
    eia860M_data['eia860'] = 1

    eia_cols = ['T_PID','T_UID','Plant Name','T_PCA','Sector','Unit Code',
                'Nameplate Capacity (MW)','Net Summer Capacity (MW)',
                'Net Winter Capacity (MW)','Nameplate Energy Capacity (MWh)',
                'Technology','tech','reeds_tech', 'ctt', 'wst',
                'Energy Source Code','T_SYR_EIA860','T_RYR_EIA860','T_RPYR',
                'Latitude', 'Longitude','Storage Duration','Status','eia860']

    eia860M_data_final = eia860M_data[eia_cols]
    return  eia860M_data_final,storage_duration,eia_cols

################################### MERGING FUNCTIONS ####################################
# These next two functions merge the cleaned EIA 860M data and AEO-NEMS data together    #
# and clean up the merged dataset                                                        #
########################################################################################## 

def mergeAEOandEIA860M(aeo_data,eia860M_data,aeo_cols,eia_cols):

    aeo_eia_cols = ['tech','TC_SUM','TC_NP','TC_WIN','T_RYR','T_SYR','T_RPYR',
                    'THRATE','T_PID','T_UID','T_PNM','TVIN','EFDcd','ECPcd',
                    'T_PCA','TRFURB','T_VOM','T_FOM','T_SMO','T_RMO','T_CCSROV',
                    'T_CCSF','T_CCSV','T_CCSHR','T_CAPAD','T_CCSCAPA','T_CCSLOC',
                    'T_LONG','T_LAT','ctt','wst','nems','eia860',
                    'sector','status','Technology','storage_duration']
    nems_eia860 = pd.merge(aeo_data, eia860M_data, on=['T_PID','T_UID'], 
                           how='outer', indicator=True)

    # Units that are perfectly matched between two dataset
    nems_eia860_merged = nems_eia860[nems_eia860['_merge']=='both']
    nems_eia860_merged = nems_eia860_merged.rename(columns={'tech_x':'tech','ctt_x':'ctt', 
                                                            'wst_x':'wst','T_PCA_x':'T_PCA'})

    # Replacing capacities, operating and retirement dates in NEMS with those in EIA860M if the ones in EIA860M are not nan
    nems_eia860_merged['TC_NP'] = np.where(nems_eia860_merged['Nameplate Capacity (MW)'].notna(), 
                                           nems_eia860_merged['Nameplate Capacity (MW)'], 
                                           nems_eia860_merged['TC_NP'])
    nems_eia860_merged['TC_SUM'] = np.where(nems_eia860_merged['Net Summer Capacity (MW)'].notna(), 
                                            nems_eia860_merged['Net Summer Capacity (MW)'], 
                                            nems_eia860_merged['TC_SUM'])
    nems_eia860_merged['TC_WIN'] = np.where(nems_eia860_merged['Net Winter Capacity (MW)'].notna(), 
                                            nems_eia860_merged['Net Winter Capacity (MW)'], 
                                            nems_eia860_merged['TC_WIN'])
    nems_eia860_merged['storage_duration'] = np.where(nems_eia860_merged['Storage Duration'].notna(), 
                                                      nems_eia860_merged['Storage Duration'], 
                                                      nems_eia860_merged['storage_duration'])
    nems_eia860_merged['T_PNM'] = np.where(nems_eia860_merged['Plant Name'].notna(), 
                                           nems_eia860_merged['Plant Name'],
                                           nems_eia860_merged['T_PNM'])
    nems_eia860_merged['T_SYR'] = np.where(nems_eia860_merged['T_SYR_EIA860'].notna(),
                                           nems_eia860_merged['T_SYR_EIA860'],
                                           nems_eia860_merged['T_SYR'])
    nems_eia860_merged['T_RYR'] = np.where(nems_eia860_merged['T_RYR_EIA860'].notna(),
                                           nems_eia860_merged['T_RYR_EIA860'],
                                           nems_eia860_merged['T_RYR'])
    nems_eia860_merged['T_LAT'] = np.where(nems_eia860_merged['Latitude'].notna(), 
                                           nems_eia860_merged['Latitude'], 
                                           nems_eia860_merged['T_LAT'])
    nems_eia860_merged['T_LONG'] = np.where(nems_eia860_merged['Longitude'].notna(),
                                            nems_eia860_merged['Longitude'],
                                            nems_eia860_merged['T_LONG'])
    nems_eia860_merged['sector'] = np.where(nems_eia860_merged['Sector'].notna(),
                                            nems_eia860_merged['Sector'],
                                            nems_eia860_merged['sector'])
    nems_eia860_merged['status'] = np.where(nems_eia860_merged['Status'].notna(),
                                            nems_eia860_merged['Status'],
                                            nems_eia860_merged['status'])
    
    nems_eia860_merged = nems_eia860_merged[aeo_eia_cols].copy()

    # Filter out planned units that are still far from being able to go online ontime
    status_to_keep = ['(OP) Operating',
                      '(OS) Out of service and NOT expected to return to service in next calendar year',
                      '(OA) Out of service but expected to return to service in next calendar year',
                      '(SB) Standby/Backup: available for service but not normally used',
                      '(V) Under construction, more than 50 percent complete',
                      '(U) Under construction, less than or equal to 50 percent complete',
                      '(TS) Construction complete, but not yet in commercial operation',
                      '(R) Retired']
    nems_eia860_merged = nems_eia860_merged[nems_eia860_merged['status'].isin(status_to_keep)]

    # Keep units in all EIA860M sectors, including commercial and industrial generators
    # (CHP and non-CHP). Almost none of the commercial and industrial units are in AEO-NEMS,
    # so nearly all of them come from EIA860M only.
    # ReEDS load already includes the onsite "direct use" load these units serve.
    sector_to_keep = ['Electric Utility', 'IPP CHP', 'IPP Non-CHP',
                      'Commercial CHP', 'Commercial Non-CHP',
                      'Industrial CHP', 'Industrial Non-CHP']
    nems_eia860_merged = nems_eia860_merged[nems_eia860_merged['sector'].isin(sector_to_keep)]

    # Units that are unmatched need to be remerged
    nems_eia860_unmerged = nems_eia860[nems_eia860['_merge']!='both']
    nems_eia860_unmerged['status'] = np.where(nems_eia860_unmerged['Status'].notna(),
                                              nems_eia860_unmerged['Status'],
                                              nems_eia860_unmerged['status'])
    nems_eia860_unmerged = nems_eia860_unmerged[nems_eia860_unmerged['status'].isin(status_to_keep)]

    nems_eia860_unmerged['sector'] = np.where(nems_eia860_unmerged['Sector'].notna(),
                                                  nems_eia860_unmerged['Sector'],
                                                  nems_eia860_unmerged['sector'])
    nems_eia860_unmerged = nems_eia860_unmerged[nems_eia860_unmerged['sector'].isin(sector_to_keep)]

    # Units that are in AOE-NEMS or EIA860M only
    nems_only = nems_eia860_unmerged[nems_eia860_unmerged['nems']==1]
    eia860_only = nems_eia860_unmerged[nems_eia860_unmerged['eia860']==1]

    nems_only = nems_only.rename(columns={'tech_x':'tech','ctt_x':'ctt','wst_x':'wst','T_PCA_x':'T_PCA'})
    eia860_only = eia860_only.rename(columns={'tech_x':'tech','ctt_x':'ctt','wst_x':'wst','T_PCA_x':'T_PCA'})
    nems_only = nems_only[aeo_cols]
    eia860_only = eia860_only[eia_cols]
    eia860_only['tech'] = 'others'
    eia860_only.loc[eia860_only['reeds_tech'].notna(), 'tech'] = eia860_only['reeds_tech']

    # Aggregate unmatched nems units by T_PID, T_SYR, T_RYR, and TVIN
    sum_cols = ['TC_SUM','TC_NP','TC_WIN']
    mean_cols = ['THRATE','T_VOM','T_FOM','storage_duration']
    agg_cols = {col: 'first' for col in nems_only.columns if col not in ['tech','T_PID','T_SYR','T_RYR','TVIN'] + sum_cols + mean_cols}
    for col in sum_cols:
        agg_cols[col] = 'sum'
    for col in mean_cols:
        agg_cols[col] = 'mean'
    nems_only = nems_only.groupby(['tech','T_PID','T_SYR','T_RYR','TVIN'], as_index=False).agg(agg_cols)

    # Aggregate unmatched eia860M units by Technology, T_PID, T_SYR, and T_RYR
    sum_cols = ['Nameplate Capacity (MW)','Net Summer Capacity (MW)',
                'Net Winter Capacity (MW)','Nameplate Energy Capacity (MWh)']
    mean_cols = ['Storage Duration']
    agg_cols = {col: 'first' for col in eia860_only.columns if col not in ['Technology','T_PID','T_SYR_EIA860','T_RYR_EIA860'] + sum_cols + mean_cols}
    for col in sum_cols:
        agg_cols[col] = 'sum'
    for col in mean_cols:
        agg_cols[col] = 'mean'
    eia860_only = eia860_only.groupby(['Technology','T_PID','T_SYR_EIA860','T_RYR_EIA860'], as_index=False).agg(agg_cols)

    nems_eia_remerge = nems_only.merge(eia860_only,on=['tech','T_PID'],how='outer',indicator=True)

    nems_eia_remerge = nems_eia_remerge.rename(columns={'tech_x':'tech','T_UID_x':'T_UID',
                                                        'ctt_x':'ctt','wst_x':'wst','T_PCA_x':'T_PCA'})
    nems_eia_remerge['ctt'] = nems_eia_remerge['ctt'].fillna(nems_eia_remerge['ctt_y'])
    nems_eia_remerge['wst'] = nems_eia_remerge['wst'].fillna(nems_eia_remerge['wst_y'])
    nems_eia_remerge['T_UID'] = nems_eia_remerge['T_UID'].fillna(nems_eia_remerge['T_UID_y'])
    nems_eia_remerge['T_SYR'] = nems_eia_remerge['T_SYR'].fillna(nems_eia_remerge['T_SYR_EIA860'])
    nems_eia_remerge['T_RYR'] = nems_eia_remerge['T_RYR'].fillna(nems_eia_remerge['T_RYR_EIA860'])
    nems_eia_remerge['TC_NP'] = nems_eia_remerge['TC_NP'].fillna(nems_eia_remerge['Nameplate Capacity (MW)'])
    nems_eia_remerge['TC_SUM'] = nems_eia_remerge['TC_SUM'].fillna(nems_eia_remerge['Net Summer Capacity (MW)'])
    nems_eia_remerge['TC_WIN'] = nems_eia_remerge['TC_WIN'].fillna(nems_eia_remerge['Net Winter Capacity (MW)'])
    nems_eia_remerge['storage_duration'] = nems_eia_remerge['storage_duration'].fillna(nems_eia_remerge['Storage Duration'])
    nems_eia_remerge['T_PNM'] = nems_eia_remerge['T_PNM'].fillna(nems_eia_remerge['Plant Name'])
    nems_eia_remerge['T_LAT'] = nems_eia_remerge['T_LAT'].fillna(nems_eia_remerge['Latitude'])
    nems_eia_remerge['T_LONG'] = nems_eia_remerge['T_LONG'].fillna(nems_eia_remerge['Longitude'])
    nems_eia_remerge['status'] = nems_eia_remerge['status'].fillna(nems_eia_remerge['Status'])
    # Use the EIA860M sector where available; AEO-NEMS units default to 'Electric Utility'
    nems_eia_remerge['sector'] = nems_eia_remerge['Sector'].fillna(nems_eia_remerge['sector'])

    nems_eia_remerge = nems_eia_remerge[aeo_eia_cols].copy()
    nems_eia860_final = pd.concat([nems_eia860_merged, nems_eia_remerge],ignore_index=True)
    nems_eia860_final = nems_eia860_final.rename(columns={'Technology':'Description'})
    nems_eia860_final['nems'] = nems_eia860_final['nems'].fillna(0)
    nems_eia860_final['eia860'] = nems_eia860_final['eia860'].fillna(0)

    return nems_eia860_final

def _addHeatrates(nems_eia860):
    # Techs that have 0 heat rate
    noheatrates = ['battery_li','csp-ns','pv','pvb','pumped-hydro','hydro','wind-ofs','wind-ons']
    nems_eia860.loc[nems_eia860['tech'].isin(noheatrates),'THRATE'] = 0
    # Add in heat rates for planned units and units with missing heatrate values, using capacity 
    # weighted average heatrate by technology from units that came online within the last 5 years
    hr_data = nems_eia860.dropna(subset='THRATE')
    hr_data = hr_data[(hr_data['THRATE']>0) & (hr_data['T_SYR']>=current_year-5)]
    hr_data = hr_data[['tech','TC_NP','THRATE']]
    hr_data_tech = hr_data.groupby('tech',as_index=False).sum().drop(columns='THRATE').rename(columns={'TC_NP':'TC_NP_tot'})
    hr_data = hr_data.merge(hr_data_tech,on='tech',how='left')
    hr_data['THRATE_adj'] = hr_data['THRATE']*hr_data['TC_NP']/hr_data['TC_NP_tot']
    hr_data = hr_data.groupby('tech',as_index=False).sum().drop(
        columns=['THRATE','TC_NP','TC_NP_tot']).rename(columns={'THRATE_adj':'THRATE'})
    hr_assignments = hr_data.set_index('tech')['THRATE'].to_dict()

    # Assign all planned coal units heatrate of coaloldscr, which is the only type of 
    # coal units that came online within the last 5 years
    hr_assignments['coalolduns'] = hr_assignments['coaloldscr']
    hr_assignments['coal-new'] = hr_assignments['coaloldscr']
    hr_assignments['coal-igcc'] = hr_assignments['coaloldscr']

    # CHP units without heat rates (mostly EIA860M-only commercial and industrial units) get
    # CHP-specific heat rates. Using recent builds across all sectors would make these
    # mostly older, smaller units look more efficient than the utility fleet.
    chp_missing_hr = (nems_eia860['chp']==1) & (nems_eia860['THRATE'].isna())
    chp_hr_assignments = chpHeatrates(nems_eia860)
    nems_eia860.loc[chp_missing_hr,'THRATE'] = (nems_eia860.loc[chp_missing_hr,'tech']
                                                .map(chpHeatrateGroup).map(chp_hr_assignments))

    # Assign heatrates to units without heatrate values
    nems_eia860['THRATE'] = nems_eia860['THRATE'].fillna(nems_eia860['tech'].map(hr_assignments))

    return nems_eia860

def chpHeatrateGroup(tech):
    # Pool coal techs, since few coal CHP units have heat rates
    return 'coal' if 'coal' in str(tech) else tech

def weightedMedian(values, weights):
    order = np.argsort(values)
    values = np.asarray(values)[order]
    cum_weights = np.cumsum(np.asarray(weights)[order])
    return values[np.searchsorted(cum_weights, 0.5*cum_weights[-1])]

def chpHeatrates(nems_eia860, min_units=5):
    # Capacity-weighted median heat rate by tech for CHP units with heat rates (from AEO-NEMS),
    # across all vintages. The median limits the effect of outliers. Techs with fewer than
    # min_units CHP units with heat rates fall back to the default assignment.
    hr_chp = nems_eia860[(nems_eia860['chp']==1) & (nems_eia860['THRATE']>0) &
                         (nems_eia860['TC_SUM']>0)].copy()
    hr_chp['hr_group'] = hr_chp['tech'].map(chpHeatrateGroup)
    chp_hr_assignments = {}
    for group, df in hr_chp.groupby('hr_group'):
        if len(df) >= min_units:
            chp_hr_assignments[group] = weightedMedian(df['THRATE'], df['TC_SUM'])
            print(f"CHP heat rate for {group}: {chp_hr_assignments[group]:.0f} Btu/kWh "
                  f"(from {len(df)} units)")
    return chp_hr_assignments

def flagCHP(nems_eia860):
    # Flag combined heat and power (CHP) units: units in a CHP sector in EIA860M
    # ('IPP CHP', 'Commercial CHP', 'Industrial CHP') that burn fuel. EIA860M assigns
    # sectors by plant, so non-thermal units at CHP plants (e.g., solar, batteries,
    # hydro, wind) keep their plant's sector but are not flagged as CHP.
    # Some CHP units are in a non-CHP sector (e.g., utility-owned CHP), so units that burn
    # fuel are also flagged if 'CHP' starts a word in the plant name or is anywhere in the
    # unit ID. 'Cogen' is not used because EIA860M lists many plants with that in their
    # name as non-CHP.
    non_thermal_techs = ['battery_li','pv','pvb','csp-ns','wind-ons','wind-ofs',
                         'hydro','pumped-hydro','geothermal']
    sector = nems_eia860['sector'].fillna('')
    chp_sector = sector.str.contains('CHP') & ~sector.str.contains('Non-CHP')
    chp_name = (nems_eia860['T_PNM'].astype(str).str.contains(r'\bCHP', case=False) |
                nems_eia860['T_UID'].astype(str).str.contains('CHP', case=False))
    nems_eia860['chp'] = ((chp_sector | chp_name) &
                          ~nems_eia860['tech'].isin(non_thermal_techs)).astype(int)
    return nems_eia860

def _assign_psh_energy_capacity_storage_duration(nems_eia860M_in,verbose=verbose):
    """
    Assign energy capacity values to and calculate storage durations for PSH units 
        based on data from /psh/data/GESDB_Projects_complete RS_v3_fromORNL.xlsx.
    Storage durations are calculated by dividing the nameplate energy capacity of the unit
        by its summer capacity.
    
    A 3-step process is employed for matching energy capacities from the GESDB input file
        to the generator database units:
        1. Match plants based on the "short name" in the GESDB database
        2. Match plants based on the "long name" in the GESDB database
        3. Manual matching based on user-defined pairings
    """
    
    nems_eia860M = nems_eia860M_in.copy()
    # Collect PSH units from EIA860M data and ingest duration data
    ## Locate via Description column to filter out Flywheel PSH technologies
    psh_units = nems_eia860M_in.loc[nems_eia860M_in['Description']=='Hydroelectric Pumped Storage'].copy()
    psh_data = pd.read_excel(
        os.path.join(dir,'inputs','GESDB','GESDB_Projects_complete RS_v3_fromORNL.xlsx'), 
        sheet_name='Summary',index_col='Title'
    ).drop(index=['Total']).reset_index()

    print(" - Matching PSH plants with GESDB data...")
    # Match 1: Match units using shorter plant name
    psh_units['matched_name'] = _match_plant_names(
        psh_units, psh_data, units_col='T_PNM', data_col='Title_short',
        out_col='matched_name', verbose=verbose
    )
    # Match 2: Match unmatched units using full plant name
    psh_nan = psh_units['matched_name'].isna()
    psh_units.loc[psh_nan,'matched_name'] = _match_plant_names(
        psh_units.loc[psh_nan], psh_data, units_col='T_PNM', data_col='Title',
        strip_strings=['Hydroelectric ','Hydro ','Plant','Dam','Project','Station'],
        out_col='matched_name', verbose=verbose
    )
    # Match 3: manually match units to corersponding plant name
    dict_plant_match = {
        # T_PNM : Title_short
        'Grand Coulee' : 'John W. Keys',
        'Lake Hodges Hydroelectric Facility' : 'Olivenhain-Hodges'
    }
    psh_nan = psh_units['matched_name'].isna()
    psh_units.loc[psh_nan,'matched_name'] = psh_units.loc[psh_nan,'T_PNM'].map(dict_plant_match)
    if verbose:
        print("   - Manually-matched PSH plants:")
        for key,val in dict_plant_match.items(): print(f"     - {key} -> {val}")
    # Check for plants with missing mapping before replacing energy capacity data
    missing_match = psh_units.loc[psh_units['matched_name'].isna()]
    assert len(missing_match)==0, (f"There are still {len(missing_match)} operating PSH plants that must be matched with data from GESDB."
        "\nRun a_data_cleaning.py with verbose=True to identify unmatched plants."
    )
    # Calculate energy capacities and storage durations based on the fractional capacity of each unit in a plant
    for plant in psh_units['matched_name'].unique():
        plant_units = psh_units.loc[psh_units['matched_name']==plant].copy()
        plant_units['cap_frac'] = plant_units['TC_NP']/plant_units['TC_NP'].sum()
        plant_units['energy_capacity_MWh'] = plant_units['cap_frac'] * psh_data.set_index('Title_short').loc[plant,'Energy (MWh)']
        ## Storage durations are based on the summer capacity of each unit
        plant_units['storage_duration'] = plant_units['energy_capacity_MWh'] / plant_units['TC_SUM']
        psh_units.update(plant_units.drop('cap_frac', axis=1))
    # Create column for pumping capacity, using summer capacities as placeholders
    psh_units['pump_capacity_MW'] = psh_units['TC_SUM'].copy()
    nems_eia860M['pump_capacity_MW'] = np.nan
    # Update original dataframe
    nems_eia860M.update(psh_units)

    return nems_eia860M

def _match_plant_names(units, data, units_col='T_PNM', data_col='Title_short',
                    out_col='matched_name', strip_strings=[], cutoff=0.6, verbose=verbose):
    """
    Fuzzy-match units[units_col] to data[data_col], returning original casing.
    """
    
    def _best_match(query):
        "Inner function used in lambda function for fuzzy-matching"
        matches = get_close_matches(query, names_lower, n=1, cutoff=cutoff)
        
        return matches[0] if matches else None
    
    # Strip certain substrings from plant name for easier fuzzy matching
    if len(strip_strings):
        for s in strip_strings:
            data[data_col] = data[data_col].str.replace({sub: '' for sub in strip_strings}, regex=True)
    # Lowercase mappings for easier fuzzy matching
    names_lower = data[data_col].str.lower()
    lower_to_orig = data[data_col].groupby(names_lower).first()
    orig_to_titleshort = dict(zip(data[data_col],data['Title_short']))
    
    # Fuzzy-match procedure
    units[out_col] = (units[units_col].str.lower()
                        .apply(_best_match)
                        .map(lower_to_orig)
                        .map(orig_to_titleshort)
    )
    
    # Debugging Procedure: Print plant mappings 
    if verbose:
        mapping = units[[units_col, out_col]].drop_duplicates()
        print("   - Matched PSH plants:")
        for plant, title in zip(mapping[units_col], mapping[out_col]):
            if isinstance(title, str):
                print(f"     - {plant} -> {title}")
        print("   - Unmatched PSH plants")
        unique_plants = 0
        for plant, title in zip(mapping[units_col], mapping[out_col]):
            if not isinstance(title, str):
                print(f"     - {plant}")
                unique_plants += 1
        n_unmatched = units[out_col].isna().sum()
        print(f"   [{len(units) - n_unmatched}/{len(units)} units matched "
                f"({n_unmatched} units ({unique_plants} plants) unmatched)]")

    return units[out_col]

def cleanMergedAEOEIA860(aeo_orig, nems_eia860, storage_duration, verbose=verbose):
    # Handling upgrades
    nems_eia860['TVIN'] = nems_eia860['TVIN'].fillna(1)
    # Set aside units that are not upgrades
    nems_eia_non_upgrades = nems_eia860[nems_eia860['TVIN']<6]
    # For upgraded units, there are two rows in AEO-NEMS (one with TVIN=6 and one with TVIN=7), 
    # but there is only one row with original start year and no TVIN in EIA860M. So during
    # merging, EIA860M might override start years and retire years for these units.
    # As a result, here we put back the start years and retire years of these units to
    # original values in AEO-NEMS
    nems_eia_upgrades = nems_eia860[(nems_eia860['TVIN']==6)| (nems_eia860['TVIN']==7)]
    aeo_orig = aeo_orig[(aeo_orig['TVIN']==6) | (aeo_orig['TVIN']==7)]
    aeo_orig = aeo_orig.rename(columns={'T_SYR':'T_SYR_aeo','T_RYR':'T_RYR_aeo'})
    aeo_orig = aeo_orig[['T_PID','T_UID','TVIN','T_SYR_aeo','T_RYR_aeo']]
    aeo_orig = aeo_orig.drop_duplicates()
    nems_eia_upgrades = nems_eia_upgrades.merge(aeo_orig, on=['T_PID','T_UID','TVIN'], how='left')
    nems_eia_upgrades[['T_SYR','T_RYR']] = nems_eia_upgrades[['T_SYR_aeo','T_RYR_aeo']]
    nems_eia_upgrades = nems_eia_upgrades.drop(columns=['T_SYR_aeo','T_RYR_aeo'])

    nems_eia860 = pd.concat([nems_eia_non_upgrades, nems_eia_upgrades],ignore_index=True)

    ## Further clean up
    # Flag CHP units (needed for heat rate assignment)
    nems_eia860 = flagCHP(nems_eia860)
    # Add heat rate for unmatched EIA860M units:
    nems_eia860_final = _addHeatrates(nems_eia860)
    
    # coal-new technologies are scrubbed coal units with an online data of 1995 of later
    coal_new_filter = (nems_eia860_final['tech'].isin(['coaloldscr'])) & (nems_eia860_final['TRFURB'] >= 1995)
    nems_eia860_final.loc[coal_new_filter, 'tech'] = 'coal-new'
            
    # Assign energy capacity to batteries that are not in EIA860M but are in NEMS
    nems_eia860_final.loc[((nems_eia860_final['tech'].str.contains('battery')) | 
                           (nems_eia860_final['tech'].str.contains('pumped-hydro'))) & 
                          (nems_eia860_final['nems']==1) &
                          (nems_eia860_final['eia860']==0),'storage_duration'] = storage_duration
    nems_eia860_final = nems_eia860_final.reset_index(drop=True)

    # For units that are marked PV in EIA860 but DST (battery) in NEMS, consider them PV 
    nems_eia860_final.loc[((nems_eia860_final['EFDcd']=='DST') & 
                           (nems_eia860_final['Description'].str.contains('Solar'))),'tech'] = 'pv'
    
    # Add energy capacity column:
    nems_eia860_final['energy_capacity_MWh'] = nems_eia860_final['storage_duration'] * nems_eia860_final['TC_SUM']

    # Override PSH energy capacity and storage duration with data from GESDB
    nems_eia860_final = _assign_psh_energy_capacity_storage_duration(nems_eia860_final,verbose=verbose)

    # Rounding
    rounding_cols = ['TC_NP', 'TC_WIN','TC_SUM','T_VOM','T_FOM','T_CCSROV','T_CCSF','T_CCSV',
                     'T_CCSHR','T_CAPAD','storage_duration','energy_capacity_MWh']
    nems_eia860_final[rounding_cols] = nems_eia860_final[rounding_cols].round(2)
    
    ## For pvb units:
    # If pvb units have energy cap (assigned as batteries in EIA860), rename their tech as pvb_battery
    # If pvb units do not have energy cap (assigned as solar PV in EIA860), rename their tech as pvb_pv
    nems_eia860_final.loc[(nems_eia860_final['tech']=='pvb') & (~nems_eia860_final['storage_duration'].isna()), 'tech'] = 'pvb_battery'
    nems_eia860_final.loc[(nems_eia860_final['tech']=='pvb') & (nems_eia860_final['storage_duration'].isna()), 'tech'] = 'pvb_pv'

    # Drop tech = 'others'. These are flywheels and the EIA860M 'All Other' technology, which
    # is mostly waste heat and purchased steam. ReEDS has no matching tech for these, and
    # using a fossil tech such as o-g-s would charge them for fuel they do not buy.
    nems_eia860_final = nems_eia860_final[nems_eia860_final['tech']!='others']

    # Rename all "pv" to "upv" and "geothermal" to "geohydro_allkm":
    nems_eia860_final.loc[(nems_eia860_final['tech'] == 'pv'), 'tech'] = 'upv'
    nems_eia860_final.loc[(nems_eia860_final['tech'] == 'geothermal'), 'tech'] = 'geohydro_allkm'

    return nems_eia860_final

if __name__ == "__main__":
    print("Starting a_data_cleaning.py")

    (dir, current_year, eia860M_ver_mon, eia860M_ver_year, gdbinputname, gdboutname) = params()

    # Add EIA860M planned units, missing operating units, and updated retirement years to NEMS dataset:
    nems_cleaned = processAEOandEIA860(dir, current_year, eia860M_ver_mon, eia860M_ver_year, gdbinputname) 

    # ====================================================================================
    # Save output file:
    output_path = os.path.join(dir,'outputs')
    os.makedirs(output_path, exist_ok=True)
    intermediate_output_path = os.path.join(output_path,'intermediate_outputs')
    os.makedirs(intermediate_output_path, exist_ok=True)

    nems_cleaned.to_csv(os.path.join(intermediate_output_path, gdboutname), index=False)
    # ====================================================================================

    print("Finished a_data_cleaning.py")
