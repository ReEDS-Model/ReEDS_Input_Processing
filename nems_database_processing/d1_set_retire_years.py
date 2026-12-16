"""
Updated December 2 2026

This sub-script:
    1. Keeps announced retire years and sets the retire year to 9999 if there is none
       (ReEDS sets the retire years of those units from LifeStartYear and maxage.csv)
    2. Converts coal units to gas, using the coal conversions file
    3. Revise retire years and technology conversion of a few special units
"""

import pandas as pd
import numpy as np
import os

# Units on standby or out of service still count as operating
OPERATING_STATUS = ['(OP) Operating',
                    '(OS) Out of service and NOT expected to return to service in next calendar year',
                    '(OA) Out of service but expected to return to service in next calendar year',
                    '(SB) Standby/Backup: available for service but not normally used']

def find_coal_units(nems,conversions):
    """
    Return conversions indexed by the matching running coal unit in nems.
    Units that exist but are no longer running on coal are skipped, since EIA860M or
    AEO-NEMS already show the change. Units that do not exist raise an error.
    """
    running_coal = nems['tech'].str.contains('coal',na=False) & nems['status'].isin(OPERATING_STATUS)
    found = []
    for _, row in conversions.iterrows():
        unit = (nems['T_PID']==row['T_PID']) & (nems['T_UID']==row['T_UID'])
        match = nems.index[unit & running_coal]
        name = f"{row['T_PNM']} unit {row['T_UID']} (T_PID {row['T_PID']})"
        if not unit.any():
            raise ValueError(f'{name} in the coal conversions file is not in the database')
        if len(match) > 1:
            raise ValueError(f'{name} in the coal conversions file matches several running coal units')
        if len(match) == 0:
            print(f'{name} is not running on coal in the data, so its gas conversion is skipped. '
                  'Consider removing it from the coal conversions file.')
            continue
        found.append({**row.to_dict(),'idx':match[0]})
    return pd.DataFrame(found,columns=list(conversions.columns)+['idx']).set_index('idx')

def set_retire_years(nems,coal_conversions):

# =============================================================================
# Technology naming convention
# =============================================================================

    nems['tech'] = nems['tech'].replace('csp','csp-ns',inplace=True)
    nems['tech'] = nems['tech'].replace('hyded','hydED',inplace=True)
    nems['tech'] = nems['tech'].replace('hydend','hydEND',inplace=True)
    nems['tech'] = nems['tech'].replace('hydnpnd','hydNPND',inplace=True)
    nems['tech'] = nems['tech'].replace('hydnd','hydND',inplace=True)
    
    nems.loc[(nems['tech'] == 'pv'), 'tech'] = 'upv'
    
    # =============================================================================
    # Retire years
    # =============================================================================

    ### Coal units that convert to gas
    conversions = pd.read_csv(os.path.join('inputs','coal_conversions',coal_conversions),
                              dtype={'T_UID':str})
    if conversions.duplicated(['T_PID','T_UID']).any():
        raise ValueError('The coal conversions file lists a unit more than once')
    if conversions[['coal_retire_year','gas_start_year']].isna().any().any():
        raise ValueError('Every unit in the coal conversions file needs coal_retire_year and gas_start_year')
    if (conversions['gas_start_year'] < conversions['coal_retire_year']).any():
        raise ValueError('In the coal conversions file, gas cannot start before coal retires')

    nems['T_PNM'] = nems['T_PNM'].apply(lambda x: x.rstrip())

    # These units retire as coal units in coal_retire_year. The conversion replaces any
    # repower year from EIA860M. The gas units are added below.
    conversions = find_coal_units(nems,conversions)
    nems.loc[conversions.index,'T_RYR'] = conversions['coal_retire_year']
    nems.loc[conversions.index,'T_RPYR'] = np.nan

    nems['T_RYR'].fillna(9999,inplace=True)
    nems['T_RYR'] = nems['T_RYR'].replace(' ',9999)
    nems['T_RYR'] = nems['T_RYR'].replace('',9999)
    nems['T_RYR'] = pd.to_numeric(nems['T_RYR']).astype(int)

    # Lifetimes start from the start year, or from the refurbishment year
    # if an operating unit was refurbished after it started
    operating = nems['status'].isin(OPERATING_STATUS)
    refurbished = operating & (nems['TRFURB'] > nems['T_SYR'])
    nems['LifeStartYear'] = nems['T_SYR'].where(~refurbished,nems['TRFURB'])

    for i in range(0,len(nems),1):
        ## Reset start year based on repower year
        if (pd.notna(nems.at[i,'T_RPYR'])) and (nems.loc[i,'T_RPYR'] > nems.loc[i,'T_RYR']):
            # If repower year is immediately after retire year, keep start year
            # (in this case the unit is not considered a new unit).
            # If not, the unit is retired and then restarts, so update start year as repower year
            # (in this case the unit is considered a new unit with online year = repower year).
            # Either way, its lifetime starts in the repower year.
            if nems.loc[i,'T_RYR'] + 1 != nems.loc[i,'T_RPYR']:
                nems.loc[i,'T_SYR'] = nems.loc[i,'T_RPYR']
            nems.loc[i,'LifeStartYear'] = nems.loc[i,'T_RPYR']
            nems.loc[i,'T_RYR'] = 9999

    exist = nems['T_RYR'] > 2010
    not_exist = nems['T_RYR'] <= 2010
    nems.loc[exist,'IsExistUnit'] = True
    nems.loc[not_exist,'IsExistUnit'] = False

    nems['T_SYR'] = nems['T_SYR'].astype(int)

    # =========================================================================
    # Update retirement years and technology conversion for a few units
    # -------------------------------------------------------------------------
    nems_cleaned = nems.copy()

    ### Monroe: Units 3,4 changed to 2029 and units 1,2 to 2033:
    nems_cleaned.loc[(nems_cleaned['T_PNM'].str.contains('Monroe \\(MI\\)')) &
                     (nems_cleaned['tech']=='coaloldscr') & (nems_cleaned['T_RYR'] > 2021) &
                     ((nems_cleaned['T_UID']=='3') | (nems_cleaned['T_UID']=='4')),
                     'T_RYR'] = 2029
    
    nems_cleaned.loc[(nems_cleaned['T_PNM'].str.contains('Monroe \\(MI\\)')) &
                     (nems_cleaned['tech']=='coaloldscr') & (nems_cleaned['T_RYR'] > 2021) & 
                     ((nems_cleaned['T_UID']=='1') | (nems_cleaned['T_UID']=='2')),
                     'T_RYR'] = 2033
    
    ### Convert coal units to gas steam units, using the coal conversions file:
    # Both the old coal unit and the new gas unit are kept in the database.
    # The gas unit keeps the coal unit's capacity and heat rate, since it uses the same steam plant
    df_temp = nems_cleaned.loc[conversions.index].copy()
    df_temp['tech'] = 'o-g-s'
    df_temp['EFDcd'] = 'STG'
    df_temp['ECPcd'] = 'ST'
    df_temp['ctt'] = 'n'
    df_temp['Description'] = 'Natural Gas Steam Turbine'
    df_temp['TVIN'] = 1
    df_temp['T_SYR'] = conversions['gas_start_year'].astype(int)
    df_temp['T_RYR'] = conversions['gas_retire_year'].fillna(9999).astype(int)
    df_temp['LifeStartYear'] = df_temp['T_SYR']
    df_temp['TRFURB'] = df_temp['T_SYR']
    # Mark these units, since they keep the costs of the coal unit (see d_additional_inputs.py)
    df_temp['coal_conversion'] = True
    nems_cleaned['coal_conversion'] = False
    nems_cleaned = pd.concat([nems_cleaned, df_temp], axis=0)
    nems_cleaned = nems_cleaned.reset_index(drop=True)

    ### Belle River: Convert coal units to peakers in 2026:
    df_temp = nems_cleaned[(nems_cleaned['FIPS']=='p26147') & 
                           (nems_cleaned['T_PNM'].str.contains('Belle River')) &
                           (nems_cleaned['EFDcd']=='CSU')].copy()
    df_temp['tech'] = 'o-g-s'
    # Assign gas-cc heat rate to the upgraded unit using NG CT heat rate from ATB 2025
    df_temp['THRATE'] = 9717
    df_temp['EFDcd'] = 'CTN'
    df_temp['T_SYR'] = 2026
    df_temp['T_RYR'] = 2081
    df_temp['coal_conversion'] = True

    nems_cleaned.loc[(nems_cleaned['FIPS']=='p26147') & (nems_cleaned['T_RYR'] > 2021) &
                     (nems_cleaned['T_PNM'].str.contains('Belle River')) &
                     (nems_cleaned['EFDcd']=='CSU'),
                     'T_RYR'] = 2026
    
    nems_cleaned = pd.concat([nems_cleaned, df_temp], axis=0)
    nems_cleaned = nems_cleaned.reset_index(drop=True)

    ### Edgewater unit 5: Retire coal unit in 2025 and convert it to gas-cc in 2028:
    # Both old coal unit and new gas-cc unit are kept in the database
    # Add new row for new unit (gas-cc)
    df_temp = nems_cleaned[(nems_cleaned['T_PNM'].str.contains('Edgewater')) &
                           (nems_cleaned['T_UID'].str.contains('5')) &
                           (nems_cleaned['EFDcd']=='CSC')].copy()
    df_temp['tech'] = 'gas-cc'
    # Assign gas-cc heat rate to the upgraded unit using NG 2x1 H-Frame CC heat rate from ATB 2025
    df_temp['THRATE'] = 6113
    df_temp['EFDcd'] = 'CTN'
    df_temp['T_SYR'] = 2028
    df_temp['T_RYR'] = 2083
    # Keep the old coal unit and update its retirement year to 2025
    nems_cleaned.loc[(nems_cleaned['T_RYR'] > 2021) &
                     (nems_cleaned['T_UID'].str.contains('5')) &
                     (nems_cleaned['T_PNM'].str.contains('Edgewater')) &
                     (nems_cleaned['EFDcd']=='CSC'),
                     'T_RYR'] = 2025
    nems_cleaned = pd.concat([nems_cleaned, df_temp], axis=0)
    nems_cleaned = nems_cleaned.reset_index(drop=True)

    ### Transalta Centralia unit 2: Retire coal unit in 2026 (unit was expected to retire in 2025
    # but ordered to stay online until 2026), and convert it to gas-cc in 2028:
    # Add new row for new unit (gas-cc)
    df_temp = nems_cleaned[(nems_cleaned['T_PID']==3845) &
                            (nems_cleaned['T_UID']=='2') &
                            (nems_cleaned['EFDcd']=='CSC')].copy()
    df_temp['tech'] = 'gas-cc'
    df_temp['THRATE'] = 6113
    df_temp['EFDcd'] = 'CTN'
    df_temp['T_SYR'] = 2028
    df_temp['T_RYR'] = 2083
    # Keep the old coal unit and change retire year to 2026
    nems_cleaned.loc[(nems_cleaned['T_PID']==3845) &
                     (nems_cleaned['T_UID']=='2') &
                     (nems_cleaned['EFDcd']=='CSC'),
                     ['T_SYR','T_RYR']] = [1973,2026]  
    nems_cleaned = pd.concat([nems_cleaned, df_temp], axis=0)
    nems_cleaned = nems_cleaned.reset_index(drop=True)

    ### Diablo Canyon Nuclear Plant: Retire 1122 MW unit in 2029 and 1118 MW unit in 2030
    nems_cleaned.loc[(nems_cleaned['T_RYR'] > 2021) &
                     (nems_cleaned['T_PNM'].str.contains('Diablo Canyon')) &
                     (nems_cleaned['tech']=='nuclear') & (nems_cleaned['TC_SUM'] == 1122),
                     'T_RYR'] = 2029
    
    nems_cleaned.loc[(nems_cleaned['T_RYR'] > 2021) &
                     (nems_cleaned['T_PNM'].str.contains('Diablo Canyon')) &
                     (nems_cleaned['tech']=='nuclear') & (nems_cleaned['TC_SUM'] == 1118),
                     'T_RYR'] = 2030  

    ### Duane Arnold Nuclear: Restart in 2029:
    df_temp = nems_cleaned[(nems_cleaned['T_PNM'].str.contains('Duane Arnold')) &
                           (nems_cleaned['T_PID']==1060) &
                           (nems_cleaned['T_UID'].str.contains('1')) &
                           (nems_cleaned['EFDcd']=='CNU')].copy()
    df_temp['tech'] = 'nuclear'
    df_temp['T_SYR'] = 2029
    df_temp[['T_RYR','status']] = [2109,'(P) Planned']

    nems_cleaned = pd.concat([nems_cleaned, df_temp], axis=0)
    nems_cleaned = nems_cleaned.reset_index(drop=True)        

    # =========================================================================
    
    # =============================================================================
    # Formatting
    # =============================================================================
    
    # Note that T_SYR is the online year for the most recent time the unit
    # came online. TRFURB holds the original start date of the plant.
    nems_cleaned.rename(columns={'TC_SUM':'summer_power_capacity_MW','T_RYR':'RetireYear',
                                 'T_SYR':'StartYear','THRATE':'HeatRate'},inplace=True)
            
    no_hr = ['hydED','hydEND','hydNPND','hydND','pumped-hydro','wind-ons','wind-ofs',
             'csp-ns','dupv','upv','battery_li','pvb_pv','pvb_battery']
    
    nems_cleaned.loc[nems_cleaned['tech'].isin(no_hr),'HeatRate'] = np.nan
    nems_cleaned = nems_cleaned.reset_index(drop=True)
    
    return nems_cleaned


