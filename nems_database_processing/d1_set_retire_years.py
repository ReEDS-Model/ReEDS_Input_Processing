"""
Updated August 19 2026

This sub-script:
    1. Assigns retire years to units without retire years from AEO-NEMS and EIA860M using maxage.csv
       (operating units near or past the end of their lifetime are handled in spread_retire_years)
    2. Updates retire years for coal plants, using the coal retirement file and the
       coal unit updates file (which also lists coal units that convert to gas)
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

def get_lifetime(tech,lifetimes):
    """
    Return the lifetime (years) of a tech: use the exact name if there is one,
    otherwise use the first name in maxage.csv that contains it (e.g. 'upv' -> 'upv_1*upv_10')
    """
    match = lifetimes.loc[lifetimes['tech']==tech,'lifetime']
    if match.empty:
        match = lifetimes.loc[lifetimes['tech'].str.contains(tech,regex=False),'lifetime']
    if match.empty:
        raise ValueError(f"No lifetime found for tech '{tech}'. Add it to maxage.csv in ReEDS "
                         "or to set_retire_years().")
    return match.iloc[0]

def spread_retire_years(units,current_year,wait_years,spread_years):
    """
    Set retire years for operating units that have no announced retire year.

    units needs the columns tech, life_end (start year + lifetime), and TC_SUM (summer MW).
    For each tech, units whose lifetime ends by the last year of the spread are:
        1. Lined up from earliest to latest life_end.
        2. Placed in line by capacity. Units with the same life_end share one place:
           the middle of their combined capacity.
        3. Given a retire year from that place. No unit retires for wait_years, and
           then the line is spread over spread_years.
    No unit retires before its life_end. Units with a later life_end just use life_end.

    Example with current_year=2026, wait_years=8, spread_years=10: the line covers
    2034-2043. A group in the middle of its line (50%) retires in 2039.

    Returns a Series of retire years with the same index as units.
    """
    if wait_years < 0 or spread_years < 1:
        raise ValueError('wait_years must be at least 0 and spread_years must be at least 1')
    first_year = current_year + wait_years
    last_year = first_year + spread_years - 1

    retire_year = units['life_end'].astype(int)
    in_line = units.loc[units['life_end'] <= last_year]
    for tech, group in in_line.groupby('tech'):
        cap = group.assign(TC_SUM=group['TC_SUM'].fillna(0).clip(lower=0))
        cap = cap.groupby('life_end')['TC_SUM'].sum().sort_index().astype(float)
        # If no unit has any capacity, give each life_end the same weight
        if cap.sum() == 0:
            cap[:] = 1
        place = (cap.cumsum() - cap/2) / cap.sum()
        # Round to avoid floating point errors at the edges of each year
        spread_year = first_year + np.floor((place*spread_years).round(6))
        spread_year = spread_year.clip(upper=last_year)
        retire_year.loc[group.index] = np.maximum(
            group['life_end'], group['life_end'].map(spread_year)).astype(int)

    # Checks: no early retirements, no retirements during the wait, the same tech and life_end
    # always give the same retire year, and older units never retire after newer ones
    check = units[['tech','life_end']].assign(retire_year=retire_year)
    by_life_end = check.groupby(['tech','life_end'])['retire_year']
    if (check['retire_year'] < check['life_end']).any():
        raise ValueError('Units retire before the end of their lifetime')
    if (check['retire_year'] < first_year).any():
        raise ValueError(f'Units without announced retire years retire before {first_year}')
    if (by_life_end.nunique() > 1).any():
        raise ValueError('Units with the same tech and lifetime have different retire years')
    if (by_life_end.first().groupby('tech').diff() < 0).any():
        raise ValueError('Older units retire after newer units of the same tech')

    return retire_year

def find_coal_units(nems,coal_updates):
    """
    Return coal_updates with the index of the matching running coal unit in nems (column idx).
    Units that exist but are no longer running on coal are skipped, since EIA860M or
    AEO-NEMS already show the change. Units that do not exist raise an error.
    """
    running_coal = nems['tech'].str.contains('coal',na=False) & nems['status'].isin(OPERATING_STATUS)
    found = []
    for _, row in coal_updates.iterrows():
        unit = (nems['T_PID']==row['T_PID']) & (nems['T_UID']==row['T_UID'])
        match = nems.index[unit & running_coal]
        name = f"{row['T_PNM']} unit {row['T_UID']} (T_PID {row['T_PID']})"
        if not unit.any():
            raise ValueError(f'{name} in the coal unit updates file is not in the database')
        if len(match) > 1:
            raise ValueError(f'{name} in the coal unit updates file matches several running coal units')
        if len(match) == 0:
            print(f'{name} is not running on coal in the data, so its coal unit update is skipped. '
                  'Consider removing it from the coal unit updates file.')
            continue
        found.append({**row.to_dict(),'idx':match[0]})
    return pd.DataFrame(found,columns=list(coal_updates.columns)+['idx'])

def set_retire_years(nems,reeds_path,coal_plant_retirement,current_year,
                     retire_wait_years,retire_spread_years,coal_unit_updates):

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

    ### Update retirement dates of coal plants 
    coal_retirement_upd = pd.read_csv(os.path.join('inputs','coal_retirements',coal_plant_retirement))
    coal_retirement_upd = coal_retirement_upd.rename(columns={'Plant Name':'T_PNM', 'Generator ID':'T_UID', 'Plant Code':'T_PID'})
    coal_retirement_upd = coal_retirement_upd[['T_PNM', 'T_UID', 'T_PID', 'Retirement Year']]

    # Units with more recent information than the coal retirement file. These ignore the
    # coal retirement file, and some of them convert from coal to gas.
    coal_updates = pd.read_csv(os.path.join('inputs','coal_retirements',coal_unit_updates),
                               dtype={'T_UID':str})
    if coal_updates.duplicated(['T_PID','T_UID']).any():
        raise ValueError('The coal unit updates file lists a unit more than once')
    one_year_missing = coal_updates['coal_retire_year'].notna() != coal_updates['gas_start_year'].notna()
    if one_year_missing.any() or (coal_updates['gas_start_year'] < coal_updates['coal_retire_year']).any():
        raise ValueError('In the coal unit updates file, coal_retire_year and gas_start_year must both be '
                         'given (or both blank), and gas cannot start before coal retires')

    nems['T_PNM'] = nems['T_PNM'].apply(lambda x: x.rstrip())
    nems = nems.merge(coal_retirement_upd, on=['T_PNM', 'T_UID', 'T_PID'], how='left')

    # Only replace the retire year if the coal file has one. Otherwise, keep the
    # year from AEO-NEMS or EIA860M (so units that already retired stay retired).
    updated = nems['tech'].str.contains('coal', na=False) & nems['Retirement Year'].notna()
    coal_updates = find_coal_units(nems,coal_updates)
    updated.loc[coal_updates['idx']] = False
    nems.loc[updated,'T_RYR'] = nems.loc[updated,'Retirement Year']

    # Units that convert to gas retire as coal units in coal_retire_year. The conversion
    # replaces any repower year from EIA860M. The gas units are added below.
    conversions = coal_updates.loc[coal_updates['gas_start_year'].notna()].set_index('idx')
    nems.loc[conversions.index,'T_RYR'] = conversions['coal_retire_year']
    nems.loc[conversions.index,'T_RPYR'] = np.nan

    nems = nems.drop(['Retirement Year'], axis=1)
    
    nems['T_RYR'].fillna(9999,inplace=True)
    nems['T_RYR'] = nems['T_RYR'].replace(' ',9999)
    nems['T_RYR'] = nems['T_RYR'].replace('',9999)
    nems['T_RYR'] = pd.to_numeric(nems['T_RYR']).astype(int)
    no_retires = nems['T_RYR'] == 9999
    nems.loc[no_retires,'RetireYearGiven'] = False
    nems.loc[~no_retires,'RetireYearGiven'] = True

    # Update retire year for units based on max age
    lifetimes = pd.read_csv(os.path.join(reeds_path,'inputs','plant_characteristics','maxage.csv'),
                            header=None, names=['tech','lifetime'])
    lifetimes['tech'] = lifetimes['tech'].str.lower()

    # Assign lifetime for lfill-gas and pumped-hydro = 100 years,
    # assign lifetime for csp-ns = that of upv,
    # and assign lifetime for pvb = that of pv
    lifetime_lfill = lifetimes.loc[lifetimes['tech']=='biopower'].copy()
    lifetime_lfill['tech'] = 'lfill-gas'
    lifetime_psh = lifetimes.loc[lifetimes['tech']=='hydro'].copy()
    lifetime_psh['tech'] = 'pumped-hydro'
    lifetime_csp = lifetimes.loc[lifetimes['tech'].str.contains('upv')].copy()
    lifetime_csp['tech'] = 'csp-ns'
    lifetime_pvb_bat = lifetimes.loc[lifetimes['tech'].str.contains('upv')].copy()
    lifetime_pvb_bat['tech'] = 'pvb_battery'
    lifetime_pvb_pv = lifetimes.loc[lifetimes['tech'].str.contains('upv')].copy()
    lifetime_pvb_pv['tech'] = 'pvb_pv'
    lifetimes = pd.concat([lifetimes,lifetime_lfill, lifetime_psh, 
                           lifetime_csp, lifetime_pvb_bat, lifetime_pvb_pv], ignore_index=True)
    lifetimes.loc[lifetimes['tech'].isin(['lfill-gas','pumped-hydro']),'lifetime'] = 100
    lifetimes.loc[lifetimes['tech']=='geothermal','tech'] = 'geohydro_allkm'
    
    tech_lifetimes = {tech: get_lifetime(tech.lower(),lifetimes) for tech in nems['tech'].unique()}
    nems['lifetime'] = nems['tech'].map(tech_lifetimes)

    # Lifetimes start from the start year, or from the refurbishment year
    # if an operating unit was refurbished after it started
    operating = nems['status'].isin(OPERATING_STATUS)
    refurbished = operating & (nems['TRFURB'] > nems['T_SYR'])
    nems['life_end'] = nems['T_SYR'].where(~refurbished,nems['TRFURB']) + nems['lifetime']

    # Assign retire year to units that do not have a given retire year from AEO-NEMS,
    # EIA860M, or the coal retirement file
    retire_given = nems['RetireYearGiven'].astype(bool)
    nems.loc[~retire_given,'T_RYR'] = nems.loc[~retire_given,'life_end'].astype(int)
    spread = operating & ~retire_given
    nems.loc[spread,'T_RYR'] = spread_retire_years(
        nems.loc[spread],current_year,retire_wait_years,retire_spread_years)

    # Save the units with adjusted retire years for debugging
    adjusted = nems.loc[spread & (nems['T_RYR'] != nems['life_end'])]
    adjusted[['T_PID','T_UID','T_PNM','tech','status','TC_SUM','T_SYR','TRFURB',
              'lifetime','life_end','T_RYR']].to_csv(
        os.path.join('outputs','debug','debug_spread_retire_years.csv'),index=False)
    print(f'{len(adjusted)} operating units ({adjusted["TC_SUM"].sum()/1000:.1f} GW) without announced '
          'retire years retire later than their lifetime')

    for i in range(0,len(nems),1):
        lifetime = nems.loc[i,'lifetime']

        ## Reset start year based on repower year
        if (pd.notna(nems.at[i,'T_RPYR'])) and (nems.loc[i,'T_RPYR'] > nems.loc[i,'T_RYR']):
            # If repower year is immediately after retire year, keep start year 
            # and update retire year as repower year + lifetime
            # (in this case the unit is not considered a new unit)
            if nems.loc[i,'T_RYR'] + 1 == nems.loc[i,'T_RPYR']:
                nems.loc[i, 'T_RYR'] = nems.loc[i,'T_RPYR'] + lifetime
            # If repower year is not immediately after retire year, the unit is retired 
            # and then restart, so update start year as repower year and update retire year
            # (in this case the unit is considered a new unit with online year = repower year)
            else:
                nems.loc[i,'T_SYR'] = nems.loc[i,'T_RPYR']
                nems.loc[i,'T_RYR'] = nems.loc[i,'T_SYR'] + lifetime
        
    nems = nems.drop(columns=['lifetime','life_end'])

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
    
    ### Convert coal units to gas steam units, using the coal unit updates file:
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
    # If no gas retire year is given, use the gas start year + lifetime
    df_temp['T_RYR'] = conversions['gas_retire_year'].fillna(
        conversions['gas_start_year'] + get_lifetime('o-g-s',lifetimes)).astype(int)
    df_temp['TRFURB'] = df_temp['T_SYR']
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

    ### Three Mile Island Nuclear: Restart in 2027:
    # Three Mile Island is no longer in the AEO database and is not yet in the EIA860M database
    # So use Duane Arnold Nuclear as base then fill in old Three Mile Island Data from AEO 2026 with updated retire year
    df_temp = nems_cleaned[(nems_cleaned['T_PNM'].str.contains('Duane Arnold')) &
                           (nems_cleaned['T_PID']==1060) &
                           (nems_cleaned['T_UID'].str.contains('1')) &
                           (nems_cleaned['EFDcd']=='CNU') &
                           (nems_cleaned['status']=='(R) Retired')].copy()
    df_temp['tech'] = 'nuclear'
    df_temp['T_SYR'] = 2027
    df_temp['T_PNM'] = 'Three Mile Island'
    df_temp[['TC_SUM','TC_WIN','TC_NP']] = [802.8,829,980.8]
    df_temp[['T_PID','T_CID','T_UID']] = [8011,'55951','1']
    df_temp[['FIPS','T_PCA','T_IGRP','T_GRP','T_GRP2']] = ['p42043','PJM',5266,5266,1]
    df_temp[['TRFURB','T_SMO','T_RMO']] = [1974,2019,9]
    df_temp[['T_LONG','T_LAT']] = [-76.723,40.152]
    df_temp[['T_VOM','T_FOM','T_CAPAD']] = [0.077,124.414,17.962]
    df_temp[['T_RYR','status']] = [2107,'(P) Planned']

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


