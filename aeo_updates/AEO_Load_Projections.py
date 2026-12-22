# This script creates state-level demand multiplier files for AEO scenarios.
#
# For historical years (2010-lastyear), state-level demand is derived from
# EIA retail electricity sales, behind-the-meter PV generation, and direct use
# (via EIA API).
#
# For projected years (lastyear+1 through 2050), each state's demand in lastyear is split
# into two parts that grow separately:
#   - Retail sales grow with AEO delivered electricity by census division (CSVs in the
#     outputs/ folder, in quads)
#   - On-site use (PV generation + direct use) grows with AEO generation for own use by
#     Electricity Market Module (EMM) region (Table 54, via EIA API)
# AEO delivered electricity excludes generation for own use, and generation for own use
# includes rooftop PV, so together they cover all demand without counting PV twice.

import os
import pandas as pd
from _eia_api_functions import api_key, create_EIA_url, create_SEDS_url, retrieve_EIA_data
import matplotlib.pyplot as plt

### Set up information

# lastyear is the last year that historical data are available
lastyear = 2025
AEO_year = 2026
# First year in AEO data (2025 for AEO2026), used as the base year for AEO growth
aeo_first_year = AEO_year - 1
# AEO growth is applied to lastyear and measured from aeo_first_year, so the two must be the
# same year. If lastyear is earlier, growth between them is skipped; if later, it is counted twice.
assert lastyear == aeo_first_year, (
    f'lastyear ({lastyear}) must equal the first AEO year ({aeo_first_year})')

### Helper functions

# Mapping from AEO CSV column-name format to no-spaces cendiv format
_CENDIV_NAME_MAP = {
    'East North Central': 'EastNorthCentral',
    'East South Central': 'EastSouthCentral',
    'Middle Atlantic': 'MiddleAtlantic',
    'Mountain': 'Mountain',
    'New England': 'NewEngland',
    'Pacific': 'Pacific',
    'South Atlantic': 'SouthAtlantic',
    'West North Central': 'WestNorthCentral',
    'West South Central': 'WestSouthCentral',
}


def read_aeo_electricity(csv_path):
    """Read an AEO electricity consumption CSV and return long-format
    DataFrame with columns [year, cendiv, aeo_electricity] in quads."""
    df = pd.read_csv(csv_path)
    rename_map = {}
    for col in df.columns:
        if col in ('year', 'units'):
            continue
        for long_name, short_name in _CENDIV_NAME_MAP.items():
            if long_name in col:
                rename_map[col] = short_name
                break
    df = df.rename(columns=rename_map)
    cendiv_cols = [c for c in df.columns if c in _CENDIV_NAME_MAP.values()]
    df_long = df.melt(id_vars=['year'], value_vars=cendiv_cols,
                      var_name='cendiv', value_name='aeo_electricity')
    df_long['year'] = df_long['year'].astype(int)
    df_long['aeo_electricity'] = pd.to_numeric(df_long['aeo_electricity'],
                                               errors='coerce')
    # Stop if any value is missing
    missing = df_long[df_long['aeo_electricity'].isna()]
    if not missing.empty:
        raise ValueError(f'Missing AEO electricity consumption data in {csv_path} for:\n'
                         + missing[['year', 'cendiv']].to_string(index=False))
    return df_long


### Load and process data

# Import state to census division mapping file
st_cendiv = pd.read_csv(os.path.join('inputs', 'st_cendiv.csv'))
# Rename columns to match EIA data
st_cendiv.rename(columns={'st':'stateid'}, inplace=True)

# Import county to EMM region mapping file
county_emm = pd.read_csv(os.path.join('inputs', 'county_emm.csv'), dtype={'FIPS': str})
# Add county population (copied from ReEDS, where FIPS has a 'p' prefix)
county_population = pd.read_csv(os.path.join('inputs', 'county_population.csv'))
county_population['FIPS'] = county_population['FIPS'].str[1:]
county_emm = county_emm.merge(
    county_population.rename(columns={'value': 'population'}), on='FIPS', how='left')
assert county_emm['population'].notna().all(), 'county_population.csv is missing counties'

# Scenario configuration: maps scenario names to input files
scenario_config = [
    {
        'name': 'Counterfactual Baseline',
        'elec_csv': os.path.join('outputs', f'AEO_CB2026_{AEO_year}_electricity_consumption.csv'),
        'aeo_scenario': f'cb{AEO_year}',
    },
    {
        'name': 'High Economic Growth',
        'elec_csv': os.path.join('outputs', f'AEO_HM2026_{AEO_year}_electricity_consumption.csv'),
        'aeo_scenario': f'hm{AEO_year}',
    },
    {
        'name': 'Low Economic Growth',
        'elec_csv': os.path.join('outputs', f'AEO_LM2026_{AEO_year}_electricity_consumption.csv'),
        'aeo_scenario': f'lm{AEO_year}',
    },
]

# Collect state-level retail sales data from EIA API
url_retail = create_EIA_url(api_key, 'retail-sales', ['sales'],
                            {'sectorid':['ALL']}, freq='annual', start=2010)
df_retail = retrieve_EIA_data(url_retail)
df_retail = df_retail[['year', 'stateid', 'sales']].copy()
df_retail['sales'] = pd.to_numeric(df_retail['sales'], errors='coerce')
df_retail.replace({'stateid': 'DC'}, 'MD', inplace=True)
# min_count=1 keeps a state and year with no data empty (not 0), here and for the other EIA
# data below, so that the missing-data check after the merge can catch it
df_retail = df_retail.groupby(by=['year', 'stateid']
                              ).sum(min_count=1).reset_index(drop=False)
# Drop rows with years greater than lastyear
df_retail = df_retail[df_retail['year'] <= lastyear]

# Collect state-level behind-the-meter PV generation data from SEDS via EIA API
# SOR7P = Residential PV
# SOCCP = Commercial PV
# SOICP = Industrial PV
url_seds = create_SEDS_url(api_key,
                           series_IDs=['SOR7P','SOCCP','SOICP'],
                           freq='annual', start=2009)
df_pv = retrieve_EIA_data(url_seds)
# Rename stateId to stateid to match retail sales df
df_pv.rename(columns={'stateId':'stateid'}, inplace=True)
df_pv2 = df_pv[['year', 'stateid', 'value']].copy()
df_pv2.replace({'stateid': 'DC'}, 'MD', inplace=True)
# Convert value column to numbers
df_pv2['value'] = pd.to_numeric(df_pv2['value'], errors='coerce')
df_pv3 = df_pv2.groupby(by=['year', 'stateid']
                      ).sum(min_count=1).reset_index(drop=False)
# Rename value column to generation
df_pv3.rename(columns={'value':'pvgen'}, inplace=True)

# SEDS lags the other EIA data, so estimate PV generation for years after the last SEDS year
# (through lastyear) by growing each state's last SEDS value with EIA small-scale PV generation.
# Only the growth is used because the two sources differ slightly in level (1-2% in recent years).
seds_lastyear = df_pv3['year'].max()
if seds_lastyear < lastyear:
    url_dpv = create_EIA_url(api_key, 'electric-power-operational-data', ['generation'],
                             {'fueltypeid':['DPV'], 'sectorid':['99']}, freq='annual', start=seds_lastyear)
    df_dpv = retrieve_EIA_data(url_dpv).rename(columns={'location':'stateid'})
    df_dpv.replace({'stateid': 'DC'}, 'MD', inplace=True)
    df_dpv['generation'] = pd.to_numeric(df_dpv['generation'], errors='coerce')
    dpv = df_dpv.groupby(['stateid', 'year'])['generation'].sum(min_count=1).unstack('year')
    pv_seds = df_pv3[df_pv3['year'] == seds_lastyear].set_index('stateid')['pvgen']
    for year in range(seds_lastyear + 1, lastyear + 1):
        pv_est = (pv_seds * dpv[year] / dpv[seds_lastyear]).reindex(pv_seds.index)
        df_pv3 = pd.concat([df_pv3, pv_est.rename('pvgen').reset_index().assign(year=year)],
                           ignore_index=True)

# Collect state-level direct use (electricity generated and used on site, mostly
# industrial CHP; does not include small-scale PV) from State Electricity Profiles via EIA API
url_du = create_EIA_url(api_key, 'state-electricity-profiles/source-disposition',
                        ['direct-use'], {}, freq='annual', start=2010)
df_du = retrieve_EIA_data(url_du)
df_du = df_du.rename(columns={'state':'stateid'})[['year', 'stateid', 'direct-use']].copy()
df_du.replace({'stateid': 'DC'}, 'MD', inplace=True)
# Convert MWh to million kWh to match retail sales and PV generation
df_du['directuse'] = pd.to_numeric(df_du['direct-use'], errors='coerce') / 1000
df_du = df_du.groupby(by=['year', 'stateid'])['directuse'].sum(min_count=1).reset_index(drop=False)

# Combine retail sales, behind-the-meter PV generation, and direct use
df_combined = (df_retail.merge(df_pv3, on=['year', 'stateid'], how='left')
               .merge(df_du, on=['year', 'stateid'], how='left'))
# Keep the states in st_cendiv (EIA retail sales also include AK, HI, US, and census divisions)
df_combined = df_combined[df_combined['stateid'].isin(st_cendiv['stateid'])]
# Stop if retail sales, PV generation, or direct use is missing for any state and year
missing = df_combined[df_combined.isna().any(axis=1)]
if not missing.empty:
    raise ValueError('Missing retail sales, PV generation, or direct use data for:\n'
                     + missing[['year', 'stateid']].to_string(index=False))

# Add load column (sales + pv generation + direct use)
df_combined['load'] = df_combined['sales'] + df_combined['pvgen'] + df_combined['directuse']
# On-site use (PV generation + direct use) share of each state's load in lastyear
# (on-site use is projected separately below)
df_lastyear = df_combined[df_combined['year'] == lastyear].set_index('stateid')
onsite_share = (df_lastyear['pvgen'] + df_lastyear['directuse']) / df_lastyear['load']
# Drop sales, pvgen, and directuse columns
df_combined.drop(columns=['sales', 'pvgen', 'directuse'], inplace=True)

# Build retail sales ratios from AEO electricity consumption for each scenario.
# Ratios are normalized so that aeo_first_year = 1.0 for each cendiv.
# This avoids unit-mismatch between historical EIA data (million kWh) and AEO data (quads).
# Historical years (2010-lastyear) use ratio = 1.0 so the state-level loadmult drives
# the multiplier for those years; AEO growth trajectory applies from lastyear onward.
all_cendivs = list(_CENDIV_NAME_MAP.values())
hist_years = list(range(2010, lastyear + 1))  # 2010 through lastyear inclusive
all_ratios = []

# Add historical rows with ratio = 1.0 for all scenarios
for cfg in scenario_config:
    hist_rows = pd.DataFrame([
        {'scenario': cfg['name'], 'cendiv': cd, 'year': yr, 'ratio': 1.0}
        for cd in all_cendivs
        for yr in hist_years
    ])
    all_ratios.append(hist_rows)

# Add AEO rows (aeo_first_year-2050) normalized to ratio = 1.0 in aeo_first_year
for cfg in scenario_config:
    df_future = read_aeo_electricity(cfg['elec_csv'])

    # Normalize so ratio = 1.0 in aeo_first_year for each cendiv
    base = (df_future[df_future['year'] == aeo_first_year][['cendiv', 'aeo_electricity']]
            .rename(columns={'aeo_electricity': 'demand_base'}))
    df_future = df_future.merge(base, on='cendiv')
    df_future['ratio'] = df_future['aeo_electricity'] / df_future['demand_base']
    df_future['scenario'] = cfg['name']
    all_ratios.append(df_future[['scenario', 'cendiv', 'year', 'ratio']])

demand_ratios = pd.concat(all_ratios, ignore_index=True)
# Drop duplicate lastyear rows (historical block already added lastyear = 1.0)
demand_ratios = demand_ratios.drop_duplicates(subset=['scenario', 'cendiv', 'year'], keep='last')

# Build on-site use growth ratios by state for each scenario, normalized to 1.0 in aeo_first_year.
# AEO Table 54 reports generation for own use (all technologies, including rooftop PV) by EMM
# region, for the electric power sector (elep) and the end-use sectors (enus). EMM regions do
# not follow state borders, so each region is split to counties by population and summed to states.
# EMM region codes in the Table 54 series names, in order of EMM region number (1-25)
emm_codes = ['tre', 'flrc', 'mcw', 'mcc', 'mce', 'mcs', 'npccne', 'nenycli', 'npccupny', 'pjme',
             'pjmw', 'pjmce', 'pjmd', 'serce', 'sercsoes', 'serccnt', 'swppso', 'swppc', 'swppno',
             'weccsw', 'wecccan', 'wecccas', 'wenwpp', 'weccrks', 'weccb']
own_use_series = [f'gen_fou_{sector}_NA_NA_NA_{emm}_blnkwh'
                  for sector in ['elep', 'enus'] for emm in emm_codes]
url_own_use = (f'https://api.eia.gov/v2/aeo/{AEO_year}/data?api_key={api_key}&data[]=value'
               + ''.join(f'&facets[seriesId][]={s}' for s in own_use_series)
               + ''.join(f"&facets[scenario][]={cfg['aeo_scenario']}" for cfg in scenario_config))
df_own_use = retrieve_EIA_data(url_own_use)
df_own_use['value'] = pd.to_numeric(df_own_use['value'])
# regionId is '5-{EMM region number}'
df_own_use['emm'] = df_own_use['regionId'].str.split('-').str[1].astype(int)
df_own_use = df_own_use.groupby(['scenario', 'year', 'emm'])['value'].sum().reset_index()
# Fraction of each EMM region's population in each state
county_emm['frac'] = county_emm['population'] / county_emm.groupby('emm')['population'].transform('sum')
emm_st = county_emm.groupby(['emm', 'st'])['frac'].sum().reset_index()
onsite_ratios = df_own_use.merge(emm_st, on='emm')
onsite_ratios['value'] *= onsite_ratios['frac']
onsite_ratios = onsite_ratios.groupby(['scenario', 'st', 'year'])['value'].sum()
onsite_ratios = (onsite_ratios.div(onsite_ratios.xs(aeo_first_year, level='year'))
                 .rename('onsite_ratio').reset_index().rename(columns={'st':'stateid'}))
onsite_ratios['scenario'] = onsite_ratios['scenario'].map(
    {cfg['aeo_scenario']: cfg['name'] for cfg in scenario_config})

# Normalize load by 2010 load
df_load_2010 = df_combined[df_combined['year'] == 2010][['stateid', 'load']].rename(columns={'load':'load_2010'})
df_load = df_combined.merge(df_load_2010, on='stateid', how='left')
df_load['loadmult'] = df_load['load'] / df_load['load_2010']
df_load.drop(columns=['load_2010','load'], inplace=True)

# Fill in future years using a value of 1.0 for loadmult
future_years = pd.DataFrame({
    'year': range(lastyear + 1, 2051)
}).assign(key=1)

unique_states = df_load[['stateid']].drop_duplicates().assign(key=1)

df_future_yrs = pd.merge(future_years, unique_states, on='key').drop(columns=['key'])

# Fill loadmult with the value from lastyear
lastyear_loadmult = df_load[df_load['year'] == lastyear][['stateid', 'loadmult']]
df_future_yrs = df_future_yrs.merge(lastyear_loadmult, on='stateid', how='left')

df_load2 = pd.concat([df_load, df_future_yrs], ignore_index=True)

# Map states to census divisions
df_load3 = df_load2.merge(st_cendiv, on='stateid', how='left').dropna()

# Remove spaces from cendiv names and make lower case for merging
df_load3['cendiv'] = df_load3['cendiv'].str.strip().str.replace(' ', '').str.lower()
demand_ratios['cendiv'] = demand_ratios['cendiv'].str.lower()

# Merge with demand ratios
df_loadtot = df_load3.merge(demand_ratios, on=['year', 'cendiv'], how='left')

# Check stateid = "ND" for verification
df_check = df_loadtot[df_loadtot['stateid'] == 'ND'].copy()

# Add on-site use share and growth ratios (ratio = 1.0 for historical years)
df_loadtot = df_loadtot.merge(onsite_ratios, on=['scenario', 'stateid', 'year'], how='left')
df_loadtot.loc[df_loadtot['year'] < aeo_first_year, 'onsite_ratio'] = 1.0
df_loadtot['onsite_share'] = df_loadtot['stateid'].map(onsite_share)

# Combine loadmult and ratios to get final ratio. Retail sales follow the census division
# AEO ratio; on-site use follows the state on-site use ratio.
df_loadtot['multiplier'] = df_loadtot['loadmult'] * (
    (1 - df_loadtot['onsite_share']) * df_loadtot['ratio']
    + df_loadtot['onsite_share'] * df_loadtot['onsite_ratio'])
df_loadtot.drop(columns=['loadmult','ratio','cendiv'], inplace=True)
# Rename stateid to r
df_loadtot.rename(columns={'stateid':'r'}, inplace=True)
# Reorder columns
df_loadtot = df_loadtot[['r', 'year', 'scenario', 'multiplier']].copy()


# Split out into different scenarios
df_low = df_loadtot[df_loadtot['scenario']=='Low Economic Growth'].copy()
df_baseline = df_loadtot[df_loadtot['scenario']=='Counterfactual Baseline'].copy()
df_high = df_loadtot[df_loadtot['scenario']=='High Economic Growth'].copy()

# Drop scenario column
df_low.drop(columns=['scenario'], inplace=True)
df_baseline.drop(columns=['scenario'], inplace=True)
df_high.drop(columns=['scenario'], inplace=True)

# Plot the multipliers by r for each scenario (optional)
for scenario, df in zip(['Low', 'Baseline', 'High'], [df_low, df_baseline, df_high]):
    plt.figure(figsize=(10,6))
    for r in df['r'].unique():
        df_r = df[df['r'] == r]
        plt.plot(df_r['year'], df_r['multiplier'], label=r)
    plt.title(f'Demand Multipliers by Region - {scenario} Scenario')
    plt.xlabel('Year')
    plt.ylabel('Demand Multiplier')
    plt.legend(title='Region', bbox_to_anchor=(1.05, 1), loc='upper left')
    plt.grid()
    plt.tight_layout()
    plt.show()

# Save to csv files

# Create Outputs directory if it doesn't exist
Output_folder = 'Outputs'
if not os.path.exists(Output_folder):
    os.makedirs(Output_folder)

df_low.to_csv(os.path.join(Output_folder, 'demand_AEO_{}_low.csv'.format(AEO_year)), index=False)
df_baseline.to_csv(os.path.join(Output_folder, 'demand_AEO_{}_baseline.csv'.format(AEO_year)), index=False)
df_high.to_csv(os.path.join(Output_folder, 'demand_AEO_{}_high.csv'.format(AEO_year)), index=False)
