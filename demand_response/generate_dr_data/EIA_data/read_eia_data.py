'''
Reads EIA Form 861 Demand Response (DR) data for specified year (2015-2024)

'''
#%%
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

DATA_YEAR = 2024
REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = REPO_ROOT /'EIA_data' 
SECTORS =['Residential', 'Commercial', 'Industrial', 'Transportation']
#%%
def load_dr_year(year):
    """
    Read a single year's Demand Response workbook 
    Parameters:
    year (int): EIA 861 data year to load.

    """
    dr_file = RAW_DATA_DIR / f'Demand_Response_{year}.xlsx'
    if not dr_file.exists():
        raise FileNotFoundError(f'Demand Response file not found: {dr_file}')

    df_raw = pd.read_excel(dr_file, sheet_name='Demand Response_States', skiprows=2)

    # Column suffixes per the EIA 861 "Demand Response_States" layout:
    # base = customers enrolled, .1 = energy savings, .2 = peak potential (MW),
    # .3 = peak actual (MW), .4 = incentive costs ($k), .5 = other costs ($k)
    column_map = {'Utility Name': 'Utility Name', 'Utility Number': 'Utility Number',
                   'State': 'State','BA Code': 'BA Code'}
    sector_labels = SECTORS + ['Total']
    customer_cols = sector_labels  # no suffix
    potential_cols = [f'{s}.2' for s in sector_labels]
    actual_cols = [f'{s}.3' for s in sector_labels]
    incentive_cols = [f'{s}.4' for s in sector_labels]
    other_cost_cols = [f'{s}.5' for s in sector_labels]

    for s in sector_labels:
        column_map[s] = f'Customers_{s}'
        column_map[f'{s}.2'] = f'Potential_{s}_MW'
        column_map[f'{s}.3'] = f'Actual_{s}_MW'
        column_map[f'{s}.4'] = f'Incentives_{s}_Thousands'
        column_map[f'{s}.5'] = f'OtherCosts_{s}_Thousands'

    needed_raw_cols = ['Utility Name', 'Utility Number', 'State', 'BA Code'] + customer_cols + potential_cols + actual_cols + incentive_cols + other_cost_cols
    df = df_raw[needed_raw_cols].rename(columns=column_map)

    # Clean numeric columns: EIA uses '.' for not-applicable/blank
    numeric_cols = [c for c in df.columns if c not in ('Utility Name', 'Utility Number', 'State', 'BA Code')]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col].replace({'.': 0, ' ': 0, '': 0}), errors='coerce').fillna(0)

    df['Data Year'] = year
    return df

# %%
def aggregate_potential_by_state(df, ba_code):
    """Sum total potential MW by state for the specified BA code."""
    df_state = (df.loc[df['BA Code'] == ba_code]
            .groupby('State', as_index=False)['Potential_Total_MW']
            .sum())
    df_state['share'] = df_state['Potential_Total_MW'] / df_state['Potential_Total_MW'].sum()
    
    return df_state
