"""
Script to generate DR shed profiles and supply curve data.

This script creates:
1. Hourly shed profile (h5) - Load reduction patterns by hour/region
2. Supply curve capacity (csv) - Available DR capacity by region
3. Supply curve capacity scalar (csv) - Growth trajectories by year/region
4. Supply curve cost (csv) - Cost by region
5. Supply curve cost scalar (csv) - Cost growth trajectories by year/region
6. FOM costs (csv) - Fixed operating and maintenance costs by year/region
7. VOM costs (csv) - Variable operating and maintenance costs by year/region
"""

import sys
import os
import pandas as pd
import numpy as np

# Allow imports from generate_dr_data when this script is run directly.
_pkg_parent = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if _pkg_parent not in sys.path:
    sys.path.insert(0, _pkg_parent)

from generate_dr_data.io import write_profile_to_h5
from generate_dr_data.EIA_data.read_eia_data import load_dr_year, aggregate_potential_by_state


def get_regions_from_hierarchy(hierarchy_path, filter_col=None, filter_val=None):
    """Read regions from hierarchy.csv.

    Parameters
    ----------
    hierarchy_path : str or None
        Path to hierarchy.csv file
    filter_col : str, optional
        Column to filter on (e.g., 'transreg' for MISO)
    filter_val : str, optional
        Value to filter column by

    Returns
    -------
    list
        List of unique state identifiers from 'st' column
    """
    if not hierarchy_path or not os.path.exists(hierarchy_path):
        return []

    df = pd.read_csv(hierarchy_path)

    if filter_col and filter_val:
        df = df[df[filter_col] == filter_val]

    if 'st' in df.columns:
        return sorted(df['st'].unique().tolist())

    return []


def parse_region_filter(region_spec):
    """Parse region specification like 'transreg/MISO'.

    Parameters
    ----------
    region_spec : str
        Region filter specification (e.g., 'transreg/MISO' or 'CA,TX,NY')

    Returns
    -------
    tuple
        (filter_col, filter_val) or (None, None) if list provided
    """
    if '/' in region_spec:
        filter_col, filter_val = region_spec.split('/')
        return filter_col, filter_val
    return None, None


def create_hourly_profile(regions, weather_years, model_years, shed_class=1):
    """Create hourly shed profile DataFrame.

    Parameters
    ----------
    regions : list
        List of region codes
    weather_years : list
        Years to use for weather data
    model_years : list
        Years for the model period
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        DataFrame with datetime index and columns for each region/class
    """
    if not regions:
        print("Warning: No regions provided to create hourly profile")
        return pd.DataFrame()

    all_data = []

    for model_year in model_years:
        for weather_year in weather_years:
            # Create hourly timestamps for the year
            dates = pd.date_range(
                start=f'{weather_year}-01-01',
                end=f'{weather_year}-12-31 23:00:00',
                freq='h',
                tz=None
            )

            profile_data = pd.DataFrame({'datetime': dates})
            profile_data['year'] = model_year

            # Create columns for each region
            for region in regions:
                col_name = f'dr_shed_{shed_class}|{region}'
                # For now, use uniform value across all hours
                # This can be modified to use actual shed patterns
                # Round to 3 decimals
                profile_data[col_name] = np.round(1.0, 3)

            profile_data = profile_data.set_index('datetime')
            all_data.append(profile_data)

    if not all_data:
        print("Warning: No data generated for hourly profile")
        return pd.DataFrame()

    # Concatenate all data
    df_combined = pd.concat(all_data)
    df_combined = df_combined.astype(np.float32)
    # Round all numeric columns to 3 decimals
    numeric_cols = df_combined.select_dtypes(include=[np.number]).columns
    df_combined[numeric_cols] = df_combined[numeric_cols].round(3)

    return df_combined


def create_supply_curve_capacity(regions, eia_data_year, agg_region, shed_class=1):
    """Create supply curve capacity from EIA data.

    Parameters
    ----------
    regions : list
        List of region codes
    eia_data_year : int
        Year of EIA data to use
    agg_region : str
        BA Code to aggregate by (e.g., 'MISO')
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        Supply curve capacity with tech and region columns
    """
    if not regions:
        print("Warning: No regions provided to create supply curve capacity")
        return pd.DataFrame()

    try:
        print(f"  Loading EIA {eia_data_year} data...")
        # Load EIA data
        df_eia = load_dr_year(eia_data_year)
        print(f"  Aggregating by BA Code: {agg_region}...")

        # Aggregate by region
        df_state = aggregate_potential_by_state(df_eia, agg_region)
        print(f"  Found {len(df_state)} states in {agg_region}")

        # Filter to regions of interest
        df_state = df_state[df_state['State'].isin(regions)]
        print(f"  Filtered to {len(df_state)} requested regions")

        if df_state.empty:
            print(f"  Warning: No matching states found in EIA data for regions: {regions}")
            print(f"  Available states in {agg_region}: {df_state['State'].unique().tolist()}")

        # Create supply curve
        df_cap = pd.DataFrame({'tech': [f'dr_shed_{shed_class}'] * 1})

        reported_dr_path = os.path.abspath(os.path.join(
            os.path.dirname(__file__), '..', 'regional_reported_dr', 'installed_dr.csv'
        ))
        dr_reported_cap = pd.read_csv(reported_dr_path)
        dr_reported_cap = dr_reported_cap[dr_reported_cap['region']==agg_region]['Summer MW'].values[0]
        
        for _, row in df_state.iterrows():
            state = row['State']
            mw = np.round(row['share']*dr_reported_cap, 3)
            df_cap[state] = mw

        return df_cap

    except Exception as e:
        print(f"Warning: Could not load EIA data: {e}")
        print("Creating default supply curve with uniform capacity...")

        # Default capacity (MW per region)
        default_capacity = np.round(1000.0, 3)

        df_cap = pd.DataFrame({
            'tech': [f'dr_shed_{shed_class}'],
        })

        for region in regions:
            df_cap[region] = default_capacity

        return df_cap


def create_supply_curve_scalar(regions, dr_growth=0.05, start_year=2025, end_year=2050,
                               shed_class=1):
    """Create supply curve capacity scalar with growth trajectory.

    Parameters
    ----------
    regions : list
        List of region codes
    dr_growth : float
        Annual growth rate (e.g., 0.05 for 5%)
    start_year : int
        First year for scalars
    end_year : int
        Last year for scalars
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        Supply curve scalar with tech, r, and year columns
    """
    years = list(range(start_year, end_year + 1))

    # Create data
    data = []
    for region in regions:
        row = {'tech': f'dr_shed_{shed_class}', 'r': region}

        # Add year columns
        for i, year in enumerate(years):
            if year < start_year:
                # Pre-start-year values are 1.0
                row[year] = np.round(1.0, 3)
            elif year == start_year:
                # Start year is 1.0
                row[year] = np.round(1.0, 3)
            else:
                # Apply linear growth: value = 1 + growth * (years_since_start)
                years_since_start = year - start_year
                value = 1.0 + (dr_growth * years_since_start)
                row[year] = np.round(value, 3)

        data.append(row)

    df_scalar = pd.DataFrame(data)
    return df_scalar


def create_supply_curve_cost(regions, dr_capcost, shed_class=1):
    """Create supply curve cost from DR_CAPCOST.

    Parameters
    ----------
    regions : list
        List of region codes
    dr_capcost : float
        Cost per MW
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        Supply curve cost with tech and region columns
    """
    df_cost = pd.DataFrame({'tech': [f'dr_shed_{shed_class}']})

    for region in regions:
        df_cost[region] = np.round(dr_capcost, 3)

    return df_cost


def create_supply_curve_cost_scalar(regions, dr_capcost_growth=0.01, start_year=2025,
                                    end_year=2050, shed_class=1):
    """Create supply curve cost scalar with decline trajectory.

    Parameters
    ----------
    regions : list
        List of region codes
    dr_capcost_growth : float
        Annual decline rate (e.g., 0.01 for 1% decline)
    start_year : int
        First year for scalars
    end_year : int
        Last year for scalars
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        Supply curve cost scalar with tech, r, and year columns
    """
    years = list(range(start_year, end_year + 1))

    # Create data
    data = []
    for region in regions:
        row = {'tech': f'dr_shed_{shed_class}', 'r': region}

        # Add year columns
        for year in years:
            if year == start_year:
                # Start year is 1.0
                row[year] = np.round(1.0, 3)
            else:
                # Apply linear decline: value = 1 - decline * (years_since_start)
                years_since_start = year - start_year
                value = 1.0 - (dr_capcost_growth * years_since_start)
                row[year] = np.round(value, 3)

        data.append(row)

    df_cost_scalar = pd.DataFrame(data)
    return df_cost_scalar


def create_fom_costs(regions, dr_fom, start_year=2025, end_year=2050, shed_class=1):
    """Create FOM costs by year and region.

    Parameters
    ----------
    regions : list
        List of region codes
    dr_fom : float
        Fixed operating and maintenance cost per MW-year
    start_year : int
        First year for costs
    end_year : int
        Last year for costs
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        FOM costs with tech, r, and year columns
    """
    years = list(range(start_year, end_year + 1))

    # Create data
    data = []
    for region in regions:
        row = {'tech': f'dr_shed_{shed_class}', 'r': region}

        # Add year columns with constant FOM cost
        for year in years:
            row[year] = np.round(dr_fom, 3)

        data.append(row)

    df_fom = pd.DataFrame(data)
    return df_fom


def create_vom_costs(regions, dr_vom, start_year=2025, end_year=2050, shed_class=1):
    """Create VOM costs by year and region.

    Parameters
    ----------
    regions : list
        List of region codes
    dr_vom : float
        Variable operating and maintenance cost per MWh
    start_year : int
        First year for costs
    end_year : int
        Last year for costs
    shed_class : int
        DR shed class number

    Returns
    -------
    pd.DataFrame
        VOM costs with tech, r, and year columns
    """
    years = list(range(start_year, end_year + 1))

    # Create data
    data = []
    for region in regions:
        row = {'tech': f'dr_shed_{shed_class}', 'r': region}

        # Add year columns with constant VOM cost
        for year in years:
            row[year] = np.round(dr_vom, 3)

        data.append(row)

    df_vom = pd.DataFrame(data)
    return df_vom


def main(
    weather_years=None,
    model_years=None,
    shed_hours='00:00-23:00',
    shed_class=1,
    regions=None,
    filename='ex_dr',
    hierarchy_path=None,
    output_base_path=None,
    disagg='eia',
    eia_data_year=2024,
    agg_region='MISO',
    dr_growth=0.05,
    dr_capcost=1000.0,
    dr_capcost_growth=0.01,
    dr_fom=0.1,
    dr_vom=0.1,
):
    """Generate DR shed profiles and supply curves.

    Parameters
    ----------
    weather_years : list, optional
        List of weather years. Defaults to 2007-2013, 2015-2023.
    model_years : list, optional
        List of model years. Defaults to 2026-2050.
    shed_hours : str
        Shed hours in HH:MM-HH:MM format. Default '00:00-23:00'.
    shed_class : int
        DR shed class number. Default 1.
    regions : list or str, optional
        List of region codes or filter spec (e.g., 'transreg/MISO')
    filename : str
        Output filename prefix. Default 'ex_dr'.
    hierarchy_path : str, optional
        Path to hierarchy.csv file.
    output_base_path : str, optional
        Base output path.
    disagg : str
        Disaggregation method. Default 'eia'.
    eia_data_year : int
        Year of EIA data. Default 2024.
    agg_region : str
        BA Code for aggregation. Default 'MISO'.
    dr_growth : float
        Annual growth rate. Default 0.05.
    dr_capcost : float
        Cost per MW. Default 1000.0.
    dr_capcost_growth : float
        Annual decline rate for cost. Default 0.01.
    dr_fom : float
        Fixed operating and maintenance cost per MW-year. Default 0.1.
    dr_vom : float
        Variable operating and maintenance cost per MWh. Default 0.1.
    """
    # Set defaults
    if weather_years is None:
        weather_years = list(range(2007, 2014)) + list(range(2015, 2024))

    if model_years is None:
        model_years = list(range(2026, 2051))

    if hierarchy_path is None:
        # Search from current directory and script directory
        script_dir = os.path.dirname(os.path.abspath(__file__))
        repo_root = os.path.abspath(os.path.join(script_dir, '..', '..', '..'))

        possible_paths = [
            'zones/z90_20260216/hierarchy.csv',
            'inputs/hierarchy.csv',
            os.path.join(repo_root, 'zones', 'z90_20260216', 'hierarchy.csv'),
            os.path.join(repo_root, 'inputs', 'hierarchy.csv'),
        ]

        for path in possible_paths:
            if os.path.exists(path):
                hierarchy_path = path
                print(f"  Found hierarchy file: {path}")
                break

        if not hierarchy_path:
            print(f"  Warning: Could not find hierarchy.csv in common locations")
            print(f"  Searched: {possible_paths}")

    # Handle region specification
    if regions is None:
        regions = get_regions_from_hierarchy(hierarchy_path)
        if not regions:
            print(f"Warning: No regions found in {hierarchy_path}")
    elif isinstance(regions, str):
        # Check if it's a filter spec
        filter_col, filter_val = parse_region_filter(regions)
        if filter_col:
            print(f"  Filtering hierarchy by {filter_col}={filter_val}...")
            regions = get_regions_from_hierarchy(hierarchy_path, filter_col, filter_val)
            if not regions:
                print(f"  Warning: No regions found with {filter_col}={filter_val}")
        else:
            # It's a comma-separated list
            regions = [r.strip() for r in regions.split(',')]

    if not regions:
        print("Error: No regions specified. Please provide regions or ensure hierarchy.csv exists.")
        regions = []

    if output_base_path is None:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        output_base_path = os.path.join(script_dir, 'reeds_dr_data', filename)

    print("Generating DR Shed profiles and supply curves:")
    print(f"  Weather years: {weather_years}")
    print(f"  Model years: {model_years}")
    print(f"  Shed class: {shed_class}")
    print(f"  Regions: {len(regions)} regions")
    print(f"  Output filename prefix: {filename}")

    # Create hourly profile
    print("\nGenerating hourly profile...")
    df_hourly = create_hourly_profile(regions, weather_years, model_years, shed_class)
    hourly_filename = f'dr_shed_hourly_{filename}'
    print(f"  Writing {hourly_filename}.h5...")
    write_profile_to_h5(df_hourly, hourly_filename, output_base_path)

    # Create supply curve capacity
    print("\nGenerating supply curve capacity...")
    df_cap = create_supply_curve_capacity(regions, eia_data_year, agg_region, shed_class)
    cap_filename = f'dr_shed_cap_{filename}.csv'
    cap_filepath = os.path.join(output_base_path, cap_filename)
    os.makedirs(output_base_path, exist_ok=True)
    # Format numeric columns to 3 decimals when writing CSV
    df_cap.to_csv(cap_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {cap_filename}")

    # Create supply curve scalar
    print("\nGenerating supply curve scalar...")
    df_scalar = create_supply_curve_scalar(regions, dr_growth, 2025, 2050, shed_class)
    scalar_filename = f'dr_shed_cap_scalar_{filename}.csv'
    scalar_filepath = os.path.join(output_base_path, scalar_filename)
    # Format numeric columns to 3 decimals when writing CSV
    df_scalar.to_csv(scalar_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {scalar_filename}")

    # Create supply curve cost
    print("\nGenerating supply curve cost...")
    df_cost = create_supply_curve_cost(regions, dr_capcost, shed_class)
    cost_filename = f'dr_shed_cost_{filename}.csv'
    cost_filepath = os.path.join(output_base_path, cost_filename)
    df_cost.to_csv(cost_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {cost_filename}")

    # Create supply curve cost scalar
    print("\nGenerating supply curve cost scalar...")
    df_cost_scalar = create_supply_curve_cost_scalar(regions, dr_capcost_growth, 2025, 2050, shed_class)
    cost_scalar_filename = f'dr_shed_capcost_scalars_{filename}.csv'
    cost_scalar_filepath = os.path.join(output_base_path, cost_scalar_filename)
    df_cost_scalar.to_csv(cost_scalar_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {cost_scalar_filename}")

    # Create FOM costs
    print("\nGenerating FOM costs...")
    df_fom = create_fom_costs(regions, dr_fom, 2025, 2050, shed_class)
    fom_filename = f'dr_shed_fom_{filename}.csv'
    fom_filepath = os.path.join(output_base_path, fom_filename)
    df_fom.to_csv(fom_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {fom_filename}")

    # Create VOM costs
    print("\nGenerating VOM costs...")
    df_vom = create_vom_costs(regions, dr_vom, 2025, 2050, shed_class)
    vom_filename = f'dr_shed_vom_{filename}.csv'
    vom_filepath = os.path.join(output_base_path, vom_filename)
    df_vom.to_csv(vom_filepath, index=False, float_format=lambda x: f'{x:.3f}')
    print(f"  Wrote {vom_filename}")

    print(f"\nSuccess! Files written to {output_base_path}/")
    print(f"  - {hourly_filename}.h5")
    print(f"  - {cap_filename}")
    print(f"  - {scalar_filename}")
    print(f"  - {cost_filename}")
    print(f"  - {cost_scalar_filename}")
    print(f"  - {fom_filename}")
    print(f"  - {vom_filename}")

    return {
        'hourly_profile': df_hourly,
        'capacity': df_cap,
        'scalar': df_scalar,
        'cost': df_cost,
        'cost_scalar': df_cost_scalar,
        'fom': df_fom,
        'vom': df_vom,
        'output_path': output_base_path,
    }


if __name__ == '__main__':
    main()
