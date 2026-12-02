"""
Script to generate DR shape profiles (increase and decrease) as h5 files.

This script creates hourly demand response shape profiles that represent
the hourly shape of load increase/decrease during defer and payback periods.

Profiles are generated for configurable weather years and regions.
"""
#%%
import pandas as pd
import numpy as np
import os
import sys

# Allow imports from generate_dr_data when this script is run directly.
_package_parent = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if _package_parent not in sys.path:
    sys.path.insert(0, _package_parent)
from generate_dr_data.io import write_profile_to_h5, read_hierarchy  # noqa: E402

#%%

def create_shape_profile(regions, weather_years, model_years, 
                         defer_hours, payback_hours, profile_type='increase',
                         dr_shape_class='dr_shape_1'):
    """Create a DR shape profile for specified regions and year range.

    Parameters
    ----------
    regions : list
        List of region identifiers
    year_range : list
        List of years to include in profile
    defer_hours : tuple
        Tuple of (start_hour, end_hour) for deferral period (24-hour format)
    payback_hours : tuple
        Tuple of (start_hour, end_hour) for payback period (24-hour format)
    profile_type : str
        Type of profile ('increase' or 'decrease')

    Returns
    -------
    pd.DataFrame
        DataFrame with MultiIndex (year, datetime) and region columns
    """
    all_data = []
    for myear in model_years:
        profile_data_dict = {}
        for year in weather_years:
            # Create hourly timestamps for the year
            dates = pd.date_range(start=f'{year}-01-01', end=f'{year}-12-31 23:00:00', freq='h', tz=None)

            # Initialize profile data
            profile_data = pd.DataFrame({'datetime': dates})

            # Create hourly shape (0 to 1 normalized profile)
            profile_data['hour'] = profile_data['datetime'].dt.hour
            profile_data['shape'] = 0.0

            # Set values for defer and payback periods
            defer_start, defer_end = defer_hours
            payback_start, payback_end = payback_hours

            if profile_type == 'increase':
                # Increase profile: high during defer, low during payback
                profile_data.loc[
                    (profile_data['hour'] >= defer_start) & (profile_data['hour'] < defer_end),
                    'shape'
                ] = 1.0
                profile_data.loc[
                    (profile_data['hour'] >= payback_start) & (profile_data['hour'] < payback_end),
                    'shape'
                ] = -0.33  # Smaller magnitude for payback

            else:  # decrease profile
                # Decrease profile: low during defer, high during payback
                profile_data.loc[
                    (profile_data['hour'] >= defer_start) & (profile_data['hour'] < defer_end),
                    'shape'
                ] = -1.0
                profile_data.loc[
                    (profile_data['hour'] >= payback_start) & (profile_data['hour'] < payback_end),
                    'shape'
                ] = 0.33  # Smaller magnitude for payback
            profile_data['weather_year'] = year
            profile_data_dict[year] = profile_data
        profile_data = pd.concat(profile_data_dict.values())
    
        profile_data['year'] = myear
        profile_data = profile_data.set_index(['datetime'])

        # Create columns for each region
        for region in regions:
            profile_data[f'{dr_shape_class}|{region}'] = profile_data['shape']

        profile_data = profile_data.drop(columns=['hour', 'shape','weather_year'])
        all_data.append(profile_data)

    # Concatenate all years
    df_combined = pd.concat(all_data)

    # Ensure float32 dtype for consistency with other ReEDS files
    df_combined = df_combined.astype(np.float32)

    return df_combined


def parse_time_range(time_str):
    """Parse time range string in format 'HH:MM-HH:MM'.

    Parameters
    ----------
    time_str : str
        Time range string (e.g., '16:00-19:00')

    Returns
    -------
    tuple
        Tuple of (start_hour, end_hour) in 24-hour format
    """
    start, end = time_str.split('-')
    start_hour = int(start.split(':')[0])
    end_hour = int(end.split(':')[0])
    return (start_hour, end_hour)


def main(
    weather_years=None,
    model_years=None,
    defer_hours='16:00-19:00',
    payback_hours='12:00-15:00',
    regions=None,
    filename='ex_dr',
    hierarchy_path=None,
    output_base_path=None,
):
    """Generate DR shape profiles.

    Parameters
    ----------
    weather_years : list, optional
        List of years to include. Defaults to 2007-2013 and 2015-2023.
    model_years : list, optional
        List of model years to include. Defaults to 2026-2050.
    defer_hours : str
        Time range for deferral period in format 'HH:MM-HH:MM'. Default '16:00-19:00'.
    payback_hours : str
        Time range for payback period in format 'HH:MM-HH:MM'. Default '12:00-15:00'.
    regions : list, optional
        List of regions. If None, reads from hierarchy.csv.
    filename : str
        Output filename prefix. Default 'ex_dr'.
    hierarchy_path : str, optional
        Path to hierarchy.csv. If None, searches for it.
    output_base_path : str, optional
        Base path for output. Default is generate_dr_data/shape/reeds_dr_data.
    """
    # Set defaults
    if weather_years is None:
        weather_years = list(range(2007, 2014)) + list(range(2016, 2024))
    if model_years is None:
        model_years = list(range(2026, 2051))
    if hierarchy_path is None:
        # Search for hierarchy.csv in common locations
        possible_paths = [
            'zones/z90_20260216/hierarchy.csv',
            'inputs/hierarchy.csv',
        ]
        for path in possible_paths:
            if os.path.exists(path):
                hierarchy_path = path
                break

    if regions is None:
        regions = read_hierarchy(hierarchy_path, default=['ALL'])

    if output_base_path is None:
        # Use script directory as reference
        script_dir = os.path.dirname(os.path.abspath(__file__))
        output_base_path = os.path.join(script_dir, 'reeds_dr_data')

    # Parse time ranges
    defer_tuple = parse_time_range(defer_hours)
    payback_tuple = parse_time_range(payback_hours)

    print("Generating DR Shape profiles:")
    print(f"  Weather years: {weather_years}")
    print(f"  Defer hours: {defer_hours} (hours {defer_tuple[0]}-{defer_tuple[1]-1})")
    print(f"  Payback hours: {payback_hours} (hours {payback_tuple[0]}-{payback_tuple[1]-1})")
    print(f"  Regions: {len(regions)} regions")
    print(f"  Output filename prefix: {filename}")

    # Create increase profile
    print("\nGenerating increase profile...")
    df_increase = create_shape_profile(
        regions, weather_years, model_years, defer_tuple, payback_tuple, 
        profile_type='increase',dr_shape_class='dr_shape_1'
    )

    increase_filename = f'increase_profile_{filename}'
    print(f"  Writing {increase_filename}.h5...")
    write_profile_to_h5(df_increase, increase_filename, output_base_path)

    # Create decrease profile
    print("\nGenerating decrease profile...")
    df_decrease = create_shape_profile(
        regions, weather_years, model_years, defer_tuple, payback_tuple, 
        profile_type='decrease',dr_shape_class='dr_shape_1'
    )

    decrease_filename = f'decrease_profile_{filename}'
    print(f"  Writing {decrease_filename}.h5...")
    write_profile_to_h5(df_decrease, decrease_filename, output_base_path)

    print(f"\nSuccess! Files written to {output_base_path}/")
    print(f"  - {increase_filename}.h5")
    print(f"  - {decrease_filename}.h5")

    return {
        'increase_profile': df_increase,
        'decrease_profile': df_decrease,
        'output_path': output_base_path,
    }
#%%

if __name__ == '__main__':
    # Example usage with defaults
    main()

# %%
