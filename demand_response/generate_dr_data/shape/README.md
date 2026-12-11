# DR Shape Data Generation

This module generates demand response (DR) shape profiles for use in ReEDS. It creates hourly load shape profiles that represent the increase and decrease in electricity demand during defer and payback periods.

## Overview

The script generates two types of h5 input files:
- **increase_profile**: Load increases during defer hours, decreases during payback hours
- **decrease_profile**: Load decreases during defer hours, increases during payback hours

## Files

- `generate_dr_shape.py` - Main generation script with core functionality
- `run_generate_dr_shape.py` - Command-line wrapper for easy execution
- `README.md` - This documentation

## Usage

### Basic Usage (with defaults)

Run with default parameters to generate profiles for years 2007-2013 and 2015-2023:

```bash
python run_generate_dr_shape.py
```
This will:
- Use all years from 2007-2013 and 2016-2023
- Defer hours: 16:00-19:00 (4 PM to 7 PM)
- Payback hours: 12:00-15:00 (12 PM to 3 PM)
- Regions: All states (st column) from hierarchy.csv
- Create files: `increase_profile_ex_dr.h5` and `decrease_profile_ex_dr.h5`

### Custom Parameters

```bash
python run_generate_dr_shape.py \
    --weather-years 2010,2015,2020 \
    --defer-hours 14:00-18:00 \
    --payback-hours 10:00-14:00 \
    --regions CA,TX,NY \
    --filename custom_dr
```

### Available Options

- `--weather-years YEARS` - Comma-separated list of years to include
  - Default: 2007,2008,2009,2010,2011,2012,2013,2015,2016,2017,2018,2019,2020,2021,2022,2023

- `--defer-hours TIME` - Deferral period in HH:MM-HH:MM format
  - Default: 16:00-19:00
  - Example: 14:00-18:00

- `--payback-hours TIME` - Payback period in HH:MM-HH:MM format
  - Default: 12:00-15:00
  - Example: 10:00-14:00

- `--regions REGIONS` - Comma-separated list of state codes (from 'st' column in hierarchy.csv)
  - Default: All states from hierarchy.csv (sorted alphabetically)
  - Example: CA,TX,NY,IL
  - Note: Columns in output profiles will be named as `dr_shape_1|{state}` (e.g., `dr_shape_1|CA`)

- `--filename NAME` - Prefix for output filenames
  - Default: ex_dr
  - Files will be named: `increase_profile_{NAME}.h5`, `decrease_profile_{NAME}.h5`

## Python API

You can also import and use the module directly in Python:

```python
from generate_dr_shape import main

# Generate with defaults (all states from hierarchy.csv)
main()

# Generate with custom parameters
result = main(
    weather_years=[2010, 2015, 2020],
    model_years=[2026, 2030, 2040],
    defer_hours='14:00-18:00',
    payback_hours='10:00-14:00',
    regions=['CA', 'TX', 'NY'],
    filename='custom_dr'
)

# Access the generated data
increase_profile = result['increase_profile']
decrease_profile = result['decrease_profile']
print(f"Output path: {result['output_path']}")
print(f"Increase profile columns: {increase_profile.columns.tolist()}")
print(f"Increase profile shape: {increase_profile.shape}")
```

## Output Format

The generated h5 files follow the ReEDS h5 format:

- **Index**: datetime index (one entry per hour for each weather year in each model year)
- **Columns**: State-based DR shape identifiers (e.g., `dr_shape_1|CA`, `dr_shape_1|TX`, `dr_shape_1|NY`)
- **Data**: Normalized shape values (float32)
  - Increase profile: +1.0 during defer hours, -0.33 during payback hours, 0.0 otherwise
  - Decrease profile: -1.0 during defer hours, +0.33 during payback hours, 0.0 otherwise
  - Pattern repeats for each weather year in each model year

### Example Structure

```
h5 file: increase_profile_ex_dr.h5
├── index_0: datetime values [2007-01-01T00:00:00, 2007-01-01T01:00:00, ..., 2007-12-31T23:00:00, 2008-01-01T00:00:00, ...]
├── index_names: ['datetime']
├── columns: ['dr_shape_1|CA', 'dr_shape_1|TX', 'dr_shape_1|NY', ...]
└── data: [shape values for each hour/state]
```

## Output Location

By default, files are saved to:
```
demand_response/generate_dr_data/shape/reeds_dr_data/
```

Generated files:
- `increase_profile_{filename}.h5`
- `decrease_profile_{filename}.h5`

## Examples

### Example 1: Generate with custom years and defer periods

```bash
python run_generate_dr_shape.py \
    --weather-years 2015,2016,2017 \
    --defer-hours 15:00-18:00 \
    --payback-hours 11:00-14:00
```

### Example 2: Generate for specific regions only

```bash
python run_generate_dr_shape.py \
    --regions WECC,ERCOT,PJM,MISO \
    --filename multi_region
```

### Example 3: Python script usage with custom regions

```python
from generate_dr_shape import main

# Custom regions and years
regions = ['WECC', 'ERCOT', 'PJM', 'MISO', 'SPP', 'SERC', 'NPCC']
years = list(range(2010, 2023))

result = main(
    weather_years=years,
    regions=regions,
    filename='full_regions'
)

print(f"Generated profiles with {len(regions)} regions and {len(years)} years")
print(f"Increase profile shape: {result['increase_profile'].shape}")
print(f"Decrease profile shape: {result['decrease_profile'].shape}")
```

## Notes

- The script automatically creates the output directory if it doesn't exist
- If regions are not specified, the script will search for `hierarchy.csv` and read regions from the 'r' column
- All output data is converted to float32 for consistency with ReEDS formats
- Timestamps are stored in UTC without timezone information

## Troubleshooting

### File not found errors
- Ensure you're running the script from the correct directory or provide absolute paths
- The script will automatically create output directories as needed

### Missing regions
- If hierarchy.csv is not found and no regions are specified, the script defaults to ['ALL']
- Explicitly provide regions using `--regions` or ensure hierarchy.csv is in a standard location

### Large file sizes
- h5 files use gzip compression (level 4) by default to reduce file size
- Compression can be adjusted by modifying the `compression_opts` parameter in the Python API

## Integration with ReEDS

The generated h5 files can be used as ReEDS input files by placing them in the appropriate ReEDS inputs directory and referencing them in ReEDS configuration files.

## Future Enhancements

Potential improvements to this script:
- Support for weighted region distributions
- Parameterizable shape profiles (not just binary on/off)
- Support for different defer/payback shapes by season
- Integration with historical demand data for shape validation
