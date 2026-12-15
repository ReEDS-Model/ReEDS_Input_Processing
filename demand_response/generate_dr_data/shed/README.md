# DR Shed Data Generation

This module generates demand response (DR) shed data for use in ReEDS. It creates seven types of input files:

1. **Hourly shed profile** (h5): Hourly load reduction patterns by region
2. **Supply curve capacity** (csv): Available DR capacity by region (from EIA data)
3. **Supply curve capacity scalar** (csv): Growth trajectories for each region by year
4. **Supply curve cost** (csv): Capital cost by region
5. **Supply curve cost scalar** (csv): Cost decline trajectories for each region by year
6. **FOM costs** (csv): Fixed operating and maintenance costs by region and year
7. **VOM costs** (csv): Variable operating and maintenance costs by region and year

## Overview

The script processes EIA Form 861 Demand Response data to estimate regional DR capacity and creates hourly profiles and growth scalars for different DR shed classes and time periods.

## Files

- `generate_dr_shed.py` - Main generation script with core functionality
- `run_generate_dr_shed.py` - Command-line wrapper for easy execution
- `README.md` - This documentation



### Basic Usage (with defaults)

Run with default parameters:

```bash
python run_generate_dr_shed.py
```

This will:
- Use weather years 2007-2013 and 2015-2023
- Use model years 2026-2050
- Use DR shed class 1
- Read regions from hierarchy.csv (all 'r' column values)
- Create files with prefix 'ex_dr'
- Use EIA 2024 data
- Aggregate by MISO region
- Apply 5% annual capacity growth
- Apply 1% annual cost decline
- Apply $0.1/MW-yr FOM cost
- Apply $0.1/MWh VOM cost

Creates files:
- `dr_shed_hourly_ex_dr.h5`
- `dr_shed_cap_ex_dr.csv`
- `dr_shed_cap_scalar_ex_dr.csv`
- `dr_shed_cost_ex_dr.csv`
- `dr_shed_capcost_scalar_ex_dr.csv`
- `dr_shed_fom_ex_dr.csv`
- `dr_shed_vom_ex_dr.csv`

### Custom Parameters

```bash
python run_generate_dr_shed.py \
    --weather-years 2015,2016,2017,2018,2019,2020 \
    --model-years 2026,2030,2040,2050 \
    --shed-class 2 \
    --regions CA,TX,NY,IL \
    --filename custom_shed \
    --eia-year 2024 \
    --agg-region ERCOT \
    --dr-growth 0.03 \
    --dr-capcost 1200 \
    --dr-capcost-growth 0.02 \
    --dr-fom 0.15 \
    --dr-vom 0.12
```

### Available Options

- `--weather-years YEARS` - Comma-separated list of years to use for weather patterns
  - Default: 2007,2008,2009,2010,2011,2012,2013,2016,2017,2018,2019,2020,2021,2022,2023

- `--model-years YEARS` - Comma-separated list of model years to generate data for
  - Default: 2026,2027,...,2050

- `--shed-class CLASS` - DR shed class number
  - Default: 1
  - Example: 1 or 2

- `--regions REGIONS` - Region specification
  - **Option 1**: Comma-separated state codes
    - Example: `--regions CA,TX,NY`
  - **Option 2**: Filter specification (column/value)
    - Example: `--regions transreg/MISO` (gets all states where transreg='MISO')
  - Default: All regions from hierarchy.csv

- `--filename NAME` - Output filename prefix
  - Default: ex_dr
  - Files will be named: `dr_shed_hourly_{NAME}.h5`, etc.

- `--eia-year YEAR` - Year of EIA Form 861 data to use
  - Default: 2024
  - Available: 2015-2024

- `--agg-region REGION` - BA Code for regional aggregation
  - Default: MISO
  - Options: WECC, ERCOT, PJM, MISO, SPP, SERC, NPCC, etc.

- `--dr-growth RATE` - Annual capacity growth rate (as decimal)
  - Default: 0.05 (5%)
  - Example: 0.03 for 3% growth

- `--dr-capcost COST` - Capital cost per MW
  - Default: 1000
  - Example: 1200 for $1200/MW

- `--dr-capcost-growth RATE` - Annual cost decline rate (as decimal)
  - Default: 0.01 (1% decline per year)
  - Example: 0.02 for 2% annual decline
  - Note: Values are scaled as (1 - growth_rate) annually

- `--dr-fom COST` - Fixed operating and maintenance cost per MW-year
  - Default: 0.1
  - Example: 0.15 for $0.15/MW-yr

- `--dr-vom COST` - Variable operating and maintenance cost per MWh
  - Default: 0.1
  - Example: 0.12 for $0.12/MWh

## Region Filtering

### Filter by transmission region

Filter regions by their transmission region in hierarchy.csv:

```bash
python run_generate_dr_shed.py --regions transreg/MISO --filename shed_miso --agg-region MISO
```

This will select all states where the `transreg` column in hierarchy.csv equals 'MISO'.

### Specify explicit regions

Provide a comma-separated list of state codes:

```bash
python run_generate_dr_shed.py --regions CA,TX,NY --filename shed_west_south_east
```

## Output Files

### 1. Hourly Profile (h5)

File: `dr_shed_hourly_{FILENAME}.h5`

Structure:
- **Index**: datetime (hourly timestamps)
- **Year Column**: Model year for each row
- **Region Columns**: `dr_shed_{CLASS}|{STATE}` (e.g., `dr_shed_1|CA`)
- **Values**: Load reduction magnitude (unitless scale)

The file contains 8760 rows per model year per weather year, with the same hourly pattern repeated for each weather year within each model year.

Example structure:
```
datetime                  year  dr_shed_1|CA  dr_shed_1|TX  dr_shed_1|NY
2007-01-01 00:00:00      2026       1.0            1.0            1.0
2007-01-01 01:00:00      2026       1.0            1.0            1.0
...
2007-12-31 23:00:00      2026       1.0            1.0            1.0
2008-01-01 00:00:00      2026       1.0            1.0            1.0
...
2050-12-31 23:00:00      2050       1.0            1.0            1.0
```

### 2. Supply Curve Capacity (csv)

File: `dr_shed_cap_{FILENAME}.csv`

Structure:
- **tech**: DR shed class (e.g., `dr_shed_1`)
- **Region columns**: State codes with available capacity in MW

Example:
```
tech,AZ,CA,CO,FL,GA,MN,MT,NM,NY,TX,WA
dr_shed_1,3798.022,7803.22,937.63,9815.49,4417.129,807.199,212.787,522.575,4115.942,12450.967,1077.421
```

Values are derived from EIA Form 861 data, filtered to the selected aggregation region.

### 3. Supply Curve Capacity Scalar (csv)

File: `dr_shed_cap_scalar_{FILENAME}.csv`

Structure:
- **tech**: DR shed class
- **r**: Region/state code
- **Year columns**: 2025-2050 with growth scalars

Example (first few years):
```
tech,r,2025,2026,2027,2028,2029,2030,...,2050
dr_shed_1,AZ,1,1.05,1.1,1.15,1.2,1.25,...,1.75
dr_shed_1,CA,1,1.05,1.1,1.15,1.2,1.25,...,1.75
...
```

Growth formula with 5% annual growth (default):
- 2025: 1.0
- 2026: 1.0 + 0.05 = 1.05
- 2027: 1.0 + 0.05*2 = 1.10
- 2028: 1.0 + 0.05*3 = 1.15
- etc.

### 4. Supply Curve Cost (csv)

File: `dr_shed_cost_{FILENAME}.csv`

Structure:
- **tech**: DR shed class (e.g., `dr_shed_1`)
- **Region columns**: State codes with capital cost in $/MW

Example:
```
tech,AZ,CA,CO,FL,GA,MN,MT,NM,NY,TX,WA
dr_shed_1,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0,1000.0
```

Values are determined by the `--dr-capcost` parameter (default $1000/MW).

### 5. Supply Curve Cost Scalar (csv)

File: `dr_shed_capcost_scalar_{FILENAME}.csv`

Structure:
- **tech**: DR shed class
- **r**: Region/state code
- **Year columns**: 2025-2050 with cost decline scalars

Example (first few years with 1% annual decline):
```
tech,r,2025,2026,2027,2028,2029,2030,...,2050
dr_shed_1,AZ,1,0.99,0.98,0.97,0.96,0.95,...,0.75
dr_shed_1,CA,1,0.99,0.98,0.97,0.96,0.95,...,0.75
...
```

Cost decline formula with 1% annual decline (default):
- 2025: 1.0
- 2026: 1.0 - 0.01 = 0.99
- 2027: 1.0 - 0.01*2 = 0.98
- 2028: 1.0 - 0.01*3 = 0.97
- etc.

### 6. FOM Costs (csv)

File: `dr_shed_fom_{FILENAME}.csv`

Structure:
- **tech**: DR shed class
- **r**: Region/state code
- **Year columns**: 2025-2050 with FOM costs in $/MW-year

Example:
```
tech,r,2025,2026,2027,...,2050
dr_shed_1,AZ,0.1,0.1,0.1,...,0.1
dr_shed_1,CA,0.1,0.1,0.1,...,0.1
...
```

Values are constant across all years, determined by the `--dr-fom` parameter (default $0.1/MW-yr).

### 7. VOM Costs (csv)

File: `dr_shed_vom_{FILENAME}.csv`

Structure:
- **tech**: DR shed class
- **r**: Region/state code
- **Year columns**: 2025-2050 with VOM costs in $/MWh

Example:
```
tech,r,2025,2026,2027,...,2050
dr_shed_1,AZ,0.1,0.1,0.1,...,0.1
dr_shed_1,CA,0.1,0.1,0.1,...,0.1
...
```

Values are constant across all years, determined by the `--dr-vom` parameter (default $0.1/MWh).

## Python API

You can also import and use the module directly in Python:

```python
from generate_dr_shed import main

# Generate with defaults
result = main()

# Generate with custom parameters
result = main(
    weather_years=[2015, 2016, 2017],
    model_years=[2030, 2040, 2050],
    shed_class=2,
    regions=['CA', 'TX', 'NY'],
    filename='custom',
    eia_data_year=2024,
    agg_region='ERCOT',
    dr_growth=0.03,
    dr_capcost=1200,
    dr_capcost_growth=0.02,
    dr_fom=0.15,
    dr_vom=0.12
)

# Access generated data
hourly_profile = result['hourly_profile']
capacity = result['capacity']
scalar = result['scalar']
cost = result['cost']
cost_scalar = result['cost_scalar']
fom = result['fom']
vom = result['vom']
print(f"Output path: {result['output_path']}")
```

## EIA Data Processing

The script uses EIA Form 861 Demand Response data to calculate regional capacity values. The process:

1. Loads EIA Form 861 data for the specified year
2. Filters to the specified aggregation region (BA Code)
3. Calculates shares of total demand response potential by state
4. Scales to regional capacity values

## Limitations and Notes

- **Hourly profile**: Currently uses uniform shed magnitude across all hours. Can be customized to use specific shed hour patterns.
- **EIA data**: Requires Excel files in `EIA_data/` directory
- **Growth scalars**: Uses linear growth. For non-linear growth patterns, modify `create_supply_curve_scalar()` function
- **Region filtering**: Requires properly populated hierarchy.csv file with desired columns

## Troubleshooting

### "EIA data file not found"
- Ensure EIA Excel file exists in `demand_response/generate_dr_data/EIA_data/` directory
- File should be named: `Demand_Response_{YEAR}.xlsx` (e.g., `Demand_Response_2024.xlsx`)
- Download from [EIA website](https://www.eia.gov/electricity/data/eia861/)

### "BA Code not found"
- Verify the aggregation region code is valid (MISO, ERCOT, PJM, WECC, SPP, SERC, NPCC)
- Check EIA data for available BA Codes

### No regions found
- Verify hierarchy.csv exists and contains the 'r' column
- Check that region filter specification is correct (use forward slash for column/value)
- Ensure state codes match those in the EIA data

## Examples

### Generate MISO regions only with 3% growth

```bash
python run_generate_dr_shed.py \
    --regions transreg/MISO \
    --dr-growth 0.03 \
    --filename miso_3pct
```

### Generate specific states for future scenario

```bash
python run_generate_dr_shed.py \
    --weather-years 2018,2019,2020 \
    --model-years 2040,2045,2050 \
    --regions CA,TX,NY,FL \
    --dr-growth 0.02 \
    --filename future_states
```

### Generate from ERCOT aggregation region

```bash
python run_generate_dr_shed.py \
    --agg-region ERCOT \
    --shed-class 2 \
    --dr-growth 0.04 \
    --filename ercot_shed_2
```

### Generate with custom cost parameters

```bash
python run_generate_dr_shed.py \
    --regions transreg/MISO \
    --filename miso_costs \
    --dr-capcost 1500 \
    --dr-capcost-growth 0.02 \
    --dr-fom 0.2 \
    --dr-vom 0.15
```

# Multi-region with specific regions to extract
python generate_dr_shed.py \
  --multi-region \
  --region-sources MISO ERCOT PJM SPP ISONE NYISO\
  --filename shed_EI_partial
  --dr-capcost 100000 \
  --dr-data-path "../regional_reported_dr/installed_dr_ferc.csv"

python generate_dr_shed.py --multi-region --region-sources MISO ERCOT PJM SPP ISONE NYISO --dr-capcost 100000 --dr-data-path "../regional_reported_dr/installed_dr_ferc.csv" --filename shed_EI_partial_5pct_100k

## Integration with ReEDS

The generated files can be integrated into ReEDS by:

1. Placing the h5 files in the ReEDS `inputs_case/` directory
2. Referencing the capacity and scalar CSV files in ReEDS configuration
3. Adjusting file paths as needed for your ReEDS setup

## Future Enhancements

- Seasonal shed pattern variation
- Load profile integration with actual demand data
- Support for multiple growth rate profiles
- Interactive region selection
- Output validation and consistency checking
