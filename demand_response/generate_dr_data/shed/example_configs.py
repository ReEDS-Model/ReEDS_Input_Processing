"""
Example configurations for generating DR shed data.

This file shows various ways to use the generate_dr_shed module
with different parameter combinations.

To run any of these examples, uncomment the desired configuration
and run the script.
"""

from generate_dr_shed import main


# Example 1: Default configuration
def example_defaults():
    """Generate DR shed with all defaults (all states from hierarchy.csv)."""
    print("\n" + "=" * 70)
    print("Example 1: Default Configuration (All States)")
    print("=" * 70)
    result = main()
    return result


# Example 2: Specific regions only
def example_specific_regions():
    """Generate DR shed for specific states only."""
    print("\n" + "=" * 70)
    print("Example 2: Specific Regions (CA, TX, NY)")
    print("=" * 70)
    result = main(
        regions=['CA', 'TX', 'NY'],
        filename='shed_west_south_east'
    )
    return result


# Example 3: Filter by transmission region
def example_transmission_region():
    """Generate DR shed for all states in MISO region."""
    print("\n" + "=" * 70)
    print("Example 3: Transmission Region Filter (MISO)")
    print("=" * 70)
    result = main(
        regions='transreg/MISO',
        filename='shed_miso'
    )
    return result


# Example 4: Different shed class
def example_different_class():
    """Generate DR shed for class 2."""
    print("\n" + "=" * 70)
    print("Example 4: DR Shed Class 2")
    print("=" * 70)
    result = main(
        shed_class=2,
        filename='shed_class_2'
    )
    return result


# Example 5: Custom growth rate
def example_custom_growth():
    """Generate DR shed with 3% annual growth."""
    print("\n" + "=" * 70)
    print("Example 5: Custom Growth Rate (3% annually)")
    print("=" * 70)
    result = main(
        dr_growth=0.03,
        filename='shed_3pct_growth'
    )
    return result


# Example 6: Different EIA aggregation region
def example_ercot_region():
    """Generate DR shed using ERCOT EIA aggregation."""
    print("\n" + "=" * 70)
    print("Example 6: ERCOT EIA Aggregation Region")
    print("=" * 70)
    result = main(
        agg_region='ERCOT',
        regions='transreg/ERCOT',
        filename='shed_ercot'
    )
    return result


# Example 7: Different EIA data year
def example_different_eia_year():
    """Generate DR shed using EIA 2023 data."""
    print("\n" + "=" * 70)
    print("Example 7: EIA 2023 Data")
    print("=" * 70)
    result = main(
        eia_data_year=2023,
        filename='shed_eia2023'
    )
    return result


# Example 8: Future-focused scenario
def example_future_scenario():
    """Generate DR shed for future scenario with extended model years."""
    print("\n" + "=" * 70)
    print("Example 8: Future Scenario (2040-2060)")
    print("=" * 70)
    result = main(
        weather_years=[2015, 2016, 2017, 2018],
        model_years=list(range(2040, 2061)),  # 2040-2060
        regions=['CA', 'TX', 'NY', 'FL', 'IL'],
        dr_growth=0.02,
        filename='shed_future'
    )
    return result


# Example 9: Historical focus with low growth
def example_historical():
    """Generate DR shed with historical years and conservative growth."""
    print("\n" + "=" * 70)
    print("Example 9: Historical Focus (2010-2030)")
    print("=" * 70)
    result = main(
        weather_years=[2010, 2011, 2012, 2013],
        model_years=[2020, 2025, 2030],
        dr_growth=0.01,
        filename='shed_historical'
    )
    return result


# Example 10: Comprehensive multi-class generation
def example_multi_class():
    """Generate DR shed for multiple classes."""
    print("\n" + "=" * 70)
    print("Example 10: Multiple DR Shed Classes")
    print("=" * 70)

    classes = [1, 2]
    regions = ['CA', 'TX', 'NY', 'FL', 'IL']

    results = {}
    for shed_class in classes:
        print(f"\n  Generating class {shed_class}...")
        result = main(
            regions=regions,
            shed_class=shed_class,
            filename=f'shed_class_{shed_class}',
            dr_growth=0.05
        )
        results[f'class_{shed_class}'] = result

    return results


# Example 11: Regional comparison
def example_regional_comparison():
    """Generate DR shed for different regions for comparison."""
    print("\n" + "=" * 70)
    print("Example 11: Regional Comparison")
    print("=" * 70)

    regions_to_compare = {
        'MISO': 'transreg/MISO',
        'ERCOT': 'transreg/ERCOT',
        'PJM': 'transreg/PJM',
        'WECC': 'transreg/WECC'
    }

    results = {}
    for region_name, region_spec in regions_to_compare.items():
        print(f"\n  Generating {region_name}...")
        result = main(
            regions=region_spec,
            agg_region=region_name,
            filename=f'shed_{region_name.lower()}',
            dr_growth=0.05
        )
        results[region_name] = result

    return results


# Example 12: Sensitivity analysis with different growth rates
def example_growth_sensitivity():
    """Generate DR shed with different growth rates for sensitivity analysis."""
    print("\n" + "=" * 70)
    print("Example 12: Growth Rate Sensitivity Analysis")
    print("=" * 70)

    growth_rates = [0.01, 0.03, 0.05, 0.10]
    results = {}

    for growth_rate in growth_rates:
        print(f"\n  Generating with {growth_rate*100:.0f}% growth...")
        result = main(
            regions=['CA', 'TX'],
            dr_growth=growth_rate,
            filename=f'shed_growth_{int(growth_rate*100):02d}pct'
        )
        results[f'{int(growth_rate*100):02d}pct'] = result

    return results


if __name__ == '__main__':
    # Run one or more examples by uncommenting:

    # Basic examples
    example_defaults()
    # example_specific_regions()
    # example_transmission_region()
    # example_different_class()

    # Advanced examples
    # example_custom_growth()
    # example_ercot_region()
    # example_different_eia_year()
    # example_future_scenario()
    # example_historical()

    # Multi-scenario examples (uncomment to run)
    # example_multi_class()
    # example_regional_comparison()
    # example_growth_sensitivity()

    print("\n" + "=" * 70)
    print("Examples complete!")
    print("=" * 70)
