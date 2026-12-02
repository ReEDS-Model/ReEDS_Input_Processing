"""
Example configurations for generating DR shape data.

This file shows various ways to use the generate_dr_shape module
with different parameter combinations.

To run any of these examples, uncomment the desired configuration
and run the script.
"""

from generate_dr_shape import main


# Example 1: Default configuration
# Generates profiles with default settings for all years 2007-2023 (minus 2014)
def example_defaults():
    """Generate DR shapes with all defaults."""
    print("\n" + "=" * 70)
    print("Example 1: Default Configuration")
    print("=" * 70)
    main()


# Example 2: Specific years only
# Useful for focusing on particular time periods
def example_specific_years():
    """Generate DR shapes for specific years."""
    print("\n" + "=" * 70)
    print("Example 2: Specific Years (2015-2020)")
    print("=" * 70)
    main(
        weather_years=list(range(2015, 2021)),
        filename='dr_2015_2020'
    )


# Example 3: Custom defer and payback periods
# For modeling different DR control strategies
def example_custom_hours():
    """Generate DR shapes with custom defer/payback times."""
    print("\n" + "=" * 70)
    print("Example 3: Custom Defer/Payback Hours")
    print("=" * 70)
    main(
        defer_hours='14:00-18:00',      # Earlier deferral (2 PM - 6 PM)
        payback_hours='20:00-23:00',    # Later payback (8 PM - 11 PM)
        filename='dr_afternoon_evening'
    )


# Example 4: Regional subset
# For specific regional analyses
def example_regional_subset():
    """Generate DR shapes for specific regions."""
    print("\n" + "=" * 70)
    print("Example 4: Regional Subset (WECC, ERCOT, PJM)")
    print("=" * 70)
    main(
        regions=['WECC', 'ERCOT', 'PJM'],
        filename='dr_west_south_east'
    )


# Example 5: Multiple DR control strategies
# Comparing different defer/payback patterns
def example_multiple_strategies():
    """Generate DR shapes for multiple control strategies."""
    print("\n" + "=" * 70)
    print("Example 5: Multiple DR Strategies")
    print("=" * 70)

    strategies = [
        {
            'name': 'morning_control',
            'defer_hours': '08:00-11:00',
            'payback_hours': '14:00-17:00',
            'filename': 'dr_morning'
        },
        {
            'name': 'afternoon_control',
            'defer_hours': '14:00-17:00',
            'payback_hours': '11:00-14:00',
            'filename': 'dr_afternoon'
        },
        {
            'name': 'evening_control',
            'defer_hours': '17:00-20:00',
            'payback_hours': '14:00-17:00',
            'filename': 'dr_evening'
        }
    ]

    for strategy in strategies:
        print(f"\nGenerating {strategy['name']}...")
        main(
            defer_hours=strategy['defer_hours'],
            payback_hours=strategy['payback_hours'],
            filename=strategy['filename']
        )


# Example 6: Detailed regional and temporal analysis
# Most comprehensive scenario
def example_comprehensive():
    """Generate DR shapes with custom regions and years."""
    print("\n" + "=" * 70)
    print("Example 6: Comprehensive Analysis")
    print("=" * 70)

    regions = [
        'WECC',    # Western Interconnection
        'ERCOT',   # Texas
        'PJM',     # Eastern Interconnection
        'MISO',    # Midwest
        'SPP',     # Southern Plains
        'SERC',    # Southeast
        'NPCC'     # Northeast
    ]

    years = list(range(2015, 2024))

    main(
        weather_years=years,
        regions=regions,
        defer_hours='15:00-19:00',
        payback_hours='10:00-14:00',
        filename='dr_comprehensive_2015_2023'
    )


# Example 7: Peak shaving scenario
# High deferral with extended payback
def example_peak_shaving():
    """Generate DR shapes optimized for peak shaving."""
    print("\n" + "=" * 70)
    print("Example 7: Peak Shaving Scenario")
    print("=" * 70)
    main(
        weather_years=[2015, 2016, 2017, 2018, 2019, 2020],
        defer_hours='16:00-20:00',      # Peak hours (4 PM - 8 PM)
        payback_hours='22:00-02:00',    # Off-peak hours (10 PM - 2 AM)
        filename='dr_peak_shaving'
    )


# Example 8: Time-of-use focused
# Aligning with typical TOU pricing periods
def example_time_of_use():
    """Generate DR shapes aligned with TOU periods."""
    print("\n" + "=" * 70)
    print("Example 8: Time-of-Use (TOU) Aligned")
    print("=" * 70)
    main(
        defer_hours='13:00-21:00',      # TOU peak period
        payback_hours='09:00-13:00',    # TOU mid-peak period
        filename='dr_tou_aligned'
    )


if __name__ == '__main__':
    # Run one or more examples by uncommenting:

    # Basic examples
    example_defaults()
    # example_specific_years()
    # example_custom_hours()
    # example_regional_subset()

    # Advanced examples
    # example_multiple_strategies()
    # example_comprehensive()
    # example_peak_shaving()
    # example_time_of_use()

    print("\n" + "=" * 70)
    print("Examples complete!")
    print("=" * 70)
