"""
Wrapper script to run DR shape generation with command-line arguments.

Usage:
    python run_generate_dr_shape.py [options]

Options:
    --weather-years YEARS       Comma-separated list of years (e.g., 2007,2008,2015,2016)
    --defer-hours TIME          Defer hours in HH:MM-HH:MM format (default: 16:00-19:00)
    --payback-hours TIME        Payback hours in HH:MM-HH:MM format (default: 12:00-15:00)
    --regions REGIONS           Comma-separated list of regions (default: read from hierarchy.csv)
    --filename NAME             Output filename prefix (default: ex_dr)
    --help                      Show this help message
"""

import argparse
from generate_dr_shape import main


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description='Generate DR shape h5 input files',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__
    )

    parser.add_argument(
        '--weather-years',
        type=str,
        default=None,
        help='Comma-separated list of years (e.g., 2007,2008,2015,2016)'
    )

    parser.add_argument(
        '--defer-hours',
        type=str,
        default='16:00-19:00',
        help='Defer hours in HH:MM-HH:MM format (default: 16:00-19:00)'
    )

    parser.add_argument(
        '--payback-hours',
        type=str,
        default='12:00-15:00',
        help='Payback hours in HH:MM-HH:MM format (default: 12:00-15:00)'
    )

    parser.add_argument(
        '--regions',
        type=str,
        default=None,
        help='Comma-separated list of regions (default: read from hierarchy.csv)'
    )

    parser.add_argument(
        '--filename',
        type=str,
        default='ex_dr',
        help='Output filename prefix (default: ex_dr)'
    )

    return parser.parse_args()


def main_wrapper():
    """Parse arguments and call main function."""
    args = parse_args()

    # Parse weather years if provided
    weather_years = None
    if args.weather_years:
        weather_years = [int(y.strip()) for y in args.weather_years.split(',')]

    # Parse regions if provided
    regions = None
    if args.regions:
        regions = [r.strip() for r in args.regions.split(',')]

    print("=" * 70)
    print("DR Shape Data Generation")
    print("=" * 70)

    # Call main generation function
    result = main(
        weather_years=weather_years,
        defer_hours=args.defer_hours,
        payback_hours=args.payback_hours,
        regions=regions,
        filename=args.filename,
    )

    print("=" * 70)
    print("Generation complete!")
    print(f"Output files saved to: {result['output_path']}")
    print("=" * 70)


if __name__ == '__main__':
    main_wrapper()
