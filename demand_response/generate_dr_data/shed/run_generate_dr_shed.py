"""
Wrapper script to run DR shed generation with command-line arguments.

Usage:
    python run_generate_dr_shed.py [options]

Options:
    --weather-years YEARS           Comma-separated list of years
    --model-years YEARS             Comma-separated list of model years
    --shed-class CLASS              DR shed class number (default: 1)
    --regions REGIONS               State codes (st column) or filter spec (e.g., transreg/MISO)
    --filename NAME                 Output filename prefix (default: ex_dr)
    --eia-year YEAR                EIA data year (default: 2024)
    --agg-region REGION            BA Code for aggregation (default: MISO)
    --dr-growth RATE               Annual capacity growth rate as decimal (default: 0.05)
    --dr-capcost COST              Capital cost per MW (default: 1000)
    --dr-capcost-growth RATE       Annual cost decline rate as decimal (default: 0.01)
    --dr-fom COST                  Fixed O&M cost per MW-year (default: 0.1)
    --dr-vom COST                  Variable O&M cost per MWh (default: 0.1)
    --hierarchy-path PATH           Path to hierarchy.csv (optional)
    --help                          Show this help message
"""

import argparse
from generate_dr_shed import main


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description='Generate DR shed h5 and csv input files',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__
    )

    parser.add_argument(
        '--weather-years',
        type=str,
        default=None,
        help='Comma-separated list of weather years'
    )

    parser.add_argument(
        '--model-years',
        type=str,
        default=None,
        help='Comma-separated list of model years'
    )

    parser.add_argument(
        '--shed-class',
        type=int,
        default=1,
        help='DR shed class number (default: 1)'
    )

    parser.add_argument(
        '--regions',
        type=str,
        default=None,
        help='State codes (e.g., CA,TX,NY) or filter spec like transreg/MISO (default: all states from hierarchy.csv)'
    )

    parser.add_argument(
        '--filename',
        type=str,
        default='ex_dr',
        help='Output filename prefix (default: ex_dr)'
    )

    parser.add_argument(
        '--eia-year',
        type=int,
        default=2024,
        help='EIA data year (default: 2024)'
    )

    parser.add_argument(
        '--agg-region',
        type=str,
        default='MISO',
        help='BA Code for aggregation (default: MISO)'
    )

    parser.add_argument(
        '--dr-growth',
        type=float,
        default=0.05,
        help='Annual capacity growth rate as decimal (default: 0.05)'
    )

    parser.add_argument(
        '--dr-capcost',
        type=float,
        default=1000.0,
        help='Capital cost per MW (default: 1000)'
    )

    parser.add_argument(
        '--dr-capcost-growth',
        type=float,
        default=0.01,
        help='Annual cost decline rate as decimal (default: 0.01)'
    )

    parser.add_argument(
        '--dr-fom',
        type=float,
        default=0.1,
        help='Fixed O&M cost per MW-year (default: 0.1)'
    )

    parser.add_argument(
        '--dr-vom',
        type=float,
        default=0.1,
        help='Variable O&M cost per MWh (default: 0.1)'
    )

    parser.add_argument(
        '--hierarchy-path',
        type=str,
        default=None,
        help='Path to hierarchy.csv file (optional)'
    )

    return parser.parse_args()


def main_wrapper():
    """Parse arguments and call main function."""
    args = parse_args()

    # Parse weather years if provided
    weather_years = None
    if args.weather_years:
        weather_years = [int(y.strip()) for y in args.weather_years.split(',')]

    # Parse model years if provided
    model_years = None
    if args.model_years:
        model_years = [int(y.strip()) for y in args.model_years.split(',')]

    print("=" * 70)
    print("DR Shed Data Generation")
    print("=" * 70)

    # Call main generation function
    result = main(
        weather_years=weather_years,
        model_years=model_years,
        shed_class=args.shed_class,
        regions=args.regions,
        filename=args.filename,
        hierarchy_path=args.hierarchy_path,
        eia_data_year=args.eia_year,
        agg_region=args.agg_region,
        dr_growth=args.dr_growth,
        dr_capcost=args.dr_capcost,
        dr_capcost_growth=args.dr_capcost_growth,
        dr_fom=args.dr_fom,
        dr_vom=args.dr_vom,
    )

    print("=" * 70)
    print("Generation complete!")
    print(f"Output files saved to: {result['output_path']}")
    print("=" * 70)


if __name__ == '__main__':
    main_wrapper()
