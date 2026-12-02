"""
This script processes and produces ATB costs input files for ReEDS.
Workflow choices are defined in ../config.yaml; technology-specific formatting
rules are defined in settings.yaml. Inputs are local ATB projections and prepared history.
The script runs in the standard ReEDS environment (reeds2).
"""

#%% ===========================================================================
### --- IMPORTS ---
### ===========================================================================
import argparse
import json
import os
import numpy as np
import pandas as pd
import shutil
from pandas.errors import EmptyDataError
import sys

from atb_config import (
    ATB_DIR, ATB_FUTURE_SOURCES, ATBE_COLUMN_MAPPING, load_processing_settings, technology_atb_source,
)

# atb/ directory; used to build paths to inputs/ and output/.
ATBDIR = str(ATB_DIR)

# define zero marginal cost technologies (to assign zero 'vom' if input data is missing)
zero_vom_techs = {'upv', 'wind-ons', 'wind-ofs', 'battery'}

# write LF line endings on every platform so repeated runs on Windows do not
# rewrite every versioned CSV with different line endings than the stored ones
CSV_LINE_TERMINATOR = "\n"

#%% ===========================================================================
### --- FUNCTIONS ---
### ===========================================================================

def subset_atb_rows(subset_rows, atb_data_in):
    """
    Subset the ATB flat file data to desired Case | CRPYears rows

    Parameters
    ----------
    subset_rows: dict
        Case comes from config.yaml (atb_case / atb_case_overrides) and CRPYears from settings.yaml; CRP only affects financial parameters, so it de-duplicates cost rows.
    atb_data_in: pd.DataFrame
        ATB flat file dataframe to subset
    """
    atb_data = atb_data_in.copy()
    atb_col_vals = {}
    # subset to relevant cases (typically Market case and 30-year CRP, but specified in settings.yaml) 
    for sr in subset_rows:
        print(f"Subsetting to {sr}={subset_rows[sr]}")
        if sr not in atb_data.columns:
            raise ValueError(f"Column {sr} not in ATB file.")
        else:
            atb_col_vals[sr] = atb_data_in[sr].unique().tolist()
            atb_data = atb_data.loc[atb_data[sr] == subset_rows[sr]]
    return atb_data, atb_col_vals

def report_atb_changes(settings, atb_data):
    """Print technologies and display names added or removed since last ATB.

    Only differences are reported, so names the mapping ignores on purpose
    stay quiet while a new ATB technology or sub-technology is called out for
    the person updating settings.yaml and config.yaml.
    """
    year = int(settings['atbyear'])
    current_path = settings['flat_file_path']
    previous_path = current_path.replace(str(year), str(year - 1))
    if previous_path == current_path or not os.path.isfile(previous_path):
        print(f"ATB change check skipped: no ATB {year - 1} flat file next to {current_path}.")
        return
    previous = pd.read_csv(previous_path, low_memory=False).rename(columns=ATBE_COLUMN_MAPPING)

    def names(frame):
        rows = frame.loc[frame['DisplayName'].ne('*'), ['Technology', 'DisplayName']].drop_duplicates()
        return {tech: set(group['DisplayName']) for tech, group in rows.groupby('Technology')}

    now, before = names(atb_data), names(previous)
    mapped_techs = {c['Technology'] for c in settings['techs'].values()}
    mapped_names = set()
    for c in settings['techs'].values():
        display = c.get('DisplayName')
        mapped_names |= set(display) if isinstance(display, dict) else {display}

    print(f"ATB change check: ATB {year} vs ATB {year - 1}")
    changes = False
    for tech in sorted(set(now) - set(before)):
        changes = True
        note = "" if tech in mapped_techs else "  <- not mapped in settings.yaml"
        print(f"  NEW technology: {tech}{note}")
    for tech in sorted(set(before) - set(now)):
        changes = True
        note = "  <- still mapped in settings.yaml" if tech in mapped_techs else ""
        print(f"  REMOVED technology: {tech}{note}")
    for tech in sorted(set(now) & set(before)):
        for name in sorted(now[tech] - before[tech]):
            changes = True
            note = "" if name in mapped_names else "  <- not mapped in settings.yaml"
            print(f"  NEW display name: {tech}: {name}{note}")
        for name in sorted(before[tech] - now[tech]):
            changes = True
            note = "  <- still mapped in settings.yaml" if name in mapped_names else ""
            print(f"  REMOVED display name: {tech}: {name}{note}")
    if not changes:
        print("  no technology or display-name changes")


def technology_subset_rows(tech_settings):
    """
    return the Case / CRPYears filter to apply to one technology's raw rows

    CRP only de-duplicates flat file cost rows; the workbook metric blocks
    carry no CRP dimension, so a workbook technology filters on Case alone.
    """
    subset_rows = tech_settings['subset_rows']
    if tech_settings.get('atb_source') == 'workbook':
        subset_rows = {k: v for k, v in subset_rows.items() if k != 'CRPYears'}
    return subset_rows


def load_atb_workbook_rows(tech, settings):
    """
    load one technology's rows from the ATB workbook sheet named in settings.yaml

    Used for technologies whose future_data in config.yaml is ``atb_workbook``.
    The rows come back in the flat file's long format, and every display name
    and parameter the technology needs must be on the sheet; nothing falls
    back to the flat file.

    Parameters
    ----------
    tech: str
        Technology key in settings['techs']
    settings: dict
        Parameter settings from settings.yaml
    """
    from atb_workbook import extract_sheet_parameters
    tech_settings = settings['techs'][tech]
    sheet = tech_settings.get('workbook_sheet')
    if not sheet:
        raise KeyError(
            f"{tech} reads from the ATB workbook (future_data: atb_workbook), but "
            "settings.yaml gives it no workbook_sheet."
        )
    workbook = settings['workbook_path']
    if not os.path.isfile(workbook):
        raise FileNotFoundError(f'Missing {workbook}; run scripts/future_atb_scraper.py.')
    # One sheet, or several when the technology spans sheets (offshore wind's
    # fixed-bottom and floating classes) or the R&D and Expanded cases.
    sheets = sheet if isinstance(sheet, list) else [sheet]
    print(f"Loading {tech} from workbook sheet(s) {sheets}: {workbook}")
    rows = pd.concat(
        [extract_sheet_parameters(workbook, name, tech_settings['Technology']) for name in sheets],
        ignore_index=True,
    )

    display = tech_settings.get('DisplayName')
    names = list(display) if isinstance(display, dict) else [display] if display else []
    missing_names = sorted(set(names) - set(rows['DisplayName']))
    if missing_names:
        raise ValueError(
            f"Workbook sheet {sheet!r} has no {missing_names} for {tech}; "
            f"available: {sorted(rows['DisplayName'].unique())}."
        )
    required = [k for k, v in settings['param_names'].items() if v in tech_settings['cols']]
    for name in names or [None]:
        present = rows.loc[rows['DisplayName'] == name] if name else rows
        missing_params = sorted(set(required) - set(present['Parameter']))
        if missing_params:
            raise ValueError(
                f"Workbook sheet {sheet!r} lacks {missing_params} for "
                f"{name or tech}; it has {sorted(present['Parameter'].unique())}."
            )
    return rows


def read_atb_flat_file(settings):
    """
    read the raw ATB flat file and apply the ATBe column mapping

    Parameters
    ----------
    settings: dict
        Parameter settings from settings.yaml
    """
    filepath = settings['flat_file_path']
    if not os.path.isfile(filepath):
        raise FileNotFoundError(
            f"Raw ATB flat file not found: {filepath}\n"
            "Run 'python future_atb_scraper.py' before formatting ReEDS inputs."
        )
    print(f"Loading raw ATB flat file: {filepath}")
    atb_data_in = pd.read_csv(filepath, low_memory=False)
    # Apply the same mapping for downloaded ATBe files and canonical flat files.
    return atb_data_in.rename(columns=ATBE_COLUMN_MAPPING)


def load_atb_data(settings, args, techs_to_run, atb_data_in=None, report_changes=True):
    """
    load ATB data with all inputs for specified techs

    Each technology is read from the flat file or from the workbook according
    to its future_data entry in config.yaml (atb_flatfile / atb_workbook). The
    flat file is always loaded for the release change report and the
    financial parameters.

    Parameters
    ----------
    settings: dict
        Parameter settings from settings.yaml
    args: argparse.Namespace
        Used for debug mode
    techs_to_run: list[str]
        Ordered list of tech keys (matching keys in settings['techs'])
    atb_data_in: pd.DataFrame, optional
        Flat file already read by read_atb_flat_file, so a caller that formats
        technologies one at a time (the dashboard) reads it once
    report_changes: bool, optional
        Print the technology and display-name changes since the previous release
    """
    if atb_data_in is None:
        atb_data_in = read_atb_flat_file(settings)
    if report_changes:
        report_atb_changes(settings, atb_data_in)

    if args.debug:
        breakpoint()
    
    # store validated/subsetted data for all requested techs here
    validated_data_list = []

    # iterate over requested techs to validate and subset immediately
    for tech in techs_to_run:
        tech_settings = settings['techs'][tech]
        
        # 1. Get tech-specific subset settings
        if 'subset_rows' not in tech_settings:
            raise ValueError(f"Missing 'subset_rows' for {tech} in settings.yaml")
        
        # 2. Filter by Technology, from the configured source
        from_workbook = tech_settings.get('atb_source') == 'workbook'
        if from_workbook:
            tech_rows_full = load_atb_workbook_rows(tech, settings)
        else:
            tech_rows_full = atb_data_in[atb_data_in['Technology'] == tech_settings['Technology']]

        if tech_rows_full.empty:
            print(f"Warning: No data found for Technology '{tech_settings['Technology']}' ({tech}).")
            continue

        # 3. Apply specific subset_rows (Case, CRPYears, etc.)
        # subset_atb_rows returns (subset_df, col_vals)
        tech_subset, col_vals = subset_atb_rows(technology_subset_rows(tech_settings), tech_rows_full)
        if from_workbook and tech_subset.empty:
            raise EmptyDataError(
                f"\n\nWorkbook sheet {tech_settings['workbook_sheet']!r} has no rows for "
                f"{tech} with {tech_settings['subset_rows']}; it offers {col_vals}."
            )

        # 4. Filter for specific DisplayName(s) if applicable
        if 'DisplayName' in tech_settings:
            atb_techs = tech_settings['DisplayName']
            atb_techs_list = list(atb_techs.keys()) if isinstance(atb_techs, dict) else [atb_techs]

            # append all subtechs present
            found_data = tech_subset[tech_subset['DisplayName'].isin(atb_techs_list)]
            missing_subtechs = [t for t in atb_techs_list if t not in found_data['DisplayName'].values]

            if found_data is not None and not found_data.empty:
                validated_data_list.append(found_data)
            if from_workbook and missing_subtechs:
                # The workbook reader already checked the sheet has these names,
                # so the subset_rows Case or CRPYears must have dropped them.
                raise EmptyDataError(
                    f"\n\nWorkbook rows for {missing_subtechs} do not match "
                    f"{tech_settings['subset_rows']} for {tech}; the sheet offers {col_vals}."
                )

            # fallback: handle any subtechs that were missing from the subset
            for atb_tech_name in missing_subtechs:
                # Fallback logic: check if it exists in the wider tech data (e.g., for a different Case)
                temp_df = tech_rows_full[tech_rows_full['DisplayName'] == atb_tech_name]
                
                if temp_df.empty:
                    print(f"Warning: DisplayName '{atb_tech_name}' not found in source data for {tech}.")
                    continue
                print(f"Could not subset {atb_tech_name} data to {tech_settings['subset_rows']}.")
                print(f"Available Case options: {temp_df.Case.unique()}")
                
                new_case = str(input("Select an alternative Case to proceed, or (q) to quit: "))
                
                if new_case.lower() == "q":
                    sys.exit("Exiting now.")
                elif new_case not in temp_df.Case.unique():
                    print(f"'{new_case}' not found in available Case options. Exiting.")
                    sys.exit(1)
                else:
                    # Grab the data for the alternative case
                    new_subset_rows = tech_settings['subset_rows'].copy()
                    new_subset_rows['Case'] = new_case
                    
                    # We only need this specific subtech with the new case
                    subtech_data, _ = subset_atb_rows(new_subset_rows, temp_df)
                    validated_data_list.append(subtech_data)
        else:
            # If no DisplayName filtering is needed, just keep the successful subset
            if not tech_subset.empty:
                validated_data_list.append(tech_subset)

    # Combine all valid chunks
    if not validated_data_list:
        raise EmptyDataError(f"\n\nNo valid data found for any of the requested technologies: {techs_to_run}")

    atb_data_final = pd.concat(validated_data_list, ignore_index=True)
    return atb_data_final

def get_atb_file_path(tech, atbyear, scenario, settings):
    """
    function to construct full filepath and per-tech ATB filename

    Parameters
    ----------
    tech: str
        Tech identifier used as the file prefix (e.g., 'gas', 'upv' etc.)
    atbyear: int
        ATB year (e.g., 2025) to process
    scenario: str
        ATB scenario (Moderate/Advanced) from settings.yaml
    settings: dict
        Loaded settings from settings.yaml
    """
    # allow per-tech override of the filename in existing ReEDS input files
    # e.g. settings['techs']['wind-ons']['reeds_name'] = "ons-wind"
    filename_root = settings['techs'].get(tech, {}).get('reeds_name', tech)
    filename = f"{filename_root}_ATB_{atbyear}_{scenario.lower()}"
    filepath = os.path.join(
        settings['reedspath'], 'inputs', 'plant_characteristics', filename + ".csv"
    )
    return filename, filepath

def check_columns(df, col_list, setting, tech):
    """
    function to check that all columns specified in settings.yml exist in the data

    Parameters
    ----------
    col_list: list[str]
        Sequence of required column names based on tech settings
    setting: str
        Settings key being validated (used in the error message, e.g. 'indexcols' or 'cols')
    tech: str
        Technology identifier
    """
    missing_cols = [c for c in col_list if c not in df.columns]
    if len(missing_cols) > 0:
        raise ValueError(
            f"The following columns are specified as '{setting}' but are not in the data: {missing_cols}. "
            f"Please update your 'settings.yaml' for {tech}."
            )


def _cost_columns(df):
    """Return every monetary output column, including battery energy costs."""
    return [
        col for col in df.columns
        if col == 'vom' or col.startswith('capcost') or col.startswith('fom')
    ]


def _select_pre_projection_history(history, current, idcols):
    """Keep history before each current series starts and all retired series."""
    if not idcols:
        return history.loc[history['t'] < current['t'].min()].copy()

    starts = (
        current.groupby(idcols, dropna=False, as_index=False)['t']
        .min()
        .rename(columns={'t': '_projection_start'})
    )
    selected = history.merge(starts, on=idcols, how='left')
    selected = selected.loc[
        selected['_projection_start'].isna()
        | (selected['t'] < selected['_projection_start'])
    ]
    return selected.drop(columns='_projection_start')


def load_coal_gas_ratios(settings):
    """Read the ratio of each series ATB does not publish to its reference series, by year."""
    path = os.path.join(ATBDIR, 'inputs', 'manual',
                        f"coal_gas_ratios_{settings['atbyear']}.csv")
    ratios = pd.read_csv(path)
    metrics = [col for col in ratios.columns if col not in ('technology', 'series', 'reference', 't')]
    if (ratios.empty or ratios.duplicated(['series', 't']).any()
            or not (np.isfinite(ratios[metrics]) & ratios[metrics].gt(0)).all().all()):
        raise ValueError(f"Invalid coal and gas ratios in {path}")
    return ratios


def _follow_reference_series(baseline, history, current, tech_settings, ratio_history, settings):
    """Project the series ATB does not publish from their reference ATB series.

    ``baseline_reference`` in settings.yaml names the ATB series each of them
    follows (``future_data: reeds_ratio``); ``current`` holds the Moderate
    projection of that reference in every scenario. Over the reference's ATB years, the
    series keeps the ratio in inputs/manual/coal_gas_ratios_<year>.csv (the ratio
    the two have in the ReEDS baseline); years after the file ends use its last
    ratio. These rows are returned.

    For the metrics in ``ratio_history[series]`` (history mode ``reeds_ratio``),
    the earlier rows of ``history`` are rescaled in place: they keep the shape
    of the series' own baseline and meet its value in the first ATB year.
    """
    references = tech_settings.get('baseline_reference', {})
    if not references:
        return []
    from historical_data import identity_column
    identity = identity_column(tech_settings)
    metrics = [col for col in baseline.columns if col not in (identity, 't')]
    values = baseline.set_index([identity, 't'])[metrics]
    ratios = load_coal_gas_ratios(settings)
    scaled = []
    for series, reference in references.items():
        projection = current.loc[current[identity] == reference].copy()
        if projection.empty:
            raise ValueError(f"Reference series {reference!r} of {series!r} has no ATB projection.")
        ratio = ratios.loc[
            ratios['series'].eq(series) & ratios['reference'].eq(reference)
        ].set_index('t').reindex(columns=metrics)
        if ratio.empty:
            raise ValueError(f"inputs/manual/coal_gas_ratios has no ratio of {series!r} to {reference!r}.")
        factor = ratio.reindex(projection['t'].clip(upper=ratio.index.max())).to_numpy()
        if not np.isfinite(factor).all():
            raise ValueError(f"inputs/manual/coal_gas_ratios gives no ratio of {series!r} to {reference!r} for every ATB year.")
        projection[metrics] = projection[metrics].to_numpy() * factor
        projection[identity] = series
        scaled.append(projection)
        first = projection['t'].min()
        start = projection.loc[projection['t'] == first, metrics].iloc[0]
        earlier = (history[identity] == series) & (history['t'] < first)
        for metric in ratio_history.get(series, []):
            shape = values.loc[series][metric]
            history.loc[earlier, metric] = history.loc[earlier, 't'].map(shape / shape.loc[first] * start[metric])
    return scaled


def _projection_boundary_rows(current, idcols):
    """Select the first current-ATB year for every active technology series."""
    if not idcols:
        return current.loc[current['t'] == current['t'].min()].copy()
    starts = current.groupby(idcols, dropna=False)['t'].transform('min')
    return current.loc[current['t'] == starts].copy()


def _validate_year_continuity(frame, tech, settings):
    """Fail if any output series has a missing year or starts after ReEDS."""
    groupcols = [
        col for col in settings['techs'][tech]['indexcols'] if col != 't'
    ]
    failures = []
    grouper = groupcols[0] if len(groupcols) == 1 else groupcols
    for group_values, group in frame.groupby(grouper, dropna=False, sort=False):
        years = sorted(pd.to_numeric(group['t'], errors='raise').astype(int).unique())
        expected = set(range(settings['reeds_start_year'], max(years) + 1))
        missing = sorted(expected - set(years))
        if years[0] != settings['reeds_start_year'] or missing:
            values = group_values if isinstance(group_values, tuple) else (group_values,)
            label = dict(zip(groupcols, values))
            failures.append(
                f"{label}: starts {years[0]}, missing {missing[:10]}"
            )
    if failures:
        raise ValueError(
            f"Historical continuity check failed for {tech}: "
            + "; ".join(failures[:10])
        )


def _normalize_reeds_history(frame, tech, settings):
    """Normalize a ReEDS file to the current technology's output schema."""
    tech_settings = settings['techs'][tech]
    frame = frame.rename(columns=tech_settings.get('renamecols', {})).copy()
    required = tech_settings['cols']
    missing = [col for col in required if col not in frame.columns]
    if missing:
        raise KeyError(
            f"Historical ReEDS file for {tech} is missing columns {missing}. "
            f"Available columns: {list(frame.columns)}"
        )
    frame = frame[required]
    frame['t'] = pd.to_numeric(frame['t'], errors='raise').astype(int)
    return frame


def record_assigned(settings, tech, *metrics):
    """Note the metrics the formatter sets itself because ATB does not publish them."""
    settings.setdefault('assigned_metrics', {}).setdefault(tech, set()).update(metrics)


def record_adjusted(settings, tech, note, *metrics):
    """Note the metrics the formatter scales from their ATB values, and how."""
    settings.setdefault('adjusted_metrics', {}).setdefault(tech, {}).update(dict.fromkeys(metrics, note))


def load_csp_cost_ratios(settings):
    """Read the shared historical/projection CSP configuration multipliers."""
    path = os.path.join(ATBDIR, 'inputs', 'manual',
                        f"csp_cost_ratios_{settings['atbyear']}.csv")
    ratios = pd.read_csv(path)
    if (ratios.empty or ratios['type'].isna().any() or ratios['type'].duplicated().any()
            or not (np.isfinite(ratios['ratio']) & ratios['ratio'].gt(0)).all()):
        raise ValueError(f"Invalid CSP configuration ratios in {path}")
    base = ratios.loc[ratios['base_tech'].eq(1)]
    if len(base) != 1 or base.iloc[0]['type'] != 'csp2' or base.iloc[0]['ratio'] != 1:
        raise ValueError("CSP reference must be csp2 with a unit cost ratio.")
    if base.iloc[0]['duration'] != 10:
        raise ValueError("The CSP historical reference requires 10-hour storage.")
    return ratios


def merge_historical_atb_data(
    tech_data, tech, settings, dollaryear, deflator
):
    """Combine versioned local history with current scraped ATB projections.

    The local history is stored in a fixed dollar year. For each active series,
    only rows before the first current scraped year are used. Series no longer
    published by ATB are retained from history, and follow their reference
    series over the ATB years (see _follow_reference_series). Archived base-year
    estimates are applied separately; formatting never appends to the ReEDS baseline.
    """
    tech_settings = settings['techs'][tech]
    idcols = [
        col for col in tech_settings['indexcols']
        if col not in ['Scenario', 't']
    ]
    combined = []
    series_starts = {}
    current_dollar_year = settings['dollaryear']
    history_dollar_year = settings['history_dollar_year']

    # Metrics of each series that follows a reference whose history mode is reeds_ratio.
    smoothing = _technology_smoothing_config(tech, settings)
    ratio_history = {
        series: [metric for metric in smoothing['historical_data']
                 if _historical_mode_for_metric(smoothing['historical_data'], metric, series) == 'reeds_ratio']
        for series in tech_settings.get('baseline_reference', {})
    } if smoothing else {}

    for scenario in tech_data['Scenario'].unique():
        current = tech_data.loc[tech_data['Scenario'] == scenario].copy()
        from historical_data import reeds_baseline_history
        history_stored = reeds_baseline_history(settings, tech, scenario, deflator)

        history_stored_for_output = history_stored
        history_for_output = _select_pre_projection_history(
            history_stored_for_output, current, idcols
        )
        costcols = _cost_columns(history_for_output)
        adjustment = (
            deflator[history_dollar_year] / deflator[current_dollar_year]
        )
        history_for_output[costcols] = history_for_output[costcols] * adjustment
        history_for_output['Scenario'] = scenario
        # ATB gives no scenarios for the series it does not publish, so they
        # follow the Moderate reference series in every scenario.
        moderate = tech_data.loc[tech_data['Scenario'] == 'Moderate']
        reference_data = current if moderate.empty else moderate.assign(Scenario=scenario)
        # Later frames win where rows repeat, so the scaled series replace their baseline rows.
        combined.extend([history_for_output, current, *_follow_reference_series(
            history_stored, history_for_output, reference_data, tech_settings, ratio_history, settings)])

        for _, row in _projection_boundary_rows(current, idcols).iterrows():
            series_starts[(scenario, *(row[column] for column in idcols))] = int(row['t'])

    output = pd.concat(combined, ignore_index=True)
    output = output.drop_duplicates(
        subset=tech_settings['indexcols'], keep='last'
    )
    output = output.reset_index(drop=True)
    if settings.get('reeds_end_year'):
        output = output.loc[
            pd.to_numeric(output['t'], errors='raise') <= settings['reeds_end_year']
        ].reset_index(drop=True)
    settings.setdefault('atb_series_start', {})[tech] = series_starts
    from historical_data import apply_history
    output = apply_history(output, tech, settings, deflator)
    _validate_year_continuity(output, tech, settings)
    return output

def normalize_cf(tech, settings, df):
    """
    function to normalize capacity factor to relevant base year and scenario (specified by 'cfbase')

    Parameters
    ----------
    tech: str
        Technology key in settings['techs'] for which cf_improvement values will be normalized
    settings: dict
        Parsed settings.yaml values. Expects settings['techs'][tech]['cfbase'] to define the base
        selection. Example cfbase entries:
            - keys with exact match values to select the base row(s)
            - optional 'keepcols' list to indicate merge keys when multiple columns define the base
            - 't' may be used to indicate the base year
    """
    print("Normalizing cf_improvement")
    tech_settings = settings['techs'][tech]
    cf_base = df.copy()
    for k,v in tech_settings['cfbase'].items():
        if k in df.columns:
            print(f"...base {k}={v}")
            cf_base = cf_base.loc[(cf_base[k] == v)]
    if 'keepcols' in tech_settings['cfbase']:
        cf_base = cf_base[tech_settings['cfbase']['keepcols'] + ['cf_improvement']].rename(columns={"cf_improvement":"cf_base"})
        keepcols = tech_settings['cfbase']['keepcols']
        if len(keepcols) == 1:
            settings.setdefault('cf_normalization_bases', {})[tech] = (
                cf_base.set_index(keepcols[0])['cf_base'].to_dict()
            )
        df = df.merge(cf_base, on=keepcols, how='left')
        df['cf_improvement'] = df['cf_improvement'] / df['cf_base']
        df = df.drop(columns='cf_base')
    else:
        if len(cf_base) > 1:
            raise ValueError("Error: more than one value found for cf_improvement without specifying which columns to keep.")
        else:
            if cf_base.empty:
                raise ValueError(f"No ATB CF normalization reference found for {tech}.")
            base = float(cf_base['cf_improvement'].iloc[0])
            if not np.isfinite(base) or base <= 0:
                raise ValueError(f"Invalid ATB CF normalization reference for {tech}: {base}")
            settings.setdefault('cf_normalization_bases', {})[tech] = base
            df['cf_improvement'] = df['cf_improvement'] / base

    # check that base level is properly normalized to 1
    assert (df.loc[cf_base.index, 'cf_improvement'] == 1).all(), "Check cf_improvement normalization."

    return df

def apply_offshore_cost_multipliers(tech, settings, df):
    """Apply ReEDS offshore configuration adjustments to ATB class proxies."""
    multiplier_path = os.path.join(
        ATBDIR,
        "inputs", "manual",
        f"offshore_cost_multipliers_{settings['atbyear']}.csv",
    )
    multipliers = pd.read_csv(multiplier_path).set_index("turbine")
    missing = set(df["turbine"].unique()) - set(multipliers.index)
    if missing:
        raise ValueError(
            f"Missing offshore cost multiplier(s) for turbine(s): {sorted(missing)}"
        )
    for metric in ("capcost", "fom"):
        df[metric] *= df["turbine"].map(multipliers[metric])
    record_adjusted(settings, tech, "ATB x ReEDS offshore multiplier", "capcost", "fom")
    return df


# Divide-by-zero floor when expressing a change relative to its own value.
RELATIVE_SCALE_FLOOR = 1e-9


def _relative_change(left, right, epsilon):
    """Return a scale-independent change between two finite values."""
    return abs(right - left) / max(abs(left), abs(right), epsilon)


def _smooth_curve_segment(
    years,
    values,
    slope_change_threshold,
    max_kink_years,
    major_step_threshold,
):
    """Smooth compact kink clusters in one time segment.

    Runs of equal values are left alone. A flat stretch is how ATB states that
    a cost stops improving, so bridging one would replace a published
    trajectory with a slope ATB never gave.
    """
    years = np.asarray(years, dtype=float)
    smoothed = np.asarray(values, dtype=float).copy()
    if len(smoothed) < 3:
        return smoothed

    year_deltas = np.diff(years)
    if np.any(year_deltas <= 0):
        raise ValueError("Cost smoothing requires unique, increasing years.")

    year_span = years[-1] - years[0]
    slopes = np.diff(smoothed) / year_deltas
    baseline_slope = abs((smoothed[-1] - smoothed[0]) / year_span)
    epsilon = max(np.max(np.abs(smoothed)) * 1e-12, 1e-12)
    candidate_knots = []
    for knot in range(1, len(smoothed) - 1):
        left_slope = slopes[knot - 1]
        right_slope = slopes[knot]
        scale = max(abs(left_slope), abs(right_slope), baseline_slope, epsilon)
        if abs(right_slope - left_slope) / scale >= slope_change_threshold:
            candidate_knots.append(knot)

    clusters = []
    for knot in candidate_knots:
        if clusters and knot == clusters[-1][-1] + 1:
            clusters[-1].append(knot)
        else:
            clusters.append([knot])
    for cluster in clusters:
        first, last = cluster[0], cluster[-1]
        if len(cluster) < 2 or years[last] - years[first] > max_kink_years:
            continue
        left = max(0, first - 1)
        right = min(len(smoothed) - 1, last + 2)
        step_changes = [
            _relative_change(smoothed[position], smoothed[position + 1], epsilon)
            for position in range(left, right)
        ]
        if any(change >= major_step_threshold for change in step_changes):
            continue
        interpolation_index = np.arange(left, right + 1)
        smoothed[interpolation_index] = np.interp(
            years[interpolation_index],
            [years[left], years[right]],
            [smoothed[left], smoothed[right]],
        )
    return smoothed


def _selective_smooth_cost_values(
    years,
    values,
    projection_start_year,
    slope_change_threshold,
    max_kink_years,
    major_step_threshold,
    historical_data_mode,
    smooth_projection_curve,
):
    """Apply one historical mode and independent future smoothing treatments."""
    years = np.asarray(years, dtype=float)
    smoothed = np.asarray(values, dtype=float).copy()
    if len(smoothed) < 3:
        return smoothed

    anchor_candidates = np.flatnonzero(years == projection_start_year)
    if len(anchor_candidates) != 1:
        raise ValueError(
            "Selective cost smoothing requires exactly one row for "
            f"projection_start_year={projection_start_year}."
        )
    anchor = int(anchor_candidates[0])

    # Backfill the first ATB projection value backward across the complete
    # historical period. This makes `backfill` an exclusive generated history
    # rather than a selective treatment mixed with ReEDS baseline values.
    if historical_data_mode == 'backfill':
        smoothed[:anchor] = smoothed[anchor]
    if not smooth_projection_curve:
        return smoothed

    smoothed[anchor:] = _smooth_curve_segment(
        years[anchor:],
        smoothed[anchor:],
        slope_change_threshold,
        max_kink_years,
        major_step_threshold,
    )
    return smoothed


FUTURE_SMOOTHING_TREATMENTS = (
    'smooth_projection_curve',
)
HISTORICAL_DATA_MODES = ('real', 'reeds_baseline', 'reeds_ratio', 'backfill', 'indexed', 'unavailable')
NON_HISTORY_COLUMNS = {'Scenario', 'i', 't', 'turbine', 'type'}


def _metric_modes(historical_data, metric):
    """Return one metric's configured modes keyed by sub-technology class.

    A metric configured as a plain mode applies to every row and is returned
    under the ``None`` key. A metric split by class returns one entry per
    class, which lets an observed series describe some rows of a technology
    while the rest generate their own history.
    """
    try:
        configured = historical_data[metric]
    except KeyError as error:
        raise KeyError(
            f"Historical data has no configured entry for metric {metric!r}."
        ) from error
    if isinstance(configured, dict):
        return dict(configured)
    return {None: configured}


def _historical_mode_for_metric(historical_data, metric, class_value=None):
    """Return one metric history mode, resolved for one sub-technology class."""
    modes = _metric_modes(historical_data, metric)
    if None in modes:
        return modes[None]
    try:
        return modes[class_value]
    except KeyError as error:
        raise KeyError(
            f"Historical data for metric {metric!r} has no entry for "
            f"{class_value!r}. Configured classes: {sorted(modes)}."
        ) from error


FUTURE_DATA_SOURCES = (*ATB_FUTURE_SOURCES, 'reeds_baseline', 'reeds_ratio')


def atb_backed_classes(tech, settings):
    """Return the sub-technology labels whose projection comes from ATB.

    These are the labels mapped from ATB display names, plus the CSP
    configurations scaled from the mapped base type. Any other output series
    is retained from the ReEDS baseline in inputs/historical/reeds_baseline.csv.
    """
    tech_settings = settings['techs'][tech]
    names = tech_settings['DisplayName']
    if isinstance(names, dict):
        labels = set(names.values())
    else:
        # One ATB series; its label, if any, is added by addcols
        # (e.g. turbine: 115hh_170rd for wind-ons).
        labels = set(tech_settings.get('addcols', {}).values())
    if 'add_csp_techs' in tech_settings.get('functions', []):
        labels |= set(load_csp_cost_ratios(settings)['type'])
    return labels


def _validate_future_data_config(tech, future_data, settings):
    """Check the declared projection source of every sub-technology.

    The section must agree with what the pipeline does: an ATB file
    (``atb_flatfile`` or ``atb_workbook``, the same one for every ATB series
    of the technology) only for labels mapped from ATB (or scaled from a
    mapped CSP type). A series ATB does not publish is ``reeds_ratio`` when
    settings.yaml gives it a ``baseline_reference`` and ``reeds_baseline`` otherwise.
    """
    label = f"processing.smooth_cost_curves.technologies.{tech}.future_data"
    class_column = settings['techs'][tech].get('history_class_column')
    if isinstance(future_data, dict):
        if not class_column:
            raise KeyError(
                f"{label} is split by sub-technology, but {tech} declares no "
                "history_class_column in settings.yaml."
            )
        entries = dict(future_data)
    elif isinstance(future_data, str):
        if class_column:
            raise TypeError(
                f"{label} must list one source per {class_column} value."
            )
        entries = {None: future_data}
    else:
        raise TypeError(
            f"{label} must be one of {list(FUTURE_DATA_SOURCES)} or a mapping of sub-technology to source."
        )
    invalid = {cls: src for cls, src in entries.items() if src not in FUTURE_DATA_SOURCES}
    if invalid:
        raise KeyError(f"Unknown future_data sources in {label}; choose from {list(FUTURE_DATA_SOURCES)}: {invalid}")
    # One ATB file per technology; the loader already read it from this entry.
    technology_atb_source(tech, future_data)
    backed = atb_backed_classes(tech, settings)
    references = settings['techs'][tech].get('baseline_reference', {})
    for cls, source in entries.items():
        from_atb = cls is None or cls in backed
        if (source in ATB_FUTURE_SOURCES) != from_atb:
            why, expected = (
                ("is mapped from an ATB display name in settings.yaml", sorted(ATB_FUTURE_SOURCES))
                if from_atb
                else ("is not in the ATB mapping", ['reeds_baseline', 'reeds_ratio'])
            )
            raise ValueError(
                f"{label}{'.' + cls if cls else ''} says {source!r} but {cls or tech} {why}; "
                f"expected {expected!r}."
            )
        if not from_atb and (source == 'reeds_ratio') != (cls in references):
            raise ValueError(
                f"{label}.{cls} says {source!r}, but reeds_ratio is for the series that settings.yaml "
                f"gives a baseline_reference ({sorted(references)}) and reeds_baseline for the others."
            )
    return future_data


def _validate_historical_data_config(tech, historical_data, settings):
    """Validate one technology's explicit metric-level history choices."""
    label = (
        f"processing.smooth_cost_curves.technologies.{tech}.historical_data"
    )
    if not isinstance(historical_data, dict):
        raise TypeError(
            f"{label} must be a mapping with one entry for every modeled metric."
        )
    if tech == 'battery':
        # Both battery components are split from one observed total, so a
        # class may select real for both or for neither.
        power = _metric_modes(historical_data, 'capcost')
        energy = _metric_modes(historical_data, 'capcost_energy')
        if any((mode == 'real') != (energy.get(cls) == 'real')
               for cls, mode in power.items()):
            raise ValueError("Battery capcost and capcost_energy must select real together.")
    valid_metrics = set(settings['techs'][tech]['cols']) - NON_HISTORY_COLUMNS
    unknown = sorted(set(historical_data) - valid_metrics)
    if unknown:
        raise KeyError(f"Unknown historical metrics in {label}: {unknown}")
    missing = sorted(valid_metrics - set(historical_data))
    if missing:
        raise KeyError(f"Missing historical metrics in {label}: {missing}")
    class_column = settings['techs'][tech].get('history_class_column')
    split_metrics = sorted(
        metric for metric in historical_data
        if isinstance(historical_data[metric], dict)
    )
    if split_metrics and not class_column:
        raise KeyError(
            f"Metrics {split_metrics} in {label} are split by sub-technology "
            f"class, but {tech} declares no history_class_column in "
            "settings.yaml naming the column that identifies the class."
        )
    invalid = {
        f"{metric}.{class_value}" if class_value else metric: mode
        for metric in historical_data
        for class_value, mode in _metric_modes(historical_data, metric).items()
        if mode not in HISTORICAL_DATA_MODES
    }
    if invalid:
        raise KeyError(
            f"Unavailable historical metric modes in {label}; choose from "
            f"{list(HISTORICAL_DATA_MODES)}: {invalid}"
        )
    references = settings['techs'][tech].get('baseline_reference', {})
    misplaced = sorted(
        f"{metric}.{class_value}" if class_value else metric
        for metric in historical_data
        for class_value, mode in _metric_modes(historical_data, metric).items()
        if mode == 'reeds_ratio' and class_value not in references
    )
    if misplaced:
        raise KeyError(
            f"{label} selects reeds_ratio for {misplaced}, but only the series that settings.yaml "
            f"gives a baseline_reference can use it: {sorted(references)}."
        )
    uses_unavailable = any(
        mode == 'unavailable'
        for metric in historical_data
        for mode in _metric_modes(historical_data, metric).values()
    )
    declared = settings['config']['processing']['smooth_cost_curves'].get('unavailable_before', {})
    if uses_unavailable and tech not in declared:
        raise KeyError(
            f"{tech} selects the unavailable history mode; declare its first "
            "buildable year in processing.smooth_cost_curves.unavailable_before."
        )
    return dict(historical_data)


def _technology_smoothing_config(tech, settings):
    """Merge common smoothing parameters with one technology's switches.

    ``technologies`` maps a technology name to its switches; every technology
    present in the mapping is processed and every other one is skipped.
    """
    smoothing = settings['config']['processing'].get('smooth_cost_curves', {})
    if not smoothing.get('enabled', False):
        return None

    configured_techs = smoothing.get('technologies', {})
    if not isinstance(configured_techs, dict):
        raise TypeError(
            "processing.smooth_cost_curves.technologies must map each "
            "technology name to its switches."
        )
    if tech not in configured_techs:
        return None
    technology_overrides = configured_techs[tech] or {}
    if not isinstance(technology_overrides, dict):
        raise TypeError(
            "Each processing.smooth_cost_curves.technologies entry must "
            "be a mapping."
        )

    config = {
        key: value for key, value in smoothing.items()
        if key not in {'technologies', 'future_smoothing_treatments'}
    }
    config.update({
        key: value for key, value in technology_overrides.items()
        if key != 'future_smoothing_treatments'
    })

    future_treatments = {name: True for name in FUTURE_SMOOTHING_TREATMENTS}
    common_treatments = smoothing.get('future_smoothing_treatments', {})
    technology_treatments = technology_overrides.get(
        'future_smoothing_treatments', {}
    )
    for label, overrides in (
        ('processing.smooth_cost_curves.future_smoothing_treatments',
         common_treatments),
        (f'processing.smooth_cost_curves.technologies.{tech}.'
         'future_smoothing_treatments',
         technology_treatments),
    ):
        if not isinstance(overrides, dict):
            raise TypeError(f"{label} must be a mapping.")
        unknown = sorted(set(overrides) - set(FUTURE_SMOOTHING_TREATMENTS))
        if unknown:
            raise ValueError(
                f"Unknown future smoothing treatments in {label}: {unknown}"
            )
        nonboolean = sorted(
            name for name, enabled in overrides.items()
            if not isinstance(enabled, bool)
        )
        if nonboolean:
            raise TypeError(
                f"Smoothing treatment switches in {label} must be boolean: "
                f"{nonboolean}"
            )
        future_treatments.update(overrides)
    config['future_smoothing_treatments'] = future_treatments
    if 'future_data' not in technology_overrides:
        raise KeyError(
            f"processing.smooth_cost_curves.technologies.{tech} needs a "
            "future_data section naming each sub-technology's projection source."
        )
    config['future_data'] = _validate_future_data_config(
        tech, technology_overrides['future_data'], settings
    )

    overlap = config.get('fill_atbstartyear2atbyear_with_real', False)
    if not isinstance(overlap, bool):
        raise TypeError('fill_atbstartyear2atbyear_with_real must be true or false.')
    config['fill_atbstartyear2atbyear_with_real'] = overlap

    config['historical_data'] = _validate_historical_data_config(
        tech,
        config.get('historical_data', {}),
        settings,
    )
    return config


def _smoothing_columns(tech, df, smoothing):
    """Return the columns one technology smooths.

    Capacity-factor multipliers ride along with whatever else is selected,
    since a rounded multiplier shows the same artifacts a rounded cost does.
    """
    configured = smoothing.get('columns', 'all')
    if configured in ('all', ['all']):
        columns = _cost_columns(df)
    elif configured == 'capital_costs':
        columns = [c for c in df.columns if c.startswith('capcost')]
    elif isinstance(configured, list):
        columns = list(configured)
    else:
        raise TypeError(
            "processing.smooth_cost_curves.columns must be 'all', "
            "'capital_costs', or a list."
        )
    if 'cf_improvement' in df.columns and 'cf_improvement' not in columns:
        columns.append('cf_improvement')
    if not columns:
        raise ValueError(
            f"Cannot smooth {tech}; no monetary cost columns were selected."
        )
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError(
            f"Cannot smooth {tech}; configured cost columns are missing: "
            f"{missing}."
        )
    return columns


def _smoothing_parameters(smoothing):
    """Parse and range-check the numeric smoothing switches."""
    method = smoothing.get('method', 'selective')
    if method not in ('selective', 'linear_bridge'):
        raise ValueError(
            "processing.smooth_cost_curves.method must be 'selective' "
            "or 'linear_bridge'."
        )
    anchor_year = int(smoothing.get('anchor_year', 2022))
    target_year = int(smoothing.get('target_year', 2035))
    if method == 'linear_bridge' and target_year <= anchor_year:
        raise ValueError(
            "processing.smooth_cost_curves.target_year must be later than "
            "anchor_year."
        )
    parameters = {
        'method': method,
        'anchor_year': anchor_year,
        'target_year': target_year,
        'projection_start_year': int(
            smoothing.get('projection_start_year', anchor_year)
        ),
        'slope_change_threshold': float(
            smoothing.get('slope_change_threshold', 0.5)
        ),
        'max_kink_years': int(smoothing.get('max_kink_years', 4)),
        'major_step_threshold': float(
            smoothing.get('major_step_relative_threshold', 0.1)
        ),
        'minimum_adjustment_threshold': float(
            smoothing.get('minimum_adjustment_relative_threshold', 0.005)
        ),
    }
    if parameters['slope_change_threshold'] <= 0:
        raise ValueError("slope_change_threshold must be greater than zero.")
    if parameters['max_kink_years'] < 1:
        raise ValueError("max_kink_years must be at least one.")
    if parameters['major_step_threshold'] <= 0:
        raise ValueError(
            "major_step_relative_threshold must be greater than zero."
        )
    if parameters['minimum_adjustment_threshold'] < 0:
        raise ValueError(
            "minimum_adjustment_relative_threshold must be nonnegative."
        )
    return parameters


def smooth_cost_curve(tech, settings, df):
    """Smooth monetary costs without erasing normal ATB trajectory changes.

    ``selective`` mode fills the historical period from each metric's
    configured source, then bridges clusters of adjacent slope changes in the
    projection. A single slope change, a major step, and a flat stretch are
    each retained as a published statement. ``linear_bridge`` preserves the
    earlier flat-history/anchor-to-target behavior.
    """
    smoothing = _technology_smoothing_config(tech, settings)
    if smoothing is None:
        return df

    columns = _smoothing_columns(tech, df, smoothing)
    parameters = _smoothing_parameters(smoothing)
    method = parameters['method']
    anchor_year = parameters['anchor_year']
    target_year = parameters['target_year']
    projection_start_year = parameters['projection_start_year']
    slope_change_threshold = parameters['slope_change_threshold']
    max_kink_years = parameters['max_kink_years']
    major_step_threshold = parameters['major_step_threshold']
    minimum_adjustment_threshold = parameters['minimum_adjustment_threshold']

    series_starts = settings.get('atb_series_start', {}).get(tech, {})
    unavailable_value = float(smoothing.get('unavailable_value', 99999))
    unavailable_before = smoothing.get('unavailable_before', {})
    unavailable_writes = []
    harmonized_backfill = []
    future_treatments = smoothing['future_smoothing_treatments']
    historical_data = smoothing['historical_data']
    history_columns = [
        column for column in historical_data if column in df.columns
    ]
    # Modes are resolved per group below, because a metric may select one mode
    # per sub-technology class and each group is one class.
    mode_columns = list(dict.fromkeys([*history_columns, *columns]))
    configured_modes = {
        column: historical_data[column] for column in mode_columns
    }

    tech_settings = settings['techs'][tech]
    idcols = [
        column for column in tech_settings['indexcols']
        if column not in ['Scenario', 't']
    ]
    groupcols = ['Scenario', *idcols]
    class_column = tech_settings.get('history_class_column')
    output = df.sort_values([*groupcols, 't']).copy()
    # Interpolation generally creates fractional values even when an input
    # frame happened to infer an integer dtype.
    output[columns] = output[columns].astype(float)
    original_values = output[columns].copy()
    groups = output.groupby(groupcols, dropna=False, sort=False).groups

    # A class named in config but absent from the output would be skipped
    # silently, so a retired design or a typo must be removed or fixed.
    if class_column:
        present = {
            dict(zip(groupcols, values if isinstance(values, tuple) else (values,)))[class_column]
            for values in groups
        }
        for column in mode_columns:
            configured = set(_metric_modes(historical_data, column)) - {None}
            stale = sorted(configured - present)
            if stale:
                raise KeyError(
                    f"processing.smooth_cost_curves.technologies.{tech}."
                    f"historical_data.{column} lists {stale}, but {tech} has no "
                    f"such {class_column} series in its output; present: {sorted(present)}."
                )
        declared = set(smoothing['future_data'])
        if declared != present:
            raise KeyError(
                f"processing.smooth_cost_curves.technologies.{tech}.future_data "
                f"must list exactly the {class_column} series in the output; "
                f"missing: {sorted(present - declared)}, stale: {sorted(declared - present)}."
            )

    row_series_start = pd.Series(projection_start_year, index=output.index)
    enabled_future_treatments = [
        name for name, enabled in future_treatments.items() if enabled
    ]
    print(
        f"Smoothing {tech} cost curves: method={method}, columns={columns}, "
        f"historical={configured_modes}, "
        f"minimum_adjustment={minimum_adjustment_threshold:.3%}, "
        f"future_smoothing_treatments={enabled_future_treatments}"
    )
    for group_values, index in groups.items():
        group = output.loc[index].sort_values('t')
        label_values = (
            group_values
            if isinstance(group_values, tuple)
            else (group_values,)
        )
        label = dict(zip(groupcols, label_values))
        # Each group is one sub-technology class, so a metric split by class
        # resolves to a single mode here.
        group_modes = {
            column: _historical_mode_for_metric(
                historical_data, column, label.get(class_column)
            )
            for column in mode_columns
        }
        # ATB publishes some technologies later than the release year, so a
        # series stays historical until its own data begins rather than until
        # the release's first year.
        series_start = series_starts.get(
            (label['Scenario'], *(label[column] for column in idcols)),
            projection_start_year,
        )
        anchor_rows = group.loc[group['t'] == series_start]
        if len(anchor_rows) != 1:
            raise ValueError(
                f"Cannot apply historical data modes for {tech} series "
                f"{label}: expected exactly one row for projection start "
                f"year {series_start}."
            )
        row_series_start.loc[index] = series_start
        anchor_index = anchor_rows.index[0]
        historical_index = group.index[group['t'] < series_start]
        broadcast_columns = [
            column for column in history_columns
            if group_modes[column] == 'backfill'
        ]
        if broadcast_columns:
            output.loc[historical_index, broadcast_columns] = output.loc[
                anchor_index, broadcast_columns
            ].to_numpy()
            group = output.loc[index].sort_values('t')
            if label['Scenario'] != 'Moderate':
                harmonized_backfill.append((
                    ('Moderate', *label_values[1:]),
                    historical_index,
                    broadcast_columns,
                ))
        # Years before a technology could be built get the ReEDS placeholder.
        # The cutoff is declared in config, and the write happens last so no
        # smoothing or dollar-year step can alter it.
        unavailable_columns = [
            column for column in history_columns
            if group_modes[column] == 'unavailable'
        ]
        if unavailable_columns:
            cutoff = int(unavailable_before[tech])
            unavailable_writes.append((group.index[group['t'] < cutoff], unavailable_columns))
        if method == 'selective':
            for column in columns:
                output.loc[group.index, column] = _selective_smooth_cost_values(
                    group['t'],
                    group[column],
                    series_start,
                    slope_change_threshold,
                    max_kink_years,
                    major_step_threshold,
                    group_modes[column],
                    future_treatments['smooth_projection_curve'],
                )
            continue

        anchor_rows = group.loc[group['t'] == anchor_year]
        target_rows = group.loc[group['t'] == target_year]
        if len(anchor_rows) != 1 or len(target_rows) != 1:
            raise ValueError(
                f"Cannot smooth {tech} series {label}: expected exactly one row "
                f"for anchor year {anchor_year} and target year {target_year}."
            )

        anchor_index = anchor_rows.index[0]
        target_index = target_rows.index[0]
        broadcast_columns = [
            column for column in columns
            if group_modes[column] == 'backfill'
        ]
        if broadcast_columns:
            historical_index = group.index[group['t'] <= anchor_year]
            output.loc[historical_index, broadcast_columns] = output.loc[
                anchor_index, broadcast_columns
            ].to_numpy()
        bridge_index = group.index[
            (group['t'] > anchor_year) & (group['t'] < target_year)
        ]
        for column in columns:
            anchor_value = float(output.at[anchor_index, column])
            target_value = float(output.at[target_index, column])
            bridge_years = output.loc[bridge_index, 't'].astype(float)
            output.loc[bridge_index, column] = anchor_value + (
                (target_value - anchor_value)
                * (bridge_years - anchor_year)
                / (target_year - anchor_year)
            )

    # Respect the published ATB trajectory when smoothing proposes only a
    # negligible future adjustment. Historical mode changes (including a full
    # backfill) are intentionally outside this filter.
    future_mask = output['t'] >= row_series_start
    candidate_values = output.loc[future_mask, columns]
    source_values = original_values.loc[future_mask, columns]
    relative_scale = source_values.abs().clip(lower=RELATIVE_SCALE_FLOOR)
    relative_adjustment = (
        (candidate_values - source_values).abs() / relative_scale
    )
    keep_original = relative_adjustment < minimum_adjustment_threshold
    output.loc[future_mask, columns] = candidate_values.mask(
        keep_original, source_values
    )
    # ATB gives no scenario before a series' first ATB year, so a backfilled
    # metric holds the Moderate values in every scenario until then.
    for moderate_key, rows, backfill_columns in harmonized_backfill:
        moderate_index = groups.get(moderate_key)
        if moderate_index is None and len(moderate_key) == 1:
            moderate_index = groups.get(moderate_key[0])
        if moderate_index is None or not len(rows):
            continue
        moderate = output.loc[moderate_index].set_index('t')
        output.loc[rows, backfill_columns] = moderate.loc[
            output.loc[rows, 't'], backfill_columns
        ].to_numpy()
    for rows, unavailable_columns in unavailable_writes:
        output.loc[rows, unavailable_columns] = unavailable_value

    return output.sort_index()

def format_continuous_battery(tech, settings, df):
    """
    function to format battery technology data

    Parameters
    ----------
    tech: str
        Technology key from settings (used for logging)
    settings: dict
        Parsed settings.yaml values (for expected column names)
    df: pd.DataFrame
        Input dataframe with columns that will be replaced by the battery cost fields (the function drops ['capcost', 'fom'] before merging)
    """
    from atb_workbook import extract_battery_costs
    workbook = settings['workbook_path']
    if not os.path.isfile(workbook):
        raise FileNotFoundError(f'Missing {workbook}; run scripts/future_atb_scraper.py.')
    battery_costs = extract_battery_costs(workbook)
    yearcols = [c for c in battery_costs.columns if c not in ('cost', 'Scenario')]
    battery_costs[yearcols] = battery_costs[yearcols].round(2)
    battery_costs.columns = [str(c) for c in battery_costs.columns]
    # reshape and format
    battery_costs = pd.melt(battery_costs, id_vars=['cost','Scenario'], var_name='t')
    battery_costs = battery_costs.pivot(index=['Scenario', 't'], columns='cost', values='value').reset_index().rename_axis(None, axis=1)
    battery_costs['t'] = pd.to_numeric(battery_costs['t'], errors='coerce').astype('Int64')
    # assign FOM (assumed to be 2.5% of capital costs)
    fom_mult = 0.025
    battery_costs['fom'] = battery_costs['capcost'] * fom_mult
    battery_costs['fom_energy'] = battery_costs['capcost_energy'] * fom_mult
    record_assigned(settings, tech, 'fom', 'fom_energy')
    battery_costs[['fom', 'fom_energy']] = battery_costs[
        ['fom', 'fom_energy']
    ].round(2)
    # merge with placeholder data and return
    df = df.drop(['capcost', 'fom'], axis=1).merge(battery_costs)
    # if rte is missing from the ATB data, assign 0.85 as the default value
    if 'rte' not in df.columns:
        print("Warning: 'Round-Trip Efficiency' not found in ATB data for battery. Assigning default rte = 0.85.")
        df['rte'] = 0.85
        record_assigned(settings, tech, 'rte')
    return df 

def add_csp_techs(tech, settings, df, techcol='i'):
    """
    function to create and append CSP tech types by scaling base tech values

    Parameters
    ----------
    tech: str
        Technology key in settings['techs']
    settings: dict
        Parsed settings.yaml values to determine index columns and cost column names
    df: pd.DataFrame
        Must include `techcol` and cost columns listed in settings['cost_cols'])
    techcol: str, optional
        Column name identifying the technology label in `df` (default 'i').
    """
    # load cost ratios for csp techs
    csp_ratios = load_csp_cost_ratios(settings)
    print("updating csp tech costs using the following ratios:")
    print(csp_ratios[['type','ratio']])

    # merge with data
    base_csp_tech = csp_ratios.loc[csp_ratios.base_tech==1, "type"].squeeze()
    if isinstance(base_csp_tech, pd.Series):
        raise ValueError("Multiple base csp techs specified in 'csp_cost_ratios.csv")
    
    # loop through non-base csp techs
    df_add_all = []
    for _,row in csp_ratios.loc[csp_ratios.base_tech==0].iterrows():
        print(f"...updating cost data for {row['type']} using multiplier of {row['ratio']}")
        # get data for baseline csp tech
        df_add = df.loc[df.type == base_csp_tech].copy()
        # update tech name
        df_add['type'] = row['type']
        # apply multiplier to cost fields
        df_add[settings['cost_cols']] *= row['ratio']
        # add to list
        df_add_all.append(df_add)
    
    # combine entries and merge with original data
    df_add_all = pd.concat(df_add_all)
    df_out = pd.concat([df, df_add_all])
    # drop duplicates. keep values added here since previous ones
    # come from the historic files and we want to preserve the newer ATB when available.
    tech_settings = settings['techs'][tech]
    df_out = df_out.drop_duplicates(subset=tech_settings['indexcols'], keep="last")
    others = ', '.join(csp_ratios.loc[csp_ratios.base_tech == 0, 'type'])
    record_adjusted(settings, tech, f"{others}: {base_csp_tech} x configuration ratio", *settings['cost_cols'])

    return df_out

def format_reeds_output(df, tech_settings):
    """
    function to apply the ReEDS output schema to a formatted scenario table

    ReEDS reads some plant characteristic files by column position rather than by
    column name, so those technologies declare an 'output_cols' mapping of
    internal column name -> ReEDS header in settings.yaml. Technologies without
    that mapping are written using the internal names in 'cols'.

    Parameters
    ----------
    df: pd.DataFrame
        Formatted single-scenario data using the internal column names
    tech_settings: dict
        Settings for the technology being written (settings['techs'][tech])
    """
    output_cols = tech_settings.get('output_cols')
    if not output_cols:
        return df
    missing_cols = [c for c in output_cols if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"The following columns are specified as 'output_cols' but are not in "
            f"the data: {missing_cols}. Please update your 'settings.yaml'."
        )
    dropped_cols = [c for c in df.columns if c not in output_cols]
    if dropped_cols:
        raise ValueError(
            f"'output_cols' does not cover every output column; missing "
            f"{dropped_cols}. Please update your 'settings.yaml'."
        )
    return df[list(output_cols)].rename(columns=output_cols)


def write_technology_outputs(
    tech_data,
    tech,
    settings,
    tech_settings,
    sensitivity_name,
    outfolder,
    filenames=None,
    output_label="",
):
    """Write one technology's scenario files using the ReEDS output schema."""
    tech_data = tech_data.copy()
    tech_data['Scenario'] = tech_data['Scenario'].str.lower()
    scenarios = list(tech_data['Scenario'].unique())
    if 'moderate' in scenarios:
        scenarios.insert(0, scenarios.pop(scenarios.index('moderate')))

    filename_root = tech_settings.get('reeds_name', tech)
    baseline = None
    written = []
    os.makedirs(outfolder, exist_ok=True)

    for scenario in scenarios:
        if sensitivity_name is not None:
            filename = (
                f"{filename_root}_ATB_{settings['atbyear']}_{scenario}_"
                f"{sensitivity_name}.csv"
            )
        else:
            filename = f"{filename_root}_ATB_{settings['atbyear']}_{scenario}.csv"

        check_columns(tech_data, tech_settings['cols'], 'cols', tech)
        scendata = tech_data.loc[
            tech_data.Scenario == scenario, tech_settings['cols']
        ]
        scendata = scendata.round(
            tech_settings.get('decimals', settings['decimals'])
        )
        scendata = scendata.sort_values(
            by=scendata.columns.to_list()
        ).reset_index(drop=True)

        if baseline is None:
            baseline = scendata.copy()
        elif scendata.equals(baseline):
            print(
                f"...{scenario} is identical to the {scenarios[0]} scenario, "
                "skipping."
            )
            continue

        scendata_out = format_reeds_output(scendata, tech_settings)
        label = f" {output_label}" if output_label else ""
        print(f"Saving{label} {filename}")
        scendata_out.to_csv(
            os.path.join(outfolder, filename),
            index=False,
            lineterminator=CSV_LINE_TERMINATOR,
        )
        written.append(filename)
        if filenames is not None:
            filenames.append(filename)

    return written


# list of supported custom functions to call from settings.yml
FUNCTION_MAPPING = {
    'normalize_cf': normalize_cf,
    'apply_offshore_cost_multipliers': apply_offshore_cost_multipliers,
    'add_csp_techs': add_csp_techs,
}


def process_tech_file(atb_data, tech, settings, filenames, dollaryear, deflator, sensitivity_name, outfolder, args):
    """
    function to format per-technology output files

    Parameters
    ----------
    atb_data: pd.DataFrame
        Technology-level data from the ATB flat file or workbook (see load_atb_data)
    tech: str
        Technology-specific key in settings['techs'] to process
    settings: dict
        Parsed settings.yaml values
    filenames: list
        List to which produced filenames will be appended.
    dollaryear: pd.Series
        Mapping of scenario -> dollar year
    deflator: pd.Series
        Mapping of dollar year -> deflator multiplier
    sensitivity_name: str or None
        Optional suffix added to output filenames for sensitivity runs
    outfolder: str
        Directory path where output CSVs will be written
    args: argparse.Namespace
        CLI arguments for debug mode and run options
    """
    # subset to relevant technology
    print(f"Processing {tech} file.")
    tech_settings = settings['techs'][tech]
    tech_data = atb_data.loc[atb_data['Technology'] == tech_settings['Technology']]
    # apply tech-specific subset_rows (Case, CRPYears)
    if 'subset_rows' in tech_settings:
        tech_data, _ = subset_atb_rows(technology_subset_rows(tech_settings), tech_data)
    else:
        raise ValueError(f"Missing 'subset_rows' for {tech} in settings.yaml")
    # get subtech(s), specified either as a dictionary or a single string
    if 'DisplayName' in tech_settings:
        if isinstance(tech_settings['DisplayName'], dict):
            tech_data = tech_data.loc[tech_data['DisplayName'].isin(tech_settings['DisplayName'].keys())]
            missing_subtechs = (
                set(tech_settings['DisplayName']) - set(tech_data['DisplayName'].unique())
            )
            tech_data = tech_data.replace({'DisplayName': tech_settings['DisplayName']})
            # verify all expected subtechs were found in the data
            if missing_subtechs:
                print(f"Warning: the following DisplayName(s) for {tech} were not found in the ATB subset: {sorted(missing_subtechs)}")
        else:
            print(f"Subsetting to {tech_settings['DisplayName']}")
            tech_data = tech_data.loc[tech_data['DisplayName'] == tech_settings['DisplayName']]
    if tech_data.empty:
        if args.debug:
            breakpoint()
        else:
            raise EmptyDataError(f"\n\nNo data found for {tech} in ATB data. Check file for values for specified subset_rows.")
    
    # add in columns as needed
    if 'addcols' in tech_settings:
        print(f"Adding columns {tech_settings['addcols']}")
        for col in tech_settings['addcols']:
            tech_data[col] = tech_settings['addcols'][col]
            if isinstance(tech_settings['addcols'][col], (int, float)):
                record_assigned(settings, tech, col)

    # rename columns as needed
    if 'renamecols' in tech_settings:
        print(f"Renaming columns {tech_settings['renamecols']}")
        tech_data = tech_data.rename(columns=tech_settings['renamecols'])

    # grab columns needed for this particular tech
    atb_params = [k for k, v in settings['param_names'].items() if v in tech_settings['cols']]
    tech_data_out = tech_data.loc[tech_data.Parameter.isin(atb_params)].copy()
    # check if empty    
    if tech_data_out.empty:
        raise EmptyDataError("\n\n"
                            "Dataframe is empty after subsetting; check 'param_names' in settings.yaml."
                            f"Current values: {settings['param_names']}"
        )
    # check columns and then pivot to wide format
    check_columns(tech_data_out, tech_settings['indexcols'], 'indexcols', tech)
    tech_data_out = tech_data_out.pivot(index=tech_settings['indexcols'], columns='Parameter', values='value')
    tech_data_out = tech_data_out.rename_axis(None, axis=1)
    # map parameters to new column names and format
    tech_data_out = tech_data_out.rename(columns=settings['param_names'])
    # convert numeric columns 
    tech_data_out = tech_data_out.apply(pd.to_numeric).reset_index()

    # if vom is missing in the input ATB data, assign zero
    if tech in zero_vom_techs and 'vom' not in tech_data_out.columns:
        print(f"Warning: 'Variable O&M' missing in ATB data for {tech}. Assigning vom = 0.0")
        tech_data_out['vom'] = 0.0
        record_assigned(settings, tech, 'vom')

    # if processing continuous battery techs update energy cost data
    if 'battery' in tech:
        tech_data_out = format_continuous_battery(tech, settings, tech_data_out)

    # Apply technology transformations to the current scraped projections first.
    # History is merged afterward so derived historic series are not overwritten.
    if 'functions' in tech_settings:
        for function_name in tech_settings['functions']:
            selected_function = FUNCTION_MAPPING.get(function_name.lower())
            if selected_function:
                print(f"Running {function_name}")
                tech_data_out = selected_function(tech, settings, tech_data_out)
            else:
                raise NameError(f"'{function_name}' is not a supported function. "
                                "Define and add to FUNCTION_MAPPING.")

    # Combine the current projections with the stable local historical baseline.
    tech_data_out = merge_historical_atb_data(
        tech_data_out, tech, settings, dollaryear, deflator
    )
    tech_data_unsmoothed = tech_data_out.copy()

    # This user-facing option is intentionally applied after history is merged,
    # so it can bridge the history/current-ATB boundary without changing the
    # versioned historical source files. It is disabled by default.
    tech_data_out = smooth_cost_curve(tech, settings, tech_data_out)
    from historical_data import apply_real_overlap
    tech_data_out = apply_real_overlap(tech_data_out, tech, settings, deflator)

    smoothing = settings['config']['processing'].get('smooth_cost_curves', {})
    baseline_directory = settings.get('unsmoothed_output_dir')
    if smoothing.get('enabled', False) and baseline_directory:
        baseline_folder = (
            baseline_directory
            if os.path.isabs(baseline_directory)
            else os.path.join(ATBDIR, baseline_directory)
        )
        write_technology_outputs(
            tech_data_unsmoothed,
            tech,
            settings,
            tech_settings,
            sensitivity_name,
            baseline_folder,
            output_label="temporary pre-smoothing",
        )
        # The comparison plots read this to label the values that are not plain ATB data.
        note = os.path.join(baseline_folder, 'pipeline_notes.json')
        notes = json.load(open(note)) if os.path.isfile(note) else {}
        notes[tech] = {'assigned': sorted(settings.get('assigned_metrics', {}).get(tech, [])),
                       'adjusted': settings.get('adjusted_metrics', {}).get(tech, {})}
        with open(note, 'w') as handle:
            json.dump(notes, handle, indent=1)

    write_technology_outputs(
        tech_data_out,
        tech,
        settings,
        tech_settings,
        sensitivity_name,
        outfolder,
        filenames=filenames,
    )

def update_dollaryear(settings, filenames, dollaryear):
    """
    function to create dollar year entries for new tech files

    Parameters
    ----------
    settings: dict
        Parsed settings['dollaryear'] value as the dollar year to assign to the new files
    filenames: list[str]
        Output filename produced by this run; strips the ".csv" suffix to derive Scenario names
    dollaryear: pd.Series
        Scenario -> Dollar.Year mapping (index=Scenario, name='Dollar.Year')
    """
    # strip .csv from filenames
    scennames = [f[:-4]  for f in filenames]
    # create new dollar year entries
    newdollaryear = pd.Series(data=[settings['dollaryear']] * len(scennames), index=scennames)
    # combine old and new and format for ReEDS
    newdollaryear = pd.concat([dollaryear, newdollaryear]).sort_index()
    # drop duplicates
    newdollaryear = newdollaryear[~newdollaryear.index.duplicated(keep='first')]
    newdollaryear.name = "Dollar.Year"
    newdollaryear.index.name = "Scenario"

    return newdollaryear

def get_financials(atb_data, settings, tech, financial_params, scenarios=["Moderate","*"]):
    """
    function to get full financial parameters for a specific technology

    Parameters
    ----------
    atb_data: pd.DataFrame
        ATB flat file data
    settings: dict
        Parsed 'decimals' and 'reeds_start_year' values
    tech: str
        ATB technology name to filter to
    financial_params: dict
        Mapping of ATB parameter name -> target column name for pivoting
    scenarios: list[str], optional
        List of scenario names to include (default ["Moderate","*"])
    """
    techfinancial = atb_data.loc[(atb_data.Technology == tech) 
                                & (atb_data.Scenario.isin(scenarios))
                                & (atb_data.Parameter.isin(financial_params))
                                ].copy()
    if techfinancial.empty:
        avail_params = atb_data.loc[(atb_data.Technology == tech) 
                                    & (atb_data.Scenario.isin(scenarios)), "Parameter"
                                    ].unique()
        raise EmptyDataError(f"Looking for the following financial parameters for {tech}:\n{list(financial_params.keys())}.\n"
                             f"Found the following parameters:\n{list(avail_params)}"
                             )
    techfinancial = techfinancial.rename(columns={"variable":"t"})
    # reorder columns
    techfinancial = techfinancial.pivot(index="t", columns='Parameter', values='value').rename(columns=financial_params)
    colorder = [v for k,v in financial_params.items()]
    # convert to numeric and round
    techfinancial = techfinancial[colorder].apply(pd.to_numeric).round(settings['decimals'])
    # reindindex to include years before atb
    atb_end_year = techfinancial.index.values.max()
    techfinancial = techfinancial.reindex(index=list(range(settings['reeds_start_year'],atb_end_year+1))).bfill().reset_index()

    return techfinancial

def update_financials(settings, atb_data, outfolder):
    """
    function to write updated system and tech financial outputs

    Parameters
    ----------
    settings: dict
        Expects keys such as 'atbyear', 'reedspath', 'wacc_base_tech', 'decimals', and tech-specific configs under settings['techs'])
    atb_data: pd.DataFrame
        ATB flat file data used to extract financial parameters and WACC
    outfolder: str
        Output directory path
    """
    print("Processing system financials.")

    financial_params = {
        'Interest Rate Nominal':'interest_rate_nom',
        'Rate of Return on Equity Nominal':'rroe_nom',
        'Debt Fraction':'debt_fraction',
        'Tax Rate (Federal and State)':'tax_rate'
    }

    ## system financial file
    # uses base tech specified in settings (typically natural gas)
    sysfinancial = get_financials(atb_data, settings, settings['wacc_base_tech'], financial_params)
    
    ## tech financials
    # get old tech financials file
    print("Processing tech financials.")
    prevyear = settings['atbyear']-1
    filename_old = f"financials_tech_ATB{prevyear}.csv"
    financials_old = pd.read_csv(os.path.join(settings['reedspath'], 'inputs', 'financials', filename_old))

    wacc = atb_data.loc[(atb_data['Parameter'] == "WACC Real") & (atb_data['Scenario'] == "Moderate"), ["Technology", "variable", "value"]]
    wacc = wacc.rename(columns={"variable": "t", "value":"wacc_real"})
    wacc['wacc_real'] = pd.to_numeric(wacc['wacc_real'])
    # use natural gas as baseline
    wacc_baseline = wacc.loc[wacc.Technology == settings['wacc_base_tech']]
    wacc_baseline = wacc_baseline.rename(columns={"wacc_real":"wacc_real_base"}).drop("Technology", axis=1)
    
    wacc = wacc.merge(wacc_baseline, on=['t'])
    # get financing difference relative to base
    wacc['finance_diff_real_update'] = wacc['wacc_real'] - wacc['wacc_real_base']

    # get WACC values for techs that were processed
    financials_update = []
    for tech in settings['techs']: 
        print(f"Loading financials for {tech}")

        # for batteries we need to calculate the WACC Real value
        if tech == "battery":
            # batteries are missing WACC, so need to get individual components and recalculate
            # since we don't have debt fraction for batteries we take the value from PV for now
            battery_params = financial_params.copy()
            battery_params.pop('Debt Fraction')
            battery_params.update({'Inflation Rate':'inflation_rate'})
            pv_param = {'Debt Fraction': financial_params['Debt Fraction']}
            battfinancial = get_financials(atb_data, settings, settings['techs'][tech]['Technology'], battery_params)
            pvfinancial = get_financials(atb_data, settings, settings['techs']['upv']['Technology'], pv_param)
            # merge and calculate WACC in two steps:
            # 1. WACC Nominal = Debt Fraction * Interest Rate Nominal * (1 - Tax Rate) + (1 - Debt Fraction) * Rate of Return
            # 2. WACC Real = (1 + WACC Nominal) / (1 + Inflation Rate) - 1
            wacc_tech = battfinancial.merge(pvfinancial)
            wacc_tech['wacc_nom'] = (wacc_tech['debt_fraction'] 
                                     * wacc_tech['interest_rate_nom'] 
                                     * (1 - wacc_tech['tax_rate']) 
                                     + (1 - wacc_tech['debt_fraction'])
                                     * wacc_tech['rroe_nom']
            )
            wacc_tech['wacc_real'] = (
                (1 + wacc_tech['wacc_nom']) / (1 + wacc_tech['inflation_rate']) - 1 
            ) 
            wacc_tech = wacc_tech.merge(wacc_baseline, on=['t'])
            wacc_tech['finance_diff_real_update'] = wacc_tech['wacc_real'] - wacc_tech['wacc_real_base']

        else:
            wacc_tech = wacc.loc[wacc.Technology == settings['techs'][tech]['Technology']].copy()

        if wacc_tech.empty:
            print(f"...no wacc found for {tech}, skipping.")
        else:
            # overwrite tech with new financial name if specified
            if 'financialname' in settings['techs'][tech]:
                wacc_tech['i'] = settings['techs'][tech]['financialname']
                wacc_tech = wacc_tech.drop_duplicates()
            # otherwise use exist tech name
            else:
                wacc_tech = wacc_tech.rename(columns={'Technology':'i'})
            # add to list of new financials to update
            financials_update.append(wacc_tech[['i', 't', 'finance_diff_real_update']])
            
    financials_update = pd.concat(financials_update)

    # merge with old file and rewrite new year values upto the max available ATB year
    max_atb_year = int(financials_update['t'].max())
    max_old_year = int(financials_old['t'].max())
    if max_atb_year > max_old_year:
        new_years = list(range(max_old_year + 1, max_atb_year + 1))
        # get unique (i, country) combinations from old file
        id_combos = financials_old[['i', 'country']].drop_duplicates()
        # create new rows for each (i, country) × new year
        new_rows = id_combos.merge(pd.DataFrame({'t': new_years}), how='cross')
        # merge old file's non-year columns onto new rows (forward-fill from last known year)
        last_year_vals = financials_old.loc[financials_old['t'] == max_old_year].drop('t', axis=1)
        new_rows = new_rows.merge(last_year_vals, on=['i', 'country'], how='left')
        financials_old = pd.concat([financials_old, new_rows], ignore_index=True)
    financials_out = financials_old.merge(financials_update, on=['i', 't'], how='left')
    # fill forward by country and tech to create values for pre-ATB years
    financials_out['finance_diff_real_update'] = financials_out.groupby(['i','country'])['finance_diff_real_update'].bfill()
    
    # update relevant techs while leaving others in place
    financials_out['finance_diff_real'] = np.where(financials_out['finance_diff_real_update'].isna(), 
                                                   financials_out['finance_diff_real'], 
                                                   financials_out['finance_diff_real_update'].round(settings['decimals'])
                                                   )

    # write system and tech financial files
    sysfile_new = f"financials_sys_ATB{settings['atbyear']}.csv"
    sysfinancial.to_csv(
        os.path.join(outfolder, sysfile_new), index=False,
        lineterminator=CSV_LINE_TERMINATOR,
    )

    techfile_new = f"financials_tech_ATB{settings['atbyear']}.csv"
    financials_out = financials_out[financials_old.columns]
    financials_out.to_csv(
        os.path.join(outfolder, techfile_new), index=False,
        lineterminator=CSV_LINE_TERMINATOR,
    )

    return sysfile_new, techfile_new

#%% ===========================================================================
### --- Main ---
### ===========================================================================
def main(args):    
    """Format the requested technologies into ReEDS input files and copy them to ReEDS when configured."""
    settings = load_processing_settings(args.config)
    settings['unsmoothed_output_dir'] = getattr(
        args, 'unsmoothed_output_dir', None
    )
    processing = settings['config']['processing']
    outfolder = settings['output_dir']
    args.skip_costs = args.skip_costs or not processing.get('update_costs', True)
    should_update_financials = processing.get('update_financials', True)
    if args.sensitivity_name is None:
        args.sensitivity_name = processing.get('sensitivity_name')

    smoothing = processing.get('smooth_cost_curves', {})
    if smoothing.get('enabled', False):
        unknown_smoothing_techs = [
            tech for tech in smoothing.get('technologies', {})
            if tech not in settings['techs']
        ]
        if unknown_smoothing_techs:
            raise ValueError(
                "Unknown technologies in processing.smooth_cost_curves: "
                f"{unknown_smoothing_techs}"
            )
        baseline_directory = settings.get('unsmoothed_output_dir')
        if baseline_directory:
            baseline_folder = (
                baseline_directory
                if os.path.isabs(baseline_directory)
                else os.path.join(ATBDIR, baseline_directory)
            )
            os.makedirs(baseline_folder, exist_ok=True)
            year_marker = f"_ATB_{settings['atbyear']}_"
            for filename in os.listdir(baseline_folder):
                if year_marker in filename and filename.endswith('.csv'):
                    os.remove(os.path.join(baseline_folder, filename))

    # if output folder does not exist, create it
    os.makedirs(outfolder, exist_ok=True)
    
    # get list of techs to process
    configured_techs = processing.get('technologies', 'all')
    requested_techs = args.techs if args.techs is not None else configured_techs
    if requested_techs == 'all' or requested_techs == ['all']:
        techs_to_run = list(settings['techs'].keys())
    else: 
        techs_to_run = requested_techs if isinstance(requested_techs, list) else [requested_techs]
        missing_techs = [t for t in techs_to_run if t not in settings['techs']]
        if missing_techs:
            raise ValueError(f"The following technologies are not in settings['techs']: {missing_techs}")
    
    # check if ReEDS repo is correctly specified
    if not os.path.isdir(settings['reedspath']):
        raise FileNotFoundError(f"Could not find '{settings['reedspath']}'; check config.yaml.")
    
    # load dollaryear file in ReEDS
    dollaryear = pd.read_csv(os.path.join(settings['reedspath'], 'inputs', 'plant_characteristics', 'dollaryear.csv'), 
                             index_col='Scenario').squeeze()
    deflator = pd.read_csv(os.path.join(settings['reedspath'], 'inputs', 'financials', 'deflator.csv'), 
                           index_col='*Dollar.Year').squeeze()
    if not args.skip_costs:
        from historical_data import load_history
        for kind in ('real', 'reeds_baseline'):
            load_history(settings, kind)
    # load ATB data from the configured source of each technology
    atb_data = load_atb_data(settings, args, techs_to_run)

    ## process technology files
    filenames = []
    if args.skip_costs:
        print("Skipping cost files.")
    else:
        print("---------------------")
        for tech in techs_to_run:    
            process_tech_file(atb_data, tech, settings, filenames, 
                            dollaryear, deflator, args.sensitivity_name, outfolder, args)
            print("---------------------")
        # update dollaryear file
        newdollaryear = update_dollaryear(settings, filenames, dollaryear)
    
    ## update financials file
    if should_update_financials:
        sysfinancialfile, techfinancialfile = update_financials(settings, atb_data, outfolder)
    else:
        print("Skipping financials (processing.update_financials is false).")

    ## copy new files to ReEDS
    if settings['copy_to_reeds']:

        if not args.skip_costs:
            # copy tech files
            for f in filenames:
                shutil.copy(os.path.join(outfolder,f), os.path.join(settings['reedspath'],'inputs','plant_characteristics',f))
            # update dollaryear file for tech files
            newdollaryear.to_csv(
                os.path.join(settings['reedspath'],'inputs','plant_characteristics','dollaryear.csv'),
                index=True, lineterminator=CSV_LINE_TERMINATOR,
            )
        
        # copy financial files
        if should_update_financials:
            shutil.copy(os.path.join(outfolder,sysfinancialfile), os.path.join(settings['reedspath'],'inputs','financials',sysfinancialfile))
            shutil.copy(os.path.join(outfolder,techfinancialfile), os.path.join(settings['reedspath'],'inputs','financials',techfinancialfile))


if __name__ == "__main__":
    print("Processing ATB files")
    parser = argparse.ArgumentParser(description="Generate ATB files.")
    parser.add_argument('--config', help='path to config.yaml (default: ../config.yaml)')
    parser.add_argument('--techs', '-t', nargs='+', default=None,
                    help='one or more techs; defaults to processing.technologies in config.yaml')
    parser.add_argument('--sensitivity_name', '-s', type=str, 
                    help='suffix to append to file name for sensitivities')
    parser.add_argument('--skip_costs', '-c', action="store_true",
                    help='skip updating cost files for this run')
    parser.add_argument('--debug', '-d', action="store_true",
                    help='option to run in debug mode')
    parser.add_argument(
        '--unsmoothed-output-dir',
        help=(
            'temporary directory for pre-smoothing outputs used by the '
            'comparison stage'
        ),
    )
    args = parser.parse_args()
    main(args)
