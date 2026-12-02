"""Read prepared history without accessing scraped historical inputs."""

import numpy as np
import pandas as pd

from atb_config import resolve_atb_path


MONETARY = {'capcost', 'capcost_energy', 'fom', 'fom_energy', 'vom'}
UNITS = {'capcost': 'USD/kW', 'capcost_energy': 'USD/kWh',
         'fom': 'USD/kW-yr', 'fom_energy': 'USD/kWh-yr',
         'vom': 'USD/MWh', 'heatrate': 'MMBtu/MWh',
         'cf_improvement': 'fraction', 'rte': 'fraction'}
# Columns of the two committed history tables; KEYS identify one row.
KEYS = {'real': ['technology', 'series', 'metric', 'year'],
        'reeds_baseline': ['technology', 'series', 'scenario', 'metric', 'year']}
COLUMNS = {'real': [*KEYS['real'], 'value', 'unit', 'dollar_year',
                    'source_type', 'source_file', 'method', 'cost_scope'],
           'reeds_baseline': [*KEYS['reeds_baseline'], 'value', 'unit', 'dollar_year', 'source_file']}


def identity_column(tech_settings):
    """Return the column naming a technology's series (i, type, or turbine); None when it has one series."""
    return next((c for c in ('i', 'type', 'turbine') if c in tech_settings['indexcols']), None)


def load_history(settings, kind):
    """Read and validate one history table (real or reeds_baseline) once per run."""
    cache = settings.setdefault('_prepared_history', {})
    if kind not in cache:
        config = settings['config']['historical_data']
        path = resolve_atb_path(config['directory']) / config[f'{kind}_filename']
        if not path.is_file():
            raise FileNotFoundError(f'Missing {path}; run scripts/historical_data_scraper.py.')
        data = pd.read_csv(path, keep_default_na=False)
        if set(COLUMNS[kind]) - set(data):
            raise ValueError(f'Missing history columns in {path}: {set(COLUMNS[kind]) - set(data)}')
        if data.duplicated(KEYS[kind]).any() or not np.isfinite(data.value).all():
            raise ValueError(f'Duplicate or nonfinite history values in {path}')
        if (data.value < 0).any():
            raise ValueError(f'Negative history values in {path}')
        if kind == 'real':
            fractions = data.loc[data.metric.isin(['cf_improvement', 'rte'])]
            if not fractions.unit.eq('fraction').all() or not fractions.value.between(0, 1).all():
                raise ValueError(f'Invalid capacity-factor or efficiency fractions in {path}')
        monetary = data.unit.str.startswith('USD/')
        if pd.to_numeric(data.loc[monetary, 'dollar_year'], errors='coerce').isna().any():
            raise ValueError(f'Monetary history requires a dollar year in {path}')
        provenance = ['source_type', 'source_file', 'method'] if kind == 'real' else ['source_file']
        if data[provenance].eq('').any().any():
            raise ValueError(f'Incomplete history provenance in {path}')
        cache[kind] = data
    return cache[kind]


def select_history(settings, kind, tech, series, metric):
    """Return one series' prepared rows for a metric, sorted by year.

    A technology with a single modeled series stores it as ``*`` (upv,
    wind-ons), so a series name with no rows of its own falls back to ``*``.
    """
    data = load_history(settings, kind)
    data = data.loc[data.technology.eq(tech) & data.metric.eq(metric)]
    selected = data.loc[data.series.eq(str(series))]
    if selected.empty:
        selected = data.loc[data.series.eq('*')]
    return selected.sort_values('year')


def converted_values(data, dollar_year, deflator):
    """Return the rows' values with monetary ones converted to ``dollar_year``."""
    values = data.value.astype(float).copy()
    monetary = data.unit.str.startswith('USD/')
    years = pd.to_numeric(data.loc[monetary, 'dollar_year']).astype(int)
    factors = years.map(deflator) / deflator[int(dollar_year)]
    if factors.isna().any():
        raise ValueError('A historical dollar year is absent from the ReEDS deflator.')
    values.loc[monetary] *= factors
    return values


def reeds_baseline_history(settings, tech, scenario, deflator):
    """Return the ReEDS baseline curves of one technology and scenario as a wide frame."""
    data = load_history(settings, 'reeds_baseline')
    data = data.loc[data.technology.eq(tech) & data.scenario.eq(str(scenario))].copy()
    if data.empty:
        raise ValueError(f'Missing prepared ReEDS baseline for {tech}/{scenario}')
    # A technology split by sub-technology writes only the series config.yaml lists under future_data.
    listed = (settings['config']['processing'].get('smooth_cost_curves', {})
              .get('technologies', {}).get(tech) or {}).get('future_data')
    if isinstance(listed, dict):
        dropped = sorted(set(data.series) - set(listed))
        if dropped:
            print(f"{tech}: ReEDS baseline series not listed in config.yaml are not written: {dropped}")
        data = data.loc[data.series.isin(listed)].copy()
    data['value'] = converted_values(data, settings['history_dollar_year'], deflator)
    frame = data.pivot(index=['series', 'year'], columns='metric', values='value').reset_index()
    identity = identity_column(settings['techs'][tech])
    frame = frame.rename(columns={'year': 't', **({'series': identity} if identity else {})})
    return frame[settings['techs'][tech]['cols']]


def apply_history(frame, tech, settings, deflator):
    """Fill the years before each series' first projection year for real and indexed metrics."""
    from generate_atb_files import _historical_mode_for_metric, _technology_smoothing_config

    smoothing = _technology_smoothing_config(tech, settings)
    if smoothing is None:
        return frame
    modes = smoothing['historical_data']
    tech_settings = settings['techs'][tech]
    ids = [c for c in tech_settings['indexcols'] if c not in ('Scenario', 't')]
    identity = identity_column(tech_settings)
    result = frame.copy()
    for keys, group in frame.groupby(['Scenario', *ids], dropna=False):
        keys = keys if isinstance(keys, tuple) else (keys,)
        labels = dict(zip(['Scenario', *ids], keys))
        boundary = settings['atb_series_start'][tech].get(keys, smoothing['projection_start_year'])
        history = group.index[group.t.lt(boundary)]
        series = labels.get(identity, '*')
        for metric in modes:
            mode = _historical_mode_for_metric(modes, metric, labels.get(tech_settings.get('history_class_column')))
            if not len(history):
                continue
            if mode == 'indexed':
                # ATB supplies the level at the reference year; the observed
                # series supplies only how it moved relative to that year.
                index = select_history(settings, 'real', tech, series, f'{metric}_index')
                reference_year = int(settings['config']['processing']['smooth_cost_curves']['index_reference_year'])
                anchor = group.loc[group.t.eq(reference_year), metric]
                if index.empty or len(anchor) != 1 or reference_year < boundary:
                    raise ValueError(f'Cannot index {tech}/{series}/{metric} at {reference_year}')
                # The index past its last observation is horizontal, so the
                # reference value clamps rather than requiring a prepared row.
                index_years = index.year.to_numpy(float)
                index_values = index.value.to_numpy(float)
                base = float(np.interp(reference_year, index_years, index_values))
                ratio = np.interp(group.loc[history, 't'], index_years, index_values) / base
                result.loc[history, metric] = float(anchor.iloc[0]) * ratio
                continue
            if mode != 'real':
                continue
            data = select_history(settings, 'real', tech, series, metric)
            # Drop the years carried flat past the last observation so the
            # bridge below runs from that observation to the projection.
            anchors = data.loc[data.source_type.isin(['real', 'calculated'])]
            if not anchors.empty:
                data = data.loc[data.year.le(anchors.year.max())]
            if data.empty:
                raise ValueError(f'No prepared real history for {tech}/{series}/{metric}')
            values = converted_values(data, settings['dollaryear'], deflator).to_numpy()
            if metric == 'cf_improvement':
                reference = settings['cf_normalization_bases'][tech]
                reference = reference[series] if isinstance(reference, dict) else reference
                values /= reference
            anchor_years = data.year.to_numpy(dtype=float)
            anchor_values = np.asarray(values, dtype=float)
            order = np.argsort(anchor_years)
            anchor_years, anchor_values = anchor_years[order], anchor_values[order]
            # Bridge the years between the last history anchor and the first
            # projection year: ATB omits some technologies (nuclear, floating
            # offshore) until 2030, and clamping would hold the last anchor flat
            # for years and then step. Interpolate toward the projection instead.
            # One-sided gaps (years before the first anchor) still clamp.
            projection = group.loc[group.t.eq(boundary), metric]
            if len(projection) == 1 and anchor_years[-1] < boundary:
                anchor_years = np.append(anchor_years, float(boundary))
                anchor_values = np.append(anchor_values, float(projection.iloc[0]))
            result.loc[history, metric] = np.interp(
                group.loc[history, 't'], anchor_years, anchor_values
            )
    return result


def apply_real_overlap(frame, tech, settings, deflator):
    """Use available real anchors through the release year, after smoothing."""
    from generate_atb_files import _historical_mode_for_metric, _technology_smoothing_config

    smoothing = _technology_smoothing_config(tech, settings)
    if not smoothing or not smoothing.get('fill_atbstartyear2atbyear_with_real', False):
        return frame
    config = settings['techs'][tech]
    ids = [c for c in config['indexcols'] if c not in ('Scenario', 't')]
    identity = identity_column(config)
    result = frame.copy()
    for keys, group in frame.groupby(['Scenario', *ids], dropna=False):
        keys = keys if isinstance(keys, tuple) else (keys,)
        labels = dict(zip(['Scenario', *ids], keys))
        boundary = settings['atb_series_start'][tech].get(keys, smoothing['projection_start_year'])
        series = labels.get(identity, '*')
        for metric in smoothing['historical_data']:
            if _historical_mode_for_metric(smoothing['historical_data'], metric,
                                           labels.get(config.get('history_class_column'))) != 'real':
                continue
            data = select_history(settings, 'real', tech, series, metric)
            anchors = data.loc[data.source_type.isin(['real', 'calculated'])
                               & data.year.between(boundary, settings['atbyear'])]
            if anchors.empty:
                continue
            # Years between real anchors follow the prepared straight-line fill,
            # never ATB; ATB resumes only after the last anchor.
            data = data.loc[data.year.between(boundary, anchors.year.max())]
            values = converted_values(data, settings['dollaryear'], deflator)
            if metric == 'cf_improvement':
                reference = settings['cf_normalization_bases'][tech]
                values /= reference[series] if isinstance(reference, dict) else reference
            by_year = pd.Series(values.to_numpy(), index=data.year)
            index = group.index[group.t.isin(by_year.index)]
            result.loc[index, metric] = group.loc[index, 't'].map(by_year)
    return result
