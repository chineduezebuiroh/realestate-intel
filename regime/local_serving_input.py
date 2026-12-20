"""Verified Local ZIP serving-input adapter."""
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
from regime._00_config_loader import RegimeConfig
from regime.canonical_metrics import resolve_canonical_metrics
from regime.serving_input import sha256_file
GEO_MANIFEST=Path('config/geo_manifest.generated.csv')

def load_local_input(db_path: str | Path, expected_sha256: str, config: RegimeConfig):
    path = Path(db_path)
    actual = sha256_file(path)
    if len(expected_sha256) != 64 or actual != expected_sha256.lower():
        raise ValueError('Serving database SHA256 mismatch')
    geo = pd.read_csv(GEO_MANIFEST, dtype=str).fillna('')
    eligible = geo[geo.level.eq('zip') & geo.include_redfin.isin(['1', 'true', 'True'])][['geo_slug', 'geo_name']].rename(columns={'geo_slug': 'geo_id'})
    if eligible.geo_id.duplicated().any():
        raise ValueError('Duplicate local geography identity')
    with duckdb.connect(str(path), read_only=True) as con:
        columns = {row[0] for row in con.execute('DESCRIBE fact_timeseries').fetchall()}
        needed = {'geo_id', 'date', 'source_id', 'metric_id', 'value', 'property_type_id'}
        if not needed <= columns:
            raise ValueError('Local input requires aggregate property-type identity')
        con.register('eligible_local_geos', eligible)
        facts = con.execute("""SELECT f.geo_id, f.date, f.source_id, f.metric_id, f.value
            FROM fact_timeseries f JOIN eligible_local_geos g ON f.geo_id=g.geo_id
            WHERE f.property_type_id='all'""").fetchdf()
    if sha256_file(path) != actual:
        raise ValueError('Serving database changed during input read')
    mapping = config.source_metrics.merge(config.metric_dimensions[['metric_key', 'canonical_metric_key']], on='metric_key')
    keys = set(zip(mapping.source_id, mapping.metric_id))
    known = pd.Series([tuple(x) in keys for x in facts[['source_id', 'metric_id']].itertuples(index=False, name=None)], index=facts.index, dtype=bool)
    facts = facts.loc[known].copy()
    if facts.empty:
        raise ValueError('No eligible aggregate Local scoring observations')
    if facts.duplicated(['geo_id', 'date', 'metric_id']).any():
        raise ValueError('Duplicate local canonical fact key')
    facts['date'] = pd.to_datetime(facts.date, errors='coerce')
    facts['value'] = pd.to_numeric(facts.value, errors='coerce')
    if facts.date.isna().any() or not np.isfinite(facts.value).all():
        raise ValueError('Invalid local date/value')
    raw = facts.merge(mapping[['source_id', 'metric_id', 'metric_key']], on=['source_id', 'metric_id'], validate='many_to_one')
    canonical = resolve_canonical_metrics(raw[['geo_id', 'date', 'metric_key', 'value']], config)
    canonical = canonical.rename(columns={'source_metric_key':'metric_origin'})
    expected = set(config.metric_dimensions.canonical_metric_key)
    if expected - set(canonical.canonical_metric_key):
        raise ValueError('Required Local scoring inputs missing: ' + str(sorted(expected - set(canonical.canonical_metric_key))))
    return eligible, canonical, actual
