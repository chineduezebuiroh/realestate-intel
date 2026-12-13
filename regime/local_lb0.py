"""Experimental L-B0: isolated inputs and configuration over shared mechanics."""
from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import duckdb
import numpy as np
import pandas as pd

from regime._00_config_loader import RegimeConfig, load_regime_config, validate_regime_config
from regime._01_feature_engine import build_canonical_source_metrics_with_lineage, build_feature_matrix_with_lineage
from regime._02_feature_normalizer import normalize_features
from regime._03_metric_scorer import score_metrics
from regime._04_asof_aligner import align_metric_scores_asof
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.artifacts import RegimeArtifactStore
from regime.canonical_metrics import resolve_canonical_metrics
from regime.serving_input import sha256_file

MODEL = 'local_lb0_v1'
CONFIG_DIR = Path('config/local_lb0')
GEO_MANIFEST = Path('config/geo_manifest.generated.csv')
CONFIG_FILES = [CONFIG_DIR / x for x in ('feature_registry.csv', 'metric_dimension_registry.csv', 'axis_registry.csv')]
CONFIG_FILES += [Path('config/source_metric_registry.csv'), CONFIG_DIR / 'normalization_registry.csv', GEO_MANIFEST]


def load_local_config() -> RegimeConfig:
    source_metrics = pd.read_csv('config/source_metric_registry.csv', dtype=str).fillna('')
    frames = [pd.read_csv(p, dtype=str).fillna('') for p in CONFIG_FILES[:3]]
    config = RegimeConfig(source_metrics, *frames)
    validate_regime_config(config)
    return config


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


def run_local_lb0(*, db_path, expected_sha256, run_id, artifact_root):
    config = load_local_config()
    eligible, source, db_hash = load_local_input(db_path, expected_sha256, config)
    hashes = {str(p): sha256_file(p) for p in CONFIG_FILES}
    git_sha = subprocess.run(['git', 'rev-parse', 'HEAD'], capture_output=True, text=True, check=True).stdout.strip()
    git_dirty = bool(subprocess.run(['git', 'status', '--porcelain'], capture_output=True, text=True, check=True).stdout.strip())
    store = RegimeArtifactStore(artifact_root)
    store.initialize_run(run_id, experiment_id=MODEL, metadata={
        'model_id': MODEL, 'experimental': True, 'input_adapter_version': 'local_lb0_serving_v1',
        'serving_db_path': str(db_path), 'serving_db_sha256': db_hash,
        'expected_serving_db_sha256': expected_sha256.lower(), 'config_hashes': hashes,
        'property_type_id': 'all', 'geography_level': 'zip', 'git_sha': git_sha,
        'git_worktree_dirty': git_dirty, 'python_version': sys.version,
        'pandas_version': pd.__version__, 'duckdb_version': duckdb.__version__,
    })
    try:
        def save(name, frame):
            store.write_dataframe(run_id, name, frame)
            return frame
        save('eligible_geographies', eligible)
        source, lineage = build_canonical_source_metrics_with_lineage(config=config, serving_observations=source)
        save('source_metrics', source)
        features, lineage = build_feature_matrix_with_lineage(config=config, canonical_observations=source, derived_metric_lineage=lineage)
        save('features', features)
        normalized = save('normalized_features', normalize_features(features, config=config, normalization_path=CONFIG_DIR / 'normalization_registry.csv'))
        metrics = save('metric_scores', score_metrics(normalized, config=config))
        aligned = save('aligned_metric_scores', align_metric_scores_asof(metrics, local_geo_ids=set(eligible.geo_id)))
        dimensions = save('dimension_scores', score_dimensions(aligned, config=config, model='local'))
        axes = save('axis_scores', score_axes(dimensions, config=config))
        coordinates = save('coordinates', build_coordinates(axes))
        geometry = save('geometry', assign_geometry(coordinates))
        save('regime_assignments', assign_regimes(geometry, regime_type='local'))
        check = store.verify_run(run_id)
        if check.empty or not check['exists'].all() or not check['hash_matches'].all():
            raise RuntimeError('Artifact verification failed')
        store.update_manifest(run_id, status='complete')
        return store.read_manifest(run_id)
    except Exception as exc:
        store.update_manifest(run_id, status='failed', metadata_updates={'error_type': type(exc).__name__, 'error_message': str(exc)})
        raise
