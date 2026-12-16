"""Experimental Local input composition; never mutate the frozen database."""
from __future__ import annotations

import re
from pathlib import Path
import pandas as pd

from regime.local_lb0 import load_local_config, load_local_input
from regime.derived_metrics import build_derived_metrics_with_lineage
from sources.census_acs.local_zcta import EVIDENCE_SHA256, MAPPING_VERSION, native_id


def compose_local_acs5(db_path: Path, expected_sha256: str, observations: pd.DataFrame,
                       relationships: list[dict], *, mapping_sha256: str):
    """Compose explicit native ACS5 facts with L-B0 Redfin observations in memory.

    The caller is responsible for verifying the immutable artifact and mapping
    approval. The result carries both native and target geography identities.
    """
    if not re.fullmatch(r'[0-9a-f]{64}', mapping_sha256): raise ValueError('mapping digest required')
    eligible, baseline, actual = load_local_input(db_path, expected_sha256, load_local_config())
    allowed = set(eligible.geo_id); keys = set(); selected = []
    for m in relationships:
        year = m['acs_vintage']; code = m['zcta']; key = (m['zip_geo_id'], year)
        if (key in keys or m['zip_geo_id'] not in allowed or m['zcta_geo_id'] != native_id(code, year)
                or m['mapping_version'] != MAPPING_VERSION or m.get('geography_vintage') != (2010 if year <= 2020 else 2020)
                or m.get('reviewer_disposition') != 'approved' or not m.get('reviewer')
                or m.get('evidence_sha256') != EVIDENCE_SHA256 or m.get('zip5') != code):
            raise ValueError('invalid or unapproved experimental mapping')
        keys.add(key); selected.append(m)
    required = {'geo_id','metric_id','date','value','source_id','property_type_id'}
    if not required <= set(observations.columns): raise ValueError('missing native ACS columns')
    o = observations[list(required)].copy(); o['date'] = pd.to_datetime(o.date, errors='raise')
    if not o.source_id.eq('census_acs5').all() or not o.property_type_id.eq('all').all(): raise ValueError('invalid physical source')
    metric_map = {'census_acs5_pop_total': 'population', 'census_acs5_median_household_income': 'median_household_income'}
    if not set(o.metric_id) <= set(metric_map) or o.duplicated(['geo_id','metric_id','date']).any(): raise ValueError('unknown or duplicate physical ACS observation')
    if not o.value.map(lambda x: pd.notna(x) and float(x) >= 0 and __import__('math').isfinite(float(x))).all(): raise ValueError('invalid physical value')
    maps = pd.DataFrame(selected)
    if maps.empty:
        return eligible, baseline, pd.DataFrame(), pd.DataFrame(), actual
    o['acs_vintage'] = o.date.dt.year
    o = o.merge(maps, left_on=['geo_id','acs_vintage'], right_on=['zcta_geo_id','acs_vintage'], how='inner', validate='many_to_many')
    if not (o.date.dt.month.eq(12) & o.date.dt.day.eq(31)).all(): raise ValueError('ACS observation date mismatch')
    o['canonical_metric_key'] = o.metric_id.map(metric_map)
    o['metric_origin'] = o.metric_id
    o['native_geo_id'] = o.geo_id; o['geo_id'] = o.zip_geo_id
    if o.duplicated(['geo_id','date','canonical_metric_key']).any(): raise ValueError('duplicate Local ACS identity')
    canonical = o[['geo_id','date','canonical_metric_key','value','metric_origin']]
    combined = pd.concat([baseline, canonical], ignore_index=True)
    if combined.duplicated(['geo_id','date','canonical_metric_key']).any(): raise ValueError('duplicate composed input')
    # The only monthly input supplied here is Local Redfin; national mortgage,
    # parent data and permit observations cannot enter the derivation.
    derived, lineage = build_derived_metrics_with_lineage(combined)
    if not set(derived.canonical_metric_key) <= {'price_to_income'}: raise ValueError('unsupported derived input')
    source_lineage = o[['geo_id','date','canonical_metric_key','native_geo_id','zcta','acs_vintage','geography_vintage','mapping_version']].copy()
    source_lineage['mapping_sha256'] = mapping_sha256
    source_lineage['income_dollar_year'] = source_lineage.acs_vintage.where(source_lineage.canonical_metric_key.eq('median_household_income'))
    return eligible, combined, derived, (source_lineage, lineage), actual


def compose_verified_local_acs5(db_path: Path, expected_sha256: str, artifact_path: Path,
                                expected_artifact_id: str, mapping_path: Path, expected_mapping_sha256: str):
    """Verify the source artifact and approved immutable mapping before composition."""
    import json
    from core.source_artifacts.hashing import sha256_file, sha256_json
    from core.source_artifacts.models import REFRESH_VERSION
    from core.source_artifacts.validation import validate_artifact
    if expected_sha256.lower() != '2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c': raise ValueError('frozen August R3 SHA256 required')
    if sha256_file(mapping_path) != expected_mapping_sha256: raise ValueError('mapping SHA256 mismatch')
    mappings = json.loads(mapping_path.read_text(encoding='utf-8'))
    if not isinstance(mappings, list): raise ValueError('mapping must be a reviewed list')
    checked = validate_artifact(artifact_path, expected_source_id='census_acs5')
    manifest = checked['manifest']
    if (manifest['artifact_id'] != expected_artifact_id
            or manifest.get('source_contract_version') != 'experimental_acs5_zcta_supplement_v1'
            or manifest.get('identity_context', {}).get('mapping_sha256') != expected_mapping_sha256
            or not manifest.get('identity_context', {}).get('experimental')):
        raise ValueError('supplement artifact identity mismatch')
    if not manifest.get('lineage_filename'): raise ValueError('supplement provenance missing')
    identity = {k: manifest[k] for k in ('source_id','provider_release_id','target_month','revision','data_sha256','lineage_sha256','schema_version','config_hashes','source_contract_version','identity_context')}
    identity['refresh_contract'] = REFRESH_VERSION
    content_hash = sha256_json(identity)
    if manifest['artifact_content_hash'] != content_hash or not expected_artifact_id.endswith(content_hash[:16]): raise ValueError('supplement content identity mismatch')
    lineage = manifest.get('raw_source_lineage') or {}
    if (manifest['identity_context'].get('evidence_sha256') != EVIDENCE_SHA256
            or sha256_json(lineage.get('responses')) != manifest['identity_context'].get('snapshot_sha256')
            or manifest['source_request_identity'] != manifest['identity_context'].get('snapshot_sha256')):
        raise ValueError('supplement snapshot identity mismatch')
    data = pd.read_parquet(artifact_path / 'data.parquet')
    return compose_local_acs5(db_path, expected_sha256, data, mappings, mapping_sha256=expected_mapping_sha256)
