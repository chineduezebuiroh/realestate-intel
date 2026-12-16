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
    # Do not carry 2010-basis ACS values into the 2020-basis regime, including
    # a ZIP whose last native ZCTA observation was discontinued after 2020.
    income = lineage[lineage.component_metric_key.eq('median_household_income')].copy()
    if not income.empty:
        source_year = pd.to_datetime(income.component_source_date).dt.year
        target_year = pd.to_datetime(income.date).dt.year
        invalid = income[(source_year <= 2020) & (target_year >= 2021)]
        bad = set(zip(invalid.geo_id, pd.to_datetime(invalid.date), invalid.derived_metric_key))
        derived = derived[[ (g, pd.Timestamp(d), k) not in bad for g,d,k in zip(derived.geo_id,derived.date,derived.canonical_metric_key) ]].copy()
        lineage = lineage[[ (g, pd.Timestamp(d), k) not in bad for g,d,k in zip(lineage.geo_id,lineage.date,lineage.derived_metric_key) ]].copy()
    source_lineage = o[['geo_id','date','canonical_metric_key','native_geo_id','zcta','acs_vintage','geography_vintage','mapping_version']].copy()
    source_lineage['continuity_status'] = o.get('continuity_status', pd.Series('unverified', index=o.index)).fillna('unverified')
    source_lineage['mapping_sha256'] = mapping_sha256
    source_lineage['income_dollar_year'] = source_lineage.acs_vintage.where(source_lineage.canonical_metric_key.eq('median_household_income'))
    return eligible, combined, derived, (source_lineage, lineage), actual


def _verify_experimental_artifact(artifact_path, expected_artifact_id, expected_mapping_sha256):
    from core.source_artifacts.hashing import sha256_json
    from core.source_artifacts.models import REFRESH_VERSION
    from core.source_artifacts.validation import validate_artifact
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
    return manifest


def _verified_mapping(db_hash, mapping_path, mapping_hash):
    import json
    from core.source_artifacts.hashing import sha256_file
    if db_hash.lower() != '2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c': raise ValueError('frozen August R3 SHA256 required')
    if sha256_file(mapping_path) != mapping_hash: raise ValueError('mapping SHA256 mismatch')
    mappings=json.loads(mapping_path.read_text(encoding='utf-8'))
    if not isinstance(mappings,list): raise ValueError('mapping must be a reviewed list')
    return mappings


def compose_verified_local_acs5(db_path: Path, expected_sha256: str, artifact_path: Path,
                                expected_artifact_id: str, mapping_path: Path, expected_mapping_sha256: str):
    mappings=_verified_mapping(expected_sha256,mapping_path,expected_mapping_sha256)
    _verify_experimental_artifact(artifact_path,expected_artifact_id,expected_mapping_sha256)
    data=pd.read_parquet(artifact_path/'data.parquet')
    return compose_local_acs5(db_path,expected_sha256,data,mappings,mapping_sha256=expected_mapping_sha256)


def compose_verified_inventory(db_path: Path, expected_sha256: str, inventory_path: Path,
                               expected_inventory_id: str, mapping_path: Path, expected_mapping_sha256: str):
    """Validate and compose all immutable physical vintages in one experiment."""
    import json
    from core.source_artifacts.hashing import sha256_file,sha256_json
    from sources.census_acs.local_zcta_batch import receipt_observations
    mappings=_verified_mapping(expected_sha256,mapping_path,expected_mapping_sha256)
    inventory=json.loads(inventory_path.read_text())
    if inventory.get('inventory_id')!=expected_inventory_id or sha256_json({k:v for k,v in inventory.items() if k!='inventory_id'})!=expected_inventory_id or inventory.get('mapping_sha256')!=expected_mapping_sha256:
        raise ValueError('supplement inventory identity mismatch')
    root=inventory_path.parent;frames=[];years=set()
    receipts=[json.loads(p.read_text()) for p in sorted((root/'receipts').glob('*.json'))]
    if sorted(r['receipt_sha256'] for r in receipts)!=inventory['receipt_sha256s']:raise ValueError('inventory receipt mismatch')
    records=receipt_observations(receipts)
    for item in inventory['artifacts']:
        year=item['vintage']
        if type(year) is not int or year in years or not 2011<=year<=2024:raise ValueError('duplicate or invalid artifact vintage')
        years.add(year);path=root/f'acs5-{year}'
        manifest=_verify_experimental_artifact(path,item['artifact_id'],expected_mapping_sha256)
        snapshot=[{k:r[k] for k in ('vintage','zcta','request_state','params','summary_level','http_status','payload','missing_reason','batch_id','receipt_sha256') if k in r} for r in records if r['vintage']==year]
        snapshot.sort(key=lambda r:json.dumps(r,sort_keys=True,separators=(',',':')))
        if manifest['identity_context']['snapshot_sha256']!=sha256_json(snapshot):raise ValueError('artifact and receipt snapshot mismatch')
        if (sha256_file(path/'manifest.json')!=item['manifest_sha256'] or manifest['artifact_content_hash']!=item['artifact_content_hash']
                or manifest['data_sha256']!=item['data_sha256'] or manifest['lineage_sha256']!=item['lineage_sha256']
                or manifest['provider_release_id']!=f'acs/acs5:{year}'):
            raise ValueError('inventory artifact mismatch')
        frames.append(pd.read_parquet(path/'data.parquet'))
    if not frames or years!={r['batch']['vintage'] for r in receipts}:raise ValueError('incomplete artifact vintage inventory')
    return compose_local_acs5(db_path,expected_sha256,pd.concat(frames,ignore_index=True),mappings,mapping_sha256=expected_mapping_sha256)
