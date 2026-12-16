"""Experimental ACS5 native ZCTA supplement, kept outside production catalogs.

A five-digit ZIP match is a disclosed proxy, not geographic equivalence. This
module neither performs network acquisition nor changes accepted serving data.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import re
import zipfile
from collections import defaultdict
from datetime import date
from pathlib import Path, PurePosixPath
from typing import Any, Mapping

import pandas as pd

from core.source_artifacts.artifact import create_artifact
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.artifact import VARIABLES, request_params
from sources.census_acs.historical import value_classification

EVIDENCE_SHA256 = '3fe6bd44d552cf2ff80555542ed00bb432882b471342dabd54e635b0ebb95f28'
MAPPING_VERSION = 'local_zip_zcta_same_code_proxy_v1'
CONTRACT_VERSION = 'experimental_acs5_zcta_supplement_v1'
GEO_FIELD = 'zip code tabulation area'


def geography_vintage(vintage: int) -> int:
    if type(vintage) is not int or not 2011 <= vintage <= 2024:
        raise ValueError('ACS5 ZCTA vintage outside 2011–2024')
    return 2010 if vintage <= 2020 else 2020


def native_id(code: str, vintage: int) -> str:
    if not isinstance(code, str) or not re.fullmatch(r'[0-9]{5}', code):
        raise ValueError('invalid ZCTA identity')
    return f'zcta_{code}__{geography_vintage(vintage)}'


def read_reviewed_evidence(path: Path, expected_sha256: str = EVIDENCE_SHA256) -> dict[str, bytes]:
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected_sha256:
        raise ValueError('reviewed evidence archive hash mismatch')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        infos = archive.infolist()
        names = [i.filename for i in infos]
        if len(set(names)) != len(names) or any(
            i.is_dir() or PurePosixPath(i.filename).is_absolute()
            or '..' in PurePosixPath(i.filename).parts or i.file_size > 30000000
            or ((i.external_attr >> 16) & 0o170000) == 0o120000 for i in infos
        ):
            raise ValueError('unsafe evidence archive')
        files = {i.filename: archive.read(i) for i in infos}
    inventory = json.loads(files['sha256_inventory.json'])
    expected = inventory['files']
    if (inventory.get('algorithm') != 'sha256' or set(files) != set(expected) | {'sha256_inventory.json'}
            or any(hashlib.sha256(files[n]).hexdigest() != digest for n, digest in expected.items())):
        raise ValueError('reviewed evidence inventory mismatch')
    return files


def evidence_mapping(files: Mapping[str, bytes], manifest_path: Path) -> list[dict[str, Any]]:
    """Build candidate relationships only from verified inventory and manifest."""
    rows = list(csv.DictReader(io.StringIO(files['proposed_mapping_register.csv'].decode('utf-8-sig'))))
    with manifest_path.open(encoding='utf-8', newline='') as stream:
        eligible = {r['geo_slug']: r for r in csv.DictReader(stream)
                    if r['level'] == 'zip' and r['include_redfin'] == '1'}
    if len(rows) != 139 * 16 or len(eligible) != 139:
        raise ValueError('unexpected evidence or Local geography scope')
    keys = set(); mappings = []
    for r in rows:
        year = int(r['vintage']); zip_id = r['geo_id']; zip5 = r['zip5']
        if zip_id not in eligible or not re.fullmatch(r'[0-9]{5}', zip5):
            raise ValueError('unregistered Local identity')
        if not eligible[zip_id]['geo_name'].startswith(zip5 + ','):
            raise ValueError('ZIP identity and manifest disagree')
        key = (zip_id, year)
        if key in keys: raise ValueError('duplicate mapping identity')
        keys.add(key)
        if not 2011 <= year <= 2024 or r['same_code_returned'] != 'yes': continue
        if r['zcta_candidate'] != zip5: raise ValueError('mapping is not same-code')
        state = r['state_fips']
        if not re.fullmatch(r'[0-9]{2}', state): raise ValueError('invalid request state')
        mappings.append({'zip_geo_id': zip_id, 'zip5': zip5, 'zcta': zip5,
                         'zcta_geo_id': native_id(zip5, year), 'acs_vintage': year,
                         'geography_vintage': geography_vintage(year),
                         'request_state': state if year <= 2019 else '',
                         'mapping_version': MAPPING_VERSION,
                         'mapping_method': 'same_code_experimental_proxy',
                         'boundary_equivalence': 'not_established', 'evidence_sha256': EVIDENCE_SHA256})
    if keys != {(g, y) for g in eligible for y in range(2009, 2025)}:
        raise ValueError('mapping evidence does not cover Local universe')
    return sorted(mappings, key=lambda r: (r['acs_vintage'], r['zip_geo_id']))


def request_plan(mappings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    plan = []
    for m in mappings:
        year = m['acs_vintage']; code = m['zcta']
        if m['zcta_geo_id'] != native_id(code, year): raise ValueError('native identity mismatch')
        item = {'geo_id': m['zcta_geo_id'], 'level': 'zcta', 'census_code': code,
                'vintage': year, 'source_id': 'census_acs5', 'request_state': m['request_state']}
        plan.append({'zip_geo_id': m['zip_geo_id'], 'native_geo_id': item['geo_id'],
                     'vintage': year, 'params': request_params(item)})
    return sorted(plan, key=lambda r: (r['vintage'], r['native_geo_id'], r['zip_geo_id']))


def reconcile_observations(responses: list[dict[str, Any]]) -> tuple[list[dict], list[dict]]:
    """Validate exact whole-ZCTA identities and fail on contradictory duplicates.

    204 omissions and provider null/sentinel cells are retained as omissions.
    State is request provenance and is not a numeric aggregation dimension.
    """
    values = {}; omissions = []; states = defaultdict(set); availability = {}
    for r in responses:
        year = r['vintage']; code = r['zcta']; native = native_id(code, year)
        if r.get('summary_level') != '860': raise ValueError('whole-ZCTA summary level 860 required')
        item = {'level': 'zcta', 'census_code': code, 'vintage': year,
                'source_id': 'census_acs5', 'request_state': r.get('request_state', '')}
        params = request_params(item)
        if r.get('params') != params: raise ValueError('request identity mismatch')
        if r.get('http_status') == 204:
            for variable in VARIABLES:
                k = (native, year, variable)
                if k in availability and availability[k] != 'provider_no_content': raise ValueError('contradictory duplicate availability')
                availability[k] = 'provider_no_content'
            if r.get('payload') is not None: raise ValueError('nonempty no-content response')
            omissions.append({'native_geo_id': native, 'vintage': year, 'classification': 'provider_no_content', 'request_state': item['request_state']})
            continue
        if r.get('http_status') != 200: raise ValueError('unverified provider response')
        payload = r.get('payload')
        if not isinstance(payload, list) or len(payload) != 2 or not all(isinstance(x, list) for x in payload): raise ValueError('invalid response shape')
        header, cells = payload
        required = {'NAME', GEO_FIELD, *VARIABLES}
        if year <= 2019: required.add('state')
        if len(header) != len(cells) or len(set(header)) != len(header) or set(header) != required: raise ValueError('unexpected response columns')
        record = dict(zip(header, cells))
        if record[GEO_FIELD] != code or not record['NAME'] or (year <= 2019 and record['state'] != item['request_state']): raise ValueError('response geography mismatch')
        states[(native, year)].add(item['request_state'])
        for variable, suffix in VARIABLES.items():
            classification = value_classification(record[variable])
            key = (native, year, variable)
            if key in availability and availability[key] != classification: raise ValueError('contradictory duplicate availability')
            availability[key] = classification
            if classification != 'available':
                if key in values: raise ValueError('contradictory duplicate availability')
                omissions.append({'native_geo_id': native, 'vintage': year, 'variable': variable,
                                  'classification': classification, 'request_state': item['request_state']})
                continue
            value = float(record[variable])
            if not math.isfinite(value) or value < 0 or not value.is_integer(): raise ValueError('invalid estimate')
            if any(o.get('native_geo_id') == native and o.get('vintage') == year and o.get('variable') == variable for o in omissions): raise ValueError('contradictory duplicate availability')
            if key in values and values[key] != value: raise ValueError('conflicting whole-ZCTA observations')
            values[key] = value
    result = []
    for (geo, year, var), value in sorted(values.items()):
        result.append({'geo_id': geo, 'metric_id': 'census_acs5_' + VARIABLES[var],
                       'date': date(year, 12, 31), 'property_type_id': 'all', 'value': value,
                       'source_id': 'census_acs5', 'property_type': 'all',
                       'acs_vintage': year, 'geography_vintage': geography_vintage(year),
                       'income_dollar_year': year if var == 'B19013_001E' else None,
                       'request_states': '|'.join(sorted(states[(geo, year)])),
                       'variable': var})
    return result, sorted(omissions, key=lambda x: json.dumps(x, sort_keys=True))


def build_supplement(output: Path, responses: list[dict], *, mapping_sha256: str,
                     evidence_sha256: str, retrieved_at: str, artifact_created_at: str) -> dict:
    """Build an immutable physical source artifact with native-geography lineage."""
    if not re.fullmatch(r'[0-9a-f]{64}', mapping_sha256) or evidence_sha256 != EVIDENCE_SHA256: raise ValueError('unrecognized evidence or mapping hash')
    rows, omissions = reconcile_observations(responses)
    if not rows: raise ValueError('no verified observations')
    years = {r['acs_vintage'] for r in rows}
    if len(years) != 1: raise ValueError('physical artifacts must contain one ACS vintage')
    year = years.pop(); frame = pd.DataFrame(rows)
    # Persist only an allowlisted, credential-free snapshot projection. Sort it
    # so identical observations have a stable request identity across ordering.
    safe_responses = [{k: r[k] for k in ('vintage', 'zcta', 'request_state', 'params', 'summary_level', 'http_status', 'payload')}
                      for r in responses]
    safe_responses.sort(key=lambda r: json.dumps(r, sort_keys=True, separators=(',', ':')))
    snapshot_hash = sha256_json(safe_responses)
    columns = ['geo_id','metric_id','date','property_type_id','value','source_id','property_type']
    lineage = frame[['geo_id','metric_id','date','property_type_id','acs_vintage','geography_vintage','income_dollar_year','request_states','variable']]
    return create_artifact(output, frame[columns], source_id='census_acs5', source_family='census_acs5',
        source_type='government_survey', provider='U.S. Census Bureau', distribution_channel='census_data_api',
        provider_release_id=f'acs/acs5:{year}', provider_release_timestamp_or_date=None, retrieved_at=retrieved_at,
        target_month=f'{year}-12', source_request_identity=snapshot_hash,
        source_urls_or_endpoint_identity=[f'https://api.census.gov/data/{year}/acs/acs5'],
        lineage=lineage, source_contract_version=CONTRACT_VERSION, artifact_created_at=artifact_created_at,
        identity_context={'experimental': True, 'mapping_sha256': mapping_sha256, 'evidence_sha256': evidence_sha256, 'snapshot_sha256': snapshot_hash},
        raw_source_lineage={'snapshot_sha256': snapshot_hash, 'responses': safe_responses, 'omissions': omissions, 'observation_date_is_not_publication_date': True})


def acquire_approved_snapshot(vintage: int, relationships: list[dict], *, session, credential: str) -> list[dict]:
    """Acquire only an explicitly reviewed experimental cohort, without publication.

    Credentials exist only in transport parameters. Every returned response is
    bound to an exact ACS5/860 request and subsequently validated by reconcile.
    """
    geography_vintage(vintage)
    if not credential: raise ValueError('Census credential required')
    cohort = [m for m in relationships if m['acs_vintage'] == vintage]
    if not cohort or any(m.get('reviewer_disposition') != 'approved' or not m.get('reviewer')
                         or m.get('mapping_version') != MAPPING_VERSION or m.get('evidence_sha256') != EVIDENCE_SHA256
                         or m.get('geography_vintage') != geography_vintage(vintage)
                         or m.get('zip5') != m.get('zcta') for m in cohort):
        raise ValueError('explicit approved mapping required')
    plans = request_plan(cohort); unique = {}
    for p in plans:
        key = (p['native_geo_id'], tuple(sorted(p['params'].items())))
        unique[key] = p
    results = []
    for _, p in sorted(unique.items()):
        params = p['params']; code = params['for'].rsplit(':', 1)[1]
        state = params.get('in', '').removeprefix('state:')
        try:
            response = session.get(f'https://api.census.gov/data/{vintage}/acs/acs5',
                                   params={**params, 'key': credential}, timeout=60)
            status = response.status_code
            if status == 204:
                if response.content != b'': raise ValueError('nonempty no-content response')
                payload = None
            elif status == 200:
                payload = response.json()
            else:
                raise ValueError('Census request failed')
        except Exception:
            # Transport exceptions can contain credential-bearing URLs.
            raise ValueError('Census request failed or returned invalid JSON') from None
        results.append({'vintage': vintage, 'zcta': code, 'request_state': state,
                        'params': params, 'summary_level': '860', 'http_status': status,
                        'payload': payload})
    reconcile_observations(results)
    return results
