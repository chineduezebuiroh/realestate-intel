"""Versioned Local ACS5 annual aggregate identity and guarded activation.

The aggregate is independent of any serving snapshot. Source records stay in the
shared catalog and are never promoted as the Macro ACS family.
"""
from __future__ import annotations

from copy import deepcopy
import re
from typing import Any

from .catalog import validate_catalog
from .hashing import sha256_json
from .publication import PublicationError

SUCCESSOR = 'local_acs5_supplement_v2'
VERSION = 'local_acs5_supplement_v1'
SHA = re.compile(r'[0-9a-f]{64}')


def validate_aggregate(document: dict[str, Any]) -> dict[str, Any]:
    fields = {'schema_version', 'inventory_id', 'inventory_sha256', 'mapping_sha256',
              'acceptance_identity', 'acceptance_sha256', 'evidence_sha256',
              'evidence_package_sha256', 'evidence_member_hashes', 'artifacts', 'aggregate_id'}
    if isinstance(document, dict) and document.get('schema_version') == SUCCESSOR:
        fields.update(('predecessor_id', 'authorization_id'))
        if (not re.fullmatch(r'local_acs5_supplement__[0-9a-f]{64}', str(document.get('predecessor_id')))
                or not SHA.fullmatch(str(document.get('authorization_id')))):
            raise PublicationError('invalid successor references')
    if not isinstance(document, dict) or set(document) != fields or document.get('schema_version') not in (VERSION, SUCCESSOR):
        raise PublicationError('Local aggregate schema mismatch')
    body = {k: v for k, v in document.items() if k != 'aggregate_id'}
    if document['aggregate_id'] != 'local_acs5_supplement__' + sha256_json(body):
        raise PublicationError('Local aggregate identity mismatch')
    for key in ('inventory_id', 'inventory_sha256', 'mapping_sha256', 'acceptance_identity',
                'acceptance_sha256', 'evidence_sha256', 'evidence_package_sha256'):
        if not isinstance(document[key], str) or not SHA.fullmatch(document[key]):
            raise PublicationError('invalid Local aggregate evidence identity')
    members = document['evidence_member_hashes']
    if not isinstance(members, dict) or not {'inventory.json','mapping.json','acceptance.json','evidence.zip'} <= set(members):
        raise PublicationError('Local aggregate evidence incomplete')
    if any(not isinstance(k,str) or '/' in k or k in ('.','..') or not isinstance(v,str) or not SHA.fullmatch(v) for k,v in members.items()):
        raise PublicationError('invalid Local aggregate evidence member')
    for name, key in [('inventory.json','inventory_sha256'),('mapping.json','mapping_sha256'),
                      ('acceptance.json','acceptance_sha256'),('evidence.zip','evidence_sha256')]:
        if members[name] != document[key]: raise PublicationError('Local aggregate evidence mismatch')
    artifacts = document['artifacts']
    if not isinstance(artifacts,list) or not artifacts: raise PublicationError('Local aggregate requires sources')
    if any(not isinstance(x,dict) or set(x) != {'vintage','artifact_id','artifact_content_hash','data_sha256','package_sha256'} for x in artifacts):
        raise PublicationError('Local aggregate source schema mismatch')
    if artifacts != sorted(artifacts,key=lambda x:x['vintage']) or len({x['vintage'] for x in artifacts}) != len(artifacts) or len({x['artifact_id'] for x in artifacts}) != len(artifacts):
        raise PublicationError('Local aggregate source identities are not unique and ordered')
    for entry in artifacts:
        if type(entry['vintage']) is not int or not isinstance(entry['artifact_id'],str) or not entry['artifact_id'] or any(not isinstance(entry[k],str) or not SHA.fullmatch(entry[k]) for k in ('artifact_content_hash','data_sha256','package_sha256')):
            raise PublicationError('invalid Local aggregate source identity')
    return document


def verify_catalog_dependencies(catalog: dict, aggregate: dict) -> None:
    validate_catalog(catalog); validate_aggregate(aggregate)
    for entry in aggregate['artifacts']:
        records = [x for x in catalog['immutable_records'] if x['object_type']=='source' and x['object_id']==entry['artifact_id']]
        if len(records)!=1: raise PublicationError('Local aggregate source missing from catalog')
        record=records[0]
        if (record['metadata'].get('source_id')!='census_acs5' or record['metadata'].get('data_sha256')!=entry['data_sha256']
            or record['package_sha256']!=entry['package_sha256'] or record['artifact_content_hash']!=entry['artifact_content_hash']):
            raise PublicationError('Local aggregate source catalog conflict')


def activate_verified(catalog: dict, aggregate: dict, *, expected_old: str | None, resolver) -> dict:
    """Pure pointer transition; caller must persist with the catalog Git CAS.

    The verification receipt is produced only by full transport materialization.
    This function never writes a catalog or grants authorization.
    """
    verify_catalog_dependencies(catalog,aggregate)
    aggregate_id=aggregate['aggregate_id']
    old=catalog['accepted'].get('local_acs5_supplement')
    if old != expected_old: raise PublicationError('stale Local aggregate expected-old pointer')
    matches=[r for r in catalog['immutable_records'] if r['object_type']=='local_acs5_supplement' and r['object_id']==aggregate_id]
    if len(matches)!=1 or matches[0]['artifact_content_hash']!=sha256_json(aggregate):
        raise PublicationError('Local aggregate not registered or identity conflicts')
    import json, tempfile
    from pathlib import Path
    from .hashing import sha256_file
    from regime.local_acs5_transport import materialize_annual_aggregate
    from regime.local_acs5_successor import resolved_package
    if aggregate.get('predecessor_id') != old:
        raise PublicationError('conflicting Local predecessor')
    _, package = resolved_package(matches[0], resolver)
    if not package.is_dir() or json.loads((package/'local-acs5-supplement.json').read_text())!=aggregate or sha256_file(package/'evidence.tar')!=aggregate['evidence_package_sha256']:
        raise PublicationError('resolved Local aggregate package mismatch')
    with tempfile.TemporaryDirectory() as temp:
        materialize_annual_aggregate(aggregate=aggregate, evidence_package=package/'evidence.tar', catalog=catalog, resolver=resolver, output=Path(temp)/'verified')
    out=deepcopy(catalog);out['accepted']['local_acs5_supplement']=aggregate_id
    return validate_catalog(out)
