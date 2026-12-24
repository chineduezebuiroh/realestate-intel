"""Resolve an accepted annual Local component against an accepted serving snapshot."""
from __future__ import annotations
import json
import re
from pathlib import Path
from core.source_artifacts.catalog import validate_catalog
from core.source_artifacts.hashing import sha256_file,sha256_json
from core.source_artifacts.local_acs5_supplement import validate_aggregate
from core.source_artifacts.serving_market import validate_serving_manifest
from regime.local_acs5_governed import assemble
from regime.local_acs5_transport import materialize_annual_aggregate


def resolve_cycle(*, catalog, resolver, target_month, output, expected_serving_id=None):
    """Read-only with respect to the catalog and all source artifacts; never scores."""
    validate_catalog(catalog)
    if not isinstance(target_month,str) or not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',target_month):raise ValueError('invalid monthly cycle')
    ids={kind:catalog['accepted'].get(kind) for kind in ('local_acs5_supplement','serving_market')}
    if any(x is None for x in ids.values()):raise ValueError('accepted Local aggregate and serving snapshot required')
    if expected_serving_id is not None and ids['serving_market'] != expected_serving_id:
        raise ValueError('accepted serving identity mismatch')
    records={}
    for kind,oid in ids.items():
        found=[x for x in catalog['immutable_records'] if x['object_type']==kind and x['object_id']==oid]
        if len(found)!=1:raise ValueError('accepted catalog record missing')
        records[kind]=found[0]
    output=Path(output)
    if output.exists():raise FileExistsError(output)
    aggregate_dir=Path(resolver.resolve(records['local_acs5_supplement']['logical_artifact_uri']))
    serving_dir=Path(resolver.resolve(records['serving_market']['logical_artifact_uri']))
    aggregate=json.loads((aggregate_dir/'local-acs5-supplement.json').read_text());validate_aggregate(aggregate)
    serving=json.loads((serving_dir/'serving-market.json').read_text());validate_serving_manifest(serving)
    if aggregate['aggregate_id']!=ids['local_acs5_supplement'] or sha256_json(aggregate)!=records['local_acs5_supplement']['artifact_content_hash']:
        raise ValueError('aggregate catalog identity mismatch')
    if serving['serving_artifact_id']!=ids['serving_market'] or sha256_json(serving)!=records['serving_market']['artifact_content_hash'] or sha256_file(serving_dir/'market_serving.duckdb')!=serving['database_sha256']:
        raise ValueError('serving catalog identity mismatch')
    if records['serving_market']['metadata']['canonical_market_artifact_id'] != serving['canonical_market_artifact_id']:
        raise ValueError('serving canonical identity mismatch')
    if serving['validation'].get('reporting_month') != target_month:
        raise ValueError('serving reporting month mismatch')
    if any(output.resolve().is_relative_to(p.resolve()) for p in (aggregate_dir,serving_dir)):
        raise ValueError('cycle output overlaps immutable input')
    output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
    materialized=output/'annual';materialize_annual_aggregate(aggregate=aggregate,evidence_package=aggregate_dir/'evidence.tar',catalog=catalog,resolver=resolver,output=materialized)
    binding,_=assemble(db=serving_dir/'market_serving.duckdb',db_sha256=serving['database_sha256'],inventory=materialized/'inventory.json',inventory_id=aggregate['inventory_id'],mapping=materialized/'mapping.json',mapping_sha256=aggregate['mapping_sha256'],evidence=materialized/'evidence.zip',evidence_sha256=aggregate['evidence_sha256'],acceptance=materialized/'acceptance.json',acceptance_sha256=aggregate['acceptance_sha256'],acceptance_id=aggregate['acceptance_identity'])
    from regime.local_acs5_governed import validate_binding
    validate_binding(binding, db_sha256=serving['database_sha256'], inventory_id=aggregate['inventory_id'],
                     inventory_sha256=aggregate['inventory_sha256'], mapping_sha256=aggregate['mapping_sha256'],
                     evidence_sha256=aggregate['evidence_sha256'], acceptance_sha256=aggregate['acceptance_sha256'],
                     acceptance_id=aggregate['acceptance_identity'])
    (output/'binding.json').write_text(json.dumps(binding,sort_keys=True,indent=2)+'\n')
    body={'schema_version':'local_acs5_cycle_resolution_v1','target_month':target_month,'aggregate_id':aggregate['aggregate_id'],
          'serving_artifact_id':serving['serving_artifact_id'],'binding_id':binding['binding_id']}
    receipt={**body,'resolution_id':sha256_json(body)}
    (output/'resolution.json').write_text(json.dumps(receipt,sort_keys=True,indent=2)+'\n')
    return receipt
