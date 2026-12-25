"""Immutable Local ACS5 input binding over existing governed artifact validation.

This is an additive serving component, not another source catalog or an
activation mechanism. It reuses the accepted physical inventory and ZIP/ZCTA
relationships without rewriting the frozen serving database.
"""
from __future__ import annotations
import hashlib,json,math,re
from datetime import date,datetime
import numpy as np
from pathlib import Path
import pandas as pd
from core.source_artifacts.hashing import sha256_json
from regime.local_acs5_input import compose_verified_inventory_for_serving,verify_supplement_inventory
from regime.local_engine import _derive_local,invalidation_windows
from regime.local_production import load_config,validate_geography,GEO_MANIFEST
from regime._00_config_loader import RegimeConfig
from regime.serving_input import sha256_file
from sources.census_acs.local_zcta import reconcile_observations
from sources.census_acs.local_zcta_batch import load_acceptance

VERSION='local_acs5_serving_binding_v1'
SHA=re.compile(r'[0-9a-f]{64}')
BINDING_FIELDS={'schema_version','serving_db_sha256','inventory_id','inventory_sha256','mapping_sha256','acceptance_sha256','acceptance_identity','evidence_sha256','geo_manifest_sha256','artifact_ids','artifact_vintages','receipt_sha256s','physical_rows','omission_count','eligible_geographies','canonical_input_sha256','geography_lineage_sha256','derived_input_sha256','derived_lineage_sha256','omissions_sha256','binding_id'}


def frame_sha(frame,keys):
    """Hash sorted rows with exact binary float and explicit null encodings."""
    if not set(keys)<=set(frame.columns) or frame.duplicated(keys).any():raise ValueError('duplicate or missing governed input key')
    def value(v):
        if v is None or v is pd.NA or v is pd.NaT:return None
        if isinstance(v,(float,np.floating)):
            if math.isnan(v):return None
            if not math.isfinite(v):raise ValueError('nonfinite governed input')
            return {'float64':float(v).hex()}
        if isinstance(v,(pd.Timestamp,datetime,date,np.datetime64)):return {'date':pd.Timestamp(v).isoformat()}
        if isinstance(v,(bool,np.bool_)):return bool(v)
        if isinstance(v,(int,np.integer)):return int(v)
        if isinstance(v,str):return v
        raise ValueError('unsupported governed input scalar')
    ordered=frame.sort_values(keys,kind='mergesort');columns=list(ordered.columns)
    digest=hashlib.sha256();digest.update((json.dumps(columns,separators=(',',':'))+'\n').encode())
    for row in ordered.itertuples(index=False,name=None):digest.update((json.dumps([value(v) for v in row],sort_keys=True,separators=(',',':'),ensure_ascii=False)+'\n').encode())
    return digest.hexdigest()


def assemble(*,db,db_sha256,inventory,inventory_id,mapping,mapping_sha256,evidence,evidence_sha256,acceptance,acceptance_sha256,acceptance_id):
    db,inventory,mapping,evidence,acceptance=map(Path,(db,inventory,mapping,evidence,acceptance))
    if any(not isinstance(v,str) or not SHA.fullmatch(v) for v in (db_sha256,inventory_id,mapping_sha256,evidence_sha256,acceptance_sha256,acceptance_id)):raise ValueError('explicit content identities required')
    paths=sorted({p for p in inventory.parent.rglob('*') if p.is_file()}|{db,mapping,evidence,acceptance})
    if any(p.is_symlink() for p in paths):raise ValueError('symlink in input')
    before={str(p):sha256_file(p) for p in paths}
    if before[str(db)]!=db_sha256 or before[str(mapping)]!=mapping_sha256 or before[str(evidence)]!=evidence_sha256:raise ValueError('source identity mismatch')
    approved=json.loads(mapping.read_text());accepted=load_acceptance(acceptance,expected_sha256=acceptance_sha256,expected_id=acceptance_id)
    geo=pd.read_csv(GEO_MANIFEST,dtype=str).fillna('');review=validate_geography(accepted,geo,approved)
    config=load_config();dims=config.metric_dimensions[config.metric_dimensions.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])].copy()
    input_config=RegimeConfig(config.source_metrics,config.features,dims,config.axes)
    inv,receipts,records,physical=verify_supplement_inventory(inventory,inventory_id,mapping_sha256)
    if inv.get('acceptance_identity')!=acceptance_id:raise ValueError('inventory acceptance identity mismatch')
    eligible,combined,_,lineages,actual=compose_verified_inventory_for_serving(db,db_sha256,inventory,inventory_id,mapping,mapping_sha256,input_config=input_config)
    from regime.local_acs5_successor import additions
    approved = approved + additions(inv)
    _,omissions=reconcile_observations(records);windows,_=invalidation_windows(combined,omissions,approved);derived,derived_lineage=_derive_local(combined,review,windows)
    after_paths=sorted({p for p in inventory.parent.rglob('*') if p.is_file()}|{db,mapping,evidence,acceptance})
    if after_paths!=paths or before!={str(p):sha256_file(p) for p in after_paths}:raise ValueError('input changed during verification')
    native=lineages[0]
    facts={'schema_version':VERSION,'serving_db_sha256':actual,'inventory_id':inventory_id,'inventory_sha256':before[str(inventory)],'mapping_sha256':mapping_sha256,'acceptance_sha256':before[str(acceptance)],'acceptance_identity':acceptance_id,'evidence_sha256':evidence_sha256,'geo_manifest_sha256':sha256_file(GEO_MANIFEST),'artifact_ids':sorted(x['artifact_id'] for x in inv['artifacts']),'artifact_vintages':sorted(x['vintage'] for x in inv['artifacts']),'receipt_sha256s':sorted(r['receipt_sha256'] for r in receipts),'physical_rows':len(physical),'omission_count':len(omissions),'eligible_geographies':len(eligible),'canonical_input_sha256':frame_sha(combined,['geo_id','date','canonical_metric_key']),'geography_lineage_sha256':frame_sha(native,['geo_id','date','canonical_metric_key']),'derived_input_sha256':frame_sha(derived,['geo_id','date','canonical_metric_key']) if not derived.empty else sha256_json([]),'derived_lineage_sha256':frame_sha(derived_lineage,['geo_id','date','derived_metric_key','component_metric_key']) if not derived_lineage.empty else sha256_json([]),'omissions_sha256':sha256_json(omissions)}
    return {**facts,'binding_id':sha256_json(facts)},(eligible,combined,review,native,derived,derived_lineage,omissions)


def validate_binding(binding,*,db_sha256,inventory_id,inventory_sha256,mapping_sha256,evidence_sha256,acceptance_sha256,acceptance_id):
    if not isinstance(binding,dict) or set(binding)!=BINDING_FIELDS or binding.get('schema_version')!=VERSION or binding.get('binding_id')!=sha256_json({k:v for k,v in binding.items() if k!='binding_id'}):raise ValueError('invalid Local input binding identity')
    expected={'serving_db_sha256':db_sha256,'inventory_id':inventory_id,'inventory_sha256':inventory_sha256,'mapping_sha256':mapping_sha256,'evidence_sha256':evidence_sha256,'acceptance_sha256':acceptance_sha256,'acceptance_identity':acceptance_id,'geo_manifest_sha256':sha256_file(GEO_MANIFEST)}
    if any(binding.get(k)!=v for k,v in expected.items()):raise ValueError('Local input binding mismatch')
    return binding['binding_id']


def verify_resolved(binding,eligible,combined,review,native,omissions,mapping,inventory,receipts,physical):
    """Compare physical and derived semantic identity after normal verification."""
    windows,_=invalidation_windows(combined,omissions,mapping);derived,lineage=_derive_local(combined,review,windows)
    checks={'acceptance_identity':inventory.get('acceptance_identity'),'artifact_ids':sorted(x['artifact_id'] for x in inventory['artifacts']),'artifact_vintages':sorted(x['vintage'] for x in inventory['artifacts']),'receipt_sha256s':sorted(r['receipt_sha256'] for r in receipts),'physical_rows':len(physical),'eligible_geographies':len(eligible),'canonical_input_sha256':frame_sha(combined,['geo_id','date','canonical_metric_key']),'geography_lineage_sha256':frame_sha(native,['geo_id','date','canonical_metric_key']),'derived_input_sha256':frame_sha(derived,['geo_id','date','canonical_metric_key']) if not derived.empty else sha256_json([]),'derived_lineage_sha256':frame_sha(lineage,['geo_id','date','derived_metric_key','component_metric_key']) if not lineage.empty else sha256_json([]),'omissions_sha256':sha256_json(omissions),'omission_count':len(omissions)}
    if any(binding.get(k)!=v for k,v in checks.items()):raise ValueError('governed Local composition differs from bound evidence')
    return True
