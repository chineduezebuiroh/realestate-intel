"""Read-only adoption proof for the accepted Local ACS5 supplement."""
from __future__ import annotations
import argparse,json
from numbers import Integral
from pathlib import Path
import numpy as np
import pandas as pd
from pandas.testing import assert_frame_equal
from regime.artifacts import RegimeArtifactStore
from regime.local_acs5_governed import assemble
from regime.serving_input import sha256_file
from scripts.accept_local_acs5_composition import accept,R3_SHA,MAPPING_SHA,INVENTORY_ID,EVIDENCE_SHA

LP1_MANIFEST='d5205c45f5a891840218b43d79454e8db1b59157e151c15a692a23d0636f55d6'
ACCEPTANCE_SHA='b1a8c1738d96431c9a37582ddb2d3a1eef0336305b1448196b3b59b79be9758f'
ACCEPTANCE_ID='6556b9bd5ea3fccae42365cfa60f7e636e4580f24c6ea055c9c1c3e3d2129d8c'


def _vintage_sequence(value):
    """Normalize only the documented candidate-vintages sequence representation.

    PyArrow reads Parquet list columns as NumPy arrays, including zero-length
    arrays. Null is distinct from an empty sequence; years remain ordered and
    must be integer values, rather than being stringified or rounded.
    """
    if value is None or value is pd.NA:
        return None
    if isinstance(value, (float, np.floating)) and np.isnan(value):
        return None
    if not isinstance(value, (list, np.ndarray)) or (isinstance(value, np.ndarray) and value.ndim != 1):
        raise ValueError('invalid continuity_cohorts candidate_vintages sequence')
    if any(isinstance(year, (bool, np.bool_)) or not isinstance(year, Integral) for year in value):
        raise ValueError('invalid continuity_cohorts candidate_vintages element')
    return tuple(int(year) for year in value)


def equal(actual,expected,keys,name):
    if set(actual.columns)!=set(expected.columns) or actual.duplicated(keys).any() or expected.duplicated(keys).any():raise ValueError(name+' schema or key mismatch')
    a=actual[expected.columns].sort_values(keys,kind='mergesort').reset_index(drop=True);b=expected.sort_values(keys,kind='mergesort').reset_index(drop=True)
    if name=='continuity_cohorts' and 'candidate_vintages' in a.columns:
        a['candidate_vintages']=a['candidate_vintages'].map(_vintage_sequence)
        b['candidate_vintages']=b['candidate_vintages'].map(_vintage_sequence)
    try:assert_frame_equal(a,b,check_dtype=False,check_exact=True)
    except AssertionError as exc:raise ValueError(name+' composition mismatch') from exc


def validate(*,db,root,mapping,evidence,acceptance,production,output):
    db,root,mapping,evidence,acceptance,production,output=map(Path,(db,root,mapping,evidence,acceptance,production,output))
    if output.exists():raise FileExistsError(output)
    if any(output.resolve().is_relative_to(x.resolve()) for x in (root,production,db.parent)):raise ValueError('output overlaps frozen inputs')
    if sha256_file(production/'manifest.json')!=LP1_MANIFEST:raise ValueError('L-P1 manifest mismatch')
    store=RegimeArtifactStore(production.parent);manifest=store.read_manifest(production.name);checks=store.verify_run(production.name)
    if manifest.get('status')!='complete' or checks.empty or not checks['exists'].all() or not checks['hash_matches'].all():raise ValueError('L-P1 artifact integrity failure')
    before={str(p):sha256_file(p) for p in production.rglob('*') if p.is_file()}
    receipt=accept(db=db,root=root,mapping=mapping,evidence=evidence)
    binding,(eligible,combined,review,native,derived,lineage,omissions)=assemble(db=db,db_sha256=R3_SHA,inventory=root/'inventory.json',inventory_id=INVENTORY_ID,mapping=mapping,mapping_sha256=MAPPING_SHA,evidence=evidence,evidence_sha256=EVIDENCE_SHA,acceptance=acceptance,acceptance_sha256=ACCEPTANCE_SHA,acceptance_id=ACCEPTANCE_ID)
    actual=pd.concat([combined,derived.assign(metric_origin='derived')],ignore_index=True)
    for name,frame,keys in [('eligible_geographies',eligible,['geo_id']),('continuity_cohorts',review,['geo_id']),('source_metrics',actual,['geo_id','date','canonical_metric_key']),('acs_mapping_lineage',native,['geo_id','date','canonical_metric_key']),('derived_lineage',lineage,['geo_id','date','derived_metric_key','component_metric_key'])]:equal(frame,store.read_dataframe(production.name,name),keys,name)
    if len(omissions)!=55 or len(eligible)!=139:raise ValueError('accepted omission or universe count mismatch')
    if before!={str(p):sha256_file(p) for p in production.rglob('*') if p.is_file()}:raise ValueError('L-P1 input changed')
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('x',encoding='utf-8') as f:json.dump(binding,f,sort_keys=True,indent=2);f.write('\n')
    return {'status':'passed','binding_id':binding['binding_id'],'lp1_manifest_sha256':LP1_MANIFEST,'observations':receipt['population_observations']+receipt['income_observations'],'omissions':len(omissions),'eligible_geographies':len(eligible),'exact_composition':True,'scoring_performed':False}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('db','root','mapping','evidence','acceptance','production','output'):p.add_argument('--'+name,type=Path,required=True)
    a=p.parse_args();print(json.dumps(validate(db=a.db,root=a.root,mapping=a.mapping,evidence=a.evidence,acceptance=a.acceptance,production=a.production,output=a.output),sort_keys=True,indent=2))
if __name__=='__main__':main()
