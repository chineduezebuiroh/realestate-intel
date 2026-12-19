"""Run the bounded Local L-C2 feature-weight campaign against immutable L-B1 inputs."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
import pyarrow
from regime.artifacts import RegimeArtifactStore
from regime.diagnostics.local_lc1 import STAGES,reconcile_incumbent,write_review
from regime.diagnostics.local_lc2 import controls,candidates,control_reconciliation,review as campaign_review,write_decomposition_charts,annotate_chart_labels
from regime.local_acs5_input import compose_verified_inventory,verify_supplement_inventory
from regime.local_lb1 import (CONFIG_FILES,EVIDENCE_SHA,GEO_MANIFEST,INVENTORY_ID,MAPPING_SHA,R3_SHA,
                              calculate,continuity_review,load_config)
from regime.serving_input import sha256_file
from scripts.review_local_lb1 import references
from sources.census_acs.local_zcta import reconcile_observations
from sources.census_acs.local_zcta_batch import load_acceptance

BASELINE='local_lb1_august_2026_r3_v1'
LC1_REVIEWED_MANIFEST_SHA256='7df56ac48fe4a85ed65e565608056622dfe1e5c7cef73b4006433370d011c640'
LC1_REVIEWED_ARCHIVE_SHA256='0289ab570848f569060ee81df21ae7c4d4ee5f76b7af26dff09754d5bc70edbb'


def verify_lc1_identity(lc1, claimed):
    lc1=Path(lc1);path=lc1/'manifest.json'
    if claimed!=LC1_REVIEWED_MANIFEST_SHA256 or sha256_file(path)!=LC1_REVIEWED_MANIFEST_SHA256:raise ValueError('L-C1 manifest identity mismatch')
    prior=json.loads(path.read_text())
    if prior.get('schema_version')!='local_lc1_review_v1' or prior.get('baseline_run_id')!=BASELINE:raise ValueError('incorrect L-C1 review')
    files=prior.get('outputs',{})
    if len(files)!=458 or any(Path(name).name!=name or not (lc1/name).is_file() or sha256_file(lc1/name)!=digest for name,digest in files.items()):raise ValueError('L-C1 review integrity failed')
    return prior

def run(*,baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,lc1_manifest_sha256,output):
    baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,output=map(Path,(baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,output))
    if output.exists():raise FileExistsError(output)
    forbidden=[baseline.resolve(),inventory.parent.resolve(),db.parent.resolve(),lc1.resolve(),Path('artifacts/local_regime_l0').resolve()]
    if any(output.resolve()==p or output.resolve().is_relative_to(p) for p in forbidden):raise ValueError('candidate output overlaps frozen inputs')
    if baseline.name!=BASELINE:raise ValueError('accepted L-B1 run identity required')
    baseline_store=RegimeArtifactStore(baseline.parent);manifest=baseline_store.read_manifest(BASELINE)
    check=baseline_store.verify_run(BASELINE)
    if manifest.get('status')!='complete' or check.empty or not check['exists'].all() or not check['hash_matches'].all():raise ValueError('L-B1 artifact verification failed')
    meta=manifest.get('metadata',{})
    expected={'model_id':'local_lb1_v1','serving_db_sha256':R3_SHA,'inventory_id':INVENTORY_ID,'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA}
    if any(meta.get(k)!=v for k,v in expected.items()):raise ValueError('L-B1 input identity mismatch')
    if sha256_file(db)!=R3_SHA or sha256_file(mapping)!=MAPPING_SHA or sha256_file(evidence)!=EVIDENCE_SHA:raise ValueError('frozen input hash mismatch')
    config_hashes={str(p):sha256_file(p) for p in CONFIG_FILES}
    if meta.get('config_hashes')!=config_hashes:raise ValueError('L-B1 configuration hash drift')
    reference_rows=references(reference)
    required={'geo_id','requested_zip','reference_role','origin','selection_reason','resolution_status'}
    if len(reference_rows)!=18 or not required<=set(reference_rows.columns) or set(reference_rows.reference_role)-{'core','core_candidate','stress_test'}:raise ValueError('complete 18-market L-B0.6 selection required')
    prior=verify_lc1_identity(lc1,lc1_manifest_sha256)
    bound={'baseline_manifest_sha256':sha256_file(baseline/'manifest.json'),'serving_db_sha256':R3_SHA,'supplement_inventory_id':INVENTORY_ID,'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA,'reference_manifest_sha256':sha256_file(reference),'config_hashes':config_hashes}
    if any(prior.get(k)!=v for k,v in bound.items()):raise ValueError('L-C1 input provenance mismatch')
    input_paths=sorted({p for root in (baseline,inventory.parent,lc1) for p in root.rglob('*') if p.is_file()}|{db,mapping,evidence,acceptance,reference})
    if any(p.is_symlink() for p in input_paths):raise ValueError('symlink in frozen input')
    before={str(p):sha256_file(p) for p in input_paths}
    accepted=load_acceptance(acceptance);approved=json.loads(mapping.read_text());geo=pd.read_csv(GEO_MANIFEST,dtype=str).fillna('')
    if prior.get('acceptance_identity')!=accepted['acceptance_identity']:raise ValueError('L-C1 acceptance identity mismatch')
    review=continuity_review(accepted,geo,approved);config=load_config()
    if not set(reference_rows.geo_id)<=set(review.geo_id):raise ValueError('reference market outside Local universe')
    eligible,combined,_,source_lineages,_=compose_verified_inventory(db,R3_SHA,inventory,INVENTORY_ID,mapping,MAPPING_SHA)
    if len(eligible)!=139:raise ValueError('eligible ZIP universe mismatch')
    _,_,records,_=verify_supplement_inventory(inventory,INVENTORY_ID,MAPPING_SHA);_,omissions=reconcile_observations(records)
    rebuilt=calculate(eligible,combined,review,config,omissions=omissions,mapping=approved);rebuilt['acs_mapping_lineage']=source_lineages[0]
    persisted={name:pd.read_parquet(baseline/f'{name}.parquet') for name in STAGES}
    reconciliation=reconcile_incumbent(persisted,rebuilt)
    control=controls(eligible,combined,review,config,omissions=omissions,mapping=approved,incumbent=rebuilt)
    prior_tables={name:pd.read_parquet(lc1/f'{name}.parquet') for name in ('feature_anatomy','candidate_metrics','axis_chronology','coordinate_chronology')}
    control_check=control_reconciliation(control,prior_tables)
    candidate_results,invariance=candidates(eligible,combined,review,config,control,omissions=omissions,mapping=approved)
    with duckdb.connect(str(db),read_only=True) as con:
        volume=con.execute("SELECT geo_id,date,value FROM fact_timeseries WHERE source_id='redfin' AND metric_id='homes_sold' AND property_type_id='all' AND date<=DATE '2026-08-31'").fetchdf()
    volume=volume[volume.geo_id.isin(set(eligible.geo_id))].copy()
    tables=campaign_review(candidate_results,review,reference_rows,volume)
    tables['lc1_control_reconciliation']=control_check
    tables['same_window_invariance']=invariance
    tables['incumbent_reconciliation']=reconciliation
    from regime.diagnostics.local_lc2 import PRICE_WEIGHTS,INVENTORY_WEIGHTS
    registry=[]
    for prefix,grid,window in [('P',PRICE_WEIGHTS,12),('I',INVENTORY_WEIGHTS,9)]:
        for i,weights in enumerate(grid):registry.append({'scenario_id':f'LC2-{prefix}{i}','ma_months':window,'level':weights[0],'short':weights[1],'long':weights[2],'winner_selected':False})
    registry.extend([{'scenario_id':'LC2-P-MA9','ma_months':9,'level':35,'short':20,'long':45,'winner_selected':False},{'scenario_id':'LC2-I-MA12','ma_months':12,'level':40,'short':15,'long':45,'winner_selected':False}])
    tables['scenario_registry']=pd.DataFrame(registry)
    if before!={str(p):sha256_file(p) for p in input_paths} or not baseline_store.verify_run(BASELINE)['hash_matches'].all():raise ValueError('frozen input changed during review')
    output.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.lc2-',dir=output.parent) as tmp:
        tmp=Path(tmp);write_review(tables,tmp);write_decomposition_charts(tables,tmp);annotate_chart_labels(tmp)
        info={'schema_version':'local_lc2_review_v1','lc1_manifest_sha256':lc1_manifest_sha256,'lc1_reviewed_archive_sha256':LC1_REVIEWED_ARCHIVE_SHA256,'baseline_run_id':BASELINE,'baseline_manifest_sha256':before[str(baseline/'manifest.json')],
            'serving_db_sha256':R3_SHA,'supplement_inventory_id':INVENTORY_ID,'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA,
            'acceptance_identity':accepted['acceptance_identity'],'reference_manifest_sha256':before[str(reference)],'config_hashes':config_hashes,
            'git_sha':subprocess.run(['git','rev-parse','HEAD'],capture_output=True,text=True,check=True).stdout.strip(),
            'git_dirty':bool(subprocess.run(['git','status','--porcelain'],capture_output=True,text=True,check=True).stdout.strip()),
            'python_version':sys.version,'pandas_version':pd.__version__,'numpy_version':np.__version__,'duckdb_version':duckdb.__version__,'pyarrow_version':pyarrow.__version__,'platform':platform.platform(),
            'cutoff':'2026-08-31','raw_reference':'oriented exact-calendar 12-month change of unsmoothed canonical input, no crossing invalidation or material 2021 boundary',
            'turn_detector':'Macro persistence=2, fixed/adaptive prominence; match within 3 calendar months',
            'pooling':'median of per-market statistics; no reliability exclusion threshold',
            'point_in_time_reconstruction':False,'automatic_winner':False,
            'input_sha256':before,'outputs':{p.name:sha256_file(p) for p in sorted(tmp.iterdir()) if p.is_file()}}
        (tmp/'manifest.json').write_text(json.dumps(info,sort_keys=True,indent=2)+'\n',encoding='utf-8')
        # Claim a new directory exclusively, then link each completed file.
        # This cannot replace an existing review, even if one appears during computation.
        if before!={str(p):sha256_file(p) for p in input_paths} or not baseline_store.verify_run(BASELINE)['hash_matches'].all():raise ValueError('frozen input changed while writing review')
        output.mkdir(exist_ok=False)
        for item in sorted(tmp.iterdir(),key=lambda p:(p.name=='manifest.json',p.name)):
            os.link(item,output/item.name)
    return info


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('baseline','serving-db','inventory','mapping','evidence','acceptance','reference-manifest','lc1','output'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--lc1-manifest-sha256',required=True);a=p.parse_args();result=run(baseline=a.baseline,db=a.serving_db,inventory=a.inventory,mapping=a.mapping,evidence=a.evidence,acceptance=a.acceptance,reference=a.reference_manifest,lc1=a.lc1,lc1_manifest_sha256=a.lc1_manifest_sha256,output=a.output)
    print('L-C2 evidence created; automatic winner:',result['automatic_winner'])
if __name__=='__main__':main()
