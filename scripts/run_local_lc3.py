"""Run one combined Local L-C3 candidate against frozen reviewed inputs."""
from __future__ import annotations
import argparse,hashlib,json,platform,subprocess,sys,time
from pathlib import Path
import numpy as np
import pandas as pd
from regime.artifacts import RegimeArtifactStore
from regime.diagnostics.local_lc1 import compare_frames,STAGES
from regime.diagnostics.local_lc3 import candidate_config_combined,axis_reconcile,review,CUTOFF
from regime.diagnostics.price_final_ma_calibration import _svg
from regime.local_acs5_input import compose_verified_inventory,verify_supplement_inventory
from regime.local_lb1 import CONFIG_FILES,EVIDENCE_SHA,GEO_MANIFEST,INVENTORY_ID,MAPPING_SHA,R3_SHA,calculate,continuity_review,load_config
from regime.serving_input import sha256_file
from scripts.review_local_lb1 import references
from sources.census_acs.local_zcta import reconcile_observations
from sources.census_acs.local_zcta_batch import load_acceptance

BASELINE='local_lb1_august_2026_r3_v1'
LB1_SHA='6a7f81043cf342c4b44de2fec32a0226019afb648e896d5fce95c0feccc2502a'
LC1_SHA='7df56ac48fe4a85ed65e565608056622dfe1e5c7cef73b4006433370d011c640'
LC2_SHA='ecbdbb4fe6f2447bf47b00a6de525826445b93ad31a20ebe6d0daf6b7cb81e04'


def reviewed(path,expected,schema):
    path=Path(path);mf=path/'manifest.json'
    if sha256_file(mf)!=expected:raise ValueError(f'{schema}: reviewed manifest hash mismatch')
    obj=json.loads(mf.read_text());files=obj.get('outputs',{})
    if obj.get('schema_version')!=schema or not files:raise ValueError(f'{schema}: invalid manifest')
    for name,digest in files.items():
        if Path(name).name!=name or not (path/name).is_file() or sha256_file(path/name)!=digest:raise ValueError(f'{schema}: output hash mismatch: {name}')
    return obj


def run(*,baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,lc2,root,run_id):
    baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,lc2,root=map(Path,(baseline,db,inventory,mapping,evidence,acceptance,reference,lc1,lc2,root))
    if not run_id.startswith('local_lc3_'):raise ValueError('run_id must start with local_lc3_')
    store=RegimeArtifactStore(root);out=store.run_dir(run_id)
    if out.exists():raise FileExistsError(out)
    if any(out.resolve().is_relative_to(p.resolve()) for p in (baseline,db.parent,inventory.parent,lc1,lc2,Path('artifacts/local_regime_l0'))):raise ValueError('output overlaps frozen inputs')
    started=time.monotonic();previous=started;timings={}
    def step(name):
        nonlocal previous
        now=time.monotonic();timings[name]={'stage':round(now-previous,3),'total':round(now-started,3)};previous=now
        print(f'[L-C3] {name}: {timings[name]["stage"]:.1f}s stage, {timings[name]["total"]:.1f}s total',flush=True)
    step('verify_inputs_start')
    if baseline.name!=BASELINE or sha256_file(baseline/'manifest.json')!=LB1_SHA:raise ValueError('L-B1 manifest identity mismatch')
    base_store=RegimeArtifactStore(baseline.parent);base_manifest=base_store.read_manifest(BASELINE);check=base_store.verify_run(BASELINE)
    if base_manifest.get('status')!='complete' or check.empty or not check['exists'].all() or not check['hash_matches'].all():raise ValueError('L-B1 integrity failure')
    m1=reviewed(lc1,LC1_SHA,'local_lc1_review_v1');m2=reviewed(lc2,LC2_SHA,'local_lc2_review_v1')
    config_hashes={str(p):sha256_file(p) for p in CONFIG_FILES}
    expected={'baseline_run_id':BASELINE,'baseline_manifest_sha256':LB1_SHA,'serving_db_sha256':R3_SHA,'supplement_inventory_id':INVENTORY_ID,'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA,'reference_manifest_sha256':sha256_file(reference),'config_hashes':config_hashes}
    for mf in (m1,m2):
        if any(mf.get(k)!=v for k,v in expected.items()):raise ValueError('reviewed input provenance mismatch')
    if m2.get('lc1_manifest_sha256')!=LC1_SHA:raise ValueError('L-C2 is not bound to reviewed L-C1')
    if sha256_file(db)!=R3_SHA or sha256_file(mapping)!=MAPPING_SHA or sha256_file(evidence)!=EVIDENCE_SHA:raise ValueError('source identity mismatch')
    reference_rows=references(reference)
    if len(reference_rows)!=18:raise ValueError('reference manifest must retain 18 selections')
    input_paths=sorted({p for root_path in (baseline,inventory.parent,lc1,lc2) for p in root_path.rglob('*') if p.is_file()}|{db,mapping,evidence,acceptance,reference})
    if any(p.is_symlink() for p in input_paths):raise ValueError('symlink in frozen inputs')
    before={str(p):sha256_file(p) for p in input_paths}
    accepted=load_acceptance(acceptance)
    if any(mf.get('acceptance_identity')!=accepted['acceptance_identity'] for mf in (m1,m2)):raise ValueError('geography acceptance identity mismatch')
    geo=pd.read_csv(GEO_MANIFEST,dtype=str).fillna('');approved=json.loads(mapping.read_text());cohorts=continuity_review(accepted,geo,approved)
    eligible,combined,_,lineage,_=compose_verified_inventory(db,R3_SHA,inventory,INVENTORY_ID,mapping,MAPPING_SHA)
    if len(eligible)!=139:raise ValueError('Local universe mismatch')
    _,_,records,_=verify_supplement_inventory(inventory,INVENTORY_ID,MAPPING_SHA);_,omissions=reconcile_observations(records)
    config=candidate_config_combined(load_config(),pd.read_parquet(lc2/'scenario_registry.parquet'))
    lc1_registry=pd.read_parquet(lc1/'scenario_registry.parquet')
    for sid,window in [('price_affordability_ma12',12),('inventory_ma9',9)]:
        row=lc1_registry[lc1_registry.scenario_id.eq(sid)]
        if len(row)!=1 or int(row.iloc[0].ma_months)!=window:raise ValueError('L-C1 scenario registry mismatch')
    # Feature evidence must agree with the reviewed registries, not just IDs.
    anatomy=pd.read_parquet(lc2/'feature_anatomy.parquet')
    for sid,keys in [('LC2-P2',{'median_sale_price','median_ppsf','price_to_income'}),('LC2-I0',{'active_inventory'})]:
        x=anatomy[anatomy.scenario_id.eq(sid)&anatomy.canonical_metric_key.isin(keys)]
        if set(x.canonical_metric_key)!=keys:raise ValueError('reviewed feature evidence incomplete')
        metric_keys=set(config.metric_dimensions[config.metric_dimensions.canonical_metric_key.isin(keys)].metric_key)
        expected_features=set(config.features[config.features.metric_key.isin(metric_keys)].feature_key)
        if set(x.feature_key)!=expected_features:raise ValueError('reviewed feature definition evidence incomplete')
        expected_weights=config.features.set_index('feature_key').feature_weight.astype(float)
        for key,g in x.groupby('feature_key'):
            if key not in expected_weights or not g.feature_weight.astype(float).eq(expected_weights[key]).all():raise ValueError('reviewed feature weight mismatch')
    step('inputs_verified')
    # The only full calculation in this operation.
    candidate=calculate(eligible,combined,cohorts,config,omissions=omissions,mapping=approved)
    candidate['acs_mapping_lineage']=lineage[0]
    step('combined_scoring_complete')
    compare_frames(pd.read_parquet(baseline/'source_metrics.parquet'),candidate['source_metrics'],STAGES['source_metrics'],require_exact=True)
    aligned=candidate['aligned_metric_scores'];bad=aligned.canonical_metric_key.isin(['population','median_household_income','price_to_income']) & pd.to_datetime(aligned.metric_date).lt('2021-01-01') & pd.to_datetime(aligned.evaluation_date).ge('2021-01-01')
    if bad.any():raise ValueError('ACS geography basis carry-forward violation')
    historical=pd.read_parquet(lc2/'axis_chronology.parquet');p2=historical[historical.scenario_id.eq('LC2-P2')].drop(columns=['scenario_id','comparison_index'],errors='ignore');i0=historical[historical.scenario_id.eq('LC2-I0')].drop(columns=['scenario_id','comparison_index'],errors='ignore')
    base_axes=pd.read_parquet(baseline/'axis_scores.parquet')
    compare_frames(base_axes[base_axes.axis.eq('supply') & pd.to_datetime(base_axes.date).le(CUTOFF)],p2[p2.axis.eq('supply') & pd.to_datetime(p2.date).le(CUTOFF)],STAGES['axis_scores'],require_exact=True)
    native=pd.read_parquet(lc2/'candidate_metrics.parquet');base_native=pd.read_parquet(baseline/'metric_scores.parquet')
    fields=['geo_id','date','canonical_metric_key','metric_score']
    price_keys={'median_sale_price','median_ppsf','price_to_income'};inventory_keys={'active_inventory'}
    p_native=pd.concat([base_native[~base_native.canonical_metric_key.isin(price_keys)][fields],native[native.scenario_id.eq('LC2-P2')][fields]],ignore_index=True)
    i_native=pd.concat([base_native[~base_native.canonical_metric_key.isin(inventory_keys)][fields],native[native.scenario_id.eq('LC2-I0')][fields]],ignore_index=True)
    demand=axis_reconcile(candidate['axis_scores'],p2,'demand',candidate_metrics=candidate['metric_scores'],reviewed_metrics=p_native)
    supply=axis_reconcile(candidate['axis_scores'],i0,'supply',candidate_metrics=candidate['metric_scores'],reviewed_metrics=i_native)
    tables=review({'A':base_axes,'B':p2,'C':candidate['axis_scores']},eligible,reference_rows)
    tables['demand_reconciliation']=demand;tables['supply_reconciliation']=supply
    tables['continuity_cohorts']=cohorts;tables['candidate_maturity']=candidate['coverage_by_cohort']
    stages=[]
    for name in ('source_metrics','features','normalized_features','metric_scores','aligned_metric_scores','dimension_scores','coordinates','regime_assignments'):
        a=pd.read_parquet(baseline/f'{name}.parquet');b=candidate[name]
        for variant,frame in [('A',a),('C',b)]:
            date='evaluation_date' if 'evaluation_date' in frame.columns else 'date'
            x=frame[pd.to_datetime(frame[date]).le(CUTOFF)]
            stages.append({'variant':variant,'stage':name,'rows':len(x),'geographies':x.geo_id.nunique(),'eligible_geographies':len(eligible)})
    tables['stage_coverage']=pd.DataFrame(stages)
    maturity=pd.read_parquet(lc2/'coverage_maturity.parquet');tables['lc2_reviewed_maturity']=maturity[maturity.scenario_id.isin(['LC2-P2','LC2-I0'])].copy()
    step('acceptance_reconciled')
    if before!={str(p):sha256_file(p) for p in input_paths} or not base_store.verify_run(BASELINE)['hash_matches'].all():raise ValueError('frozen inputs changed')
    policy={'scenario_ids':['LC2-P2','LC2-I0'],'features':config.features.fillna('').astype(str).to_dict('records'),'source_metrics':config.source_metrics.fillna('').astype(str).to_dict('records'),'metric_dimensions':config.metric_dimensions.fillna('').astype(str).to_dict('records'),'axes':config.axes.fillna('').astype(str).to_dict('records')}
    policy_hash=hashlib.sha256(json.dumps(policy,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    metadata={'policy':policy,'policy_sha256':policy_hash,'model':'local_lc3_combined_experimental','baseline_manifest_sha256':LB1_SHA,'lc1_manifest_sha256':LC1_SHA,'lc2_manifest_sha256':LC2_SHA,'serving_db_sha256':R3_SHA,'inventory_id':INVENTORY_ID,'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA,'acceptance_identity':accepted['acceptance_identity'],'reference_sha256':sha256_file(reference),'config_hashes':config_hashes,'git_sha':subprocess.run(['git','rev-parse','HEAD'],capture_output=True,text=True,check=True).stdout.strip(),'git_dirty':bool(subprocess.run(['git','status','--porcelain'],capture_output=True,text=True,check=True).stdout.strip()),'python':sys.version,'pandas':pd.__version__,'platform':platform.platform(),'cutoff':'2026-08-31','source_hashes':before,'promotion':False,'point_in_time_reconstruction':False,'timings_seconds':timings}
    root.mkdir(parents=True,exist_ok=True);out.mkdir(exist_ok=False)
    store.initialize_run(run_id,experiment_id='local_lc3_combined_acceptance',metadata=metadata,overwrite=True)
    for name,frame in candidate.items():
        if isinstance(frame,pd.DataFrame):store.write_dataframe(run_id,'candidate_'+name,frame)
    for name,frame in tables.items():store.write_dataframe(run_id,'review_'+name,frame)
    charts=[]
    for geo_id in sorted(reference_rows.geo_id):
        g=tables['reference_trajectories'];g=g[g.geo_id.eq(geo_id)]
        for field in ('demand_strength_score','supply_pressure_score'):
            series=[(name,x[['date',field]].rename(columns={field:'value'})) for name,x in g.groupby('variant') if not x.empty]
            if series:
                filename=f'{geo_id}__{field}.svg';_svg(out/filename,series,f'{geo_id}: {field} A / B / C');charts.append(filename)
    comparisons=tables['comparison'];lines=['# Local L-C3 experimental acceptance','',f'Eligible ZIPs: {len(eligible)}; reference selections: {len(reference_rows)}.','',f'Cutoff: {CUTOFF.date()}. No automatic promotion or point-in-time reconstruction.','']
    for name,g in comparisons.groupby('comparison'):
        both=g[g.coverage_status.eq('both')];d=both.demand_strength_score_delta.abs();s=both.supply_pressure_score_delta.abs()
        lines.append(f'{name}: {len(both)} common months, {int(both.major_changed.sum())} major and {int(both.minor_changed.sum())} minor label changes; {int(g.coverage_status.eq("left_only").sum())} lost and {int(g.coverage_status.eq("right_only").sum())} new. Median absolute Demand change {d.median():.6g}; Supply change {s.median():.6g}. Lost coverage and label changes require review.')
    (out/'summary.md').write_text('\n'.join(lines)+'\n')
    extra={name:sha256_file(out/name) for name in [*charts,'summary.md']};step('artifacts_written')
    if before!={str(p):sha256_file(p) for p in input_paths}:raise ValueError('frozen input changed while writing')
    store.update_manifest(run_id,status='complete',metadata_updates={'extra_files':extra,'timings_seconds':timings})
    checks=store.verify_run(run_id)
    if checks.empty or not checks['exists'].all() or not checks['hash_matches'].all():raise ValueError('candidate artifact integrity failed')
    step('integrity_verified');store.update_manifest(run_id,metadata_updates={'timings_seconds':timings});return out


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('baseline','serving-db','inventory','mapping','evidence','acceptance','reference-manifest','lc1','lc2','artifact-root','run-id'):p.add_argument('--'+name,required=True)
    a=p.parse_args();print(run(baseline=a.baseline,db=a.serving_db,inventory=a.inventory,mapping=a.mapping,evidence=a.evidence,acceptance=a.acceptance,reference=a.reference_manifest,lc1=a.lc1,lc2=a.lc2,root=a.artifact_root,run_id=a.run_id))
if __name__=='__main__':main()
