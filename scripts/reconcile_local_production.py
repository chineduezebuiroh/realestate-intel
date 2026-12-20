"""Read-only exact L-C3 equivalence; never changes either immutable run."""
from __future__ import annotations
import argparse,hashlib,json
from pathlib import Path
import pandas as pd
from pandas.testing import assert_frame_equal
from regime.artifacts import RegimeArtifactStore
from regime.local_production import MODEL,config_identity,load_config,geography_status,reporting_coverage
from regime.serving_input import sha256_file

LC3_MANIFEST='ed4957f315a6aeb52d6875137fe1d04e48e787b29ccfa3ecbf587e1758d52384'
LC3_POLICY='5e7fd9a2f641307130d913f68b66dc1f226e0925c1bb4a9c656a14159cdefad6'
KEYS={'eligible_geographies':['geo_id'],'continuity_cohorts':['geo_id'],'invalidation_windows':['geo_id','canonical_metric_key','invalid_from','reason'],'basis_carry_forward_suppression':['geo_id','evaluation_date','canonical_metric_key','metric_date'],'source_metrics':['geo_id','date','canonical_metric_key'],'derived_lineage':['geo_id','date','derived_metric_key','component_metric_key'],'acs_mapping_lineage':['geo_id','date','canonical_metric_key'],'features':['geo_id','date','canonical_metric_key','feature_key'],'normalized_features':['geo_id','date','canonical_metric_key','feature_key'],'metric_scores':['geo_id','date','canonical_metric_key'],'aligned_metric_scores':['geo_id','evaluation_date','canonical_metric_key'],'dimension_scores':['geo_id','date','dimension'],'axis_scores':['geo_id','date','axis'],'coordinates':['geo_id','date'],'geometry':['geo_id','date'],'regime_assignments':['geo_id','date'],'feature_contributions':['geo_id','date','canonical_metric_key','feature_key'],'metric_contributions':['geo_id','evaluation_date','canonical_metric_key'],'dimension_contributions':['geo_id','date','dimension','axis'],'coverage_by_cohort':['stage','cohort'],'freshness_components':['geo_id','date','derived_metric_key','component_metric_key'],'freshness_derived':['geo_id','date','derived_metric_key']}


def check_run(path):
    path=Path(path);store=RegimeArtifactStore(path.parent);manifest=store.read_manifest(path.name);v=store.verify_run(path.name)
    if manifest.get('status')!='complete' or v.empty or not v['exists'].all() or not v['hash_matches'].all():raise ValueError('run integrity failure')
    return store,manifest


def verify_policy(manifest):
    meta=manifest.get('metadata',{});policy=meta.get('policy')
    if not isinstance(policy,dict) or meta.get('policy_sha256')!=LC3_POLICY or hashlib.sha256(json.dumps(policy,sort_keys=True,separators=(',',':')).encode()).hexdigest()!=LC3_POLICY:raise ValueError('reviewed L-C3 policy identity mismatch')
    cfg=load_config()
    for name,frame in [('features',cfg.features),('source_metrics',cfg.source_metrics),('metric_dimensions',cfg.metric_dimensions),('axes',cfg.axes)]:
        expected=pd.DataFrame(policy[name]);actual=frame.copy()
        if name=='features':
            expected=expected.drop(columns='notes',errors='ignore');actual=actual.drop(columns='notes',errors='ignore')
            expected['feature_weight']=pd.to_numeric(expected.feature_weight);actual['feature_weight']=pd.to_numeric(actual.feature_weight)
        if set(actual.columns)!=set(expected.columns):raise ValueError('production policy schema mismatch: '+name)
        try:assert_frame_equal(actual[expected.columns].reset_index(drop=True),expected.reset_index(drop=True),check_dtype=False,check_exact=True)
        except AssertionError as exc:raise ValueError('production policy differs from reviewed L-C3: '+name) from exc


def ordered(frame,keys):
    if set(keys)-set(frame.columns) or frame.duplicated(keys).any():raise ValueError('missing or duplicate analytical key')
    return frame.sort_values(keys,kind='mergesort').reset_index(drop=True)


def reconcile(*,production,lc3,output):
    production,lc3,output=map(Path,(production,lc3,output))
    if output.exists():raise FileExistsError(output)
    if any(output.resolve().is_relative_to(p.resolve()) for p in (production,lc3)):raise ValueError('report overlaps immutable input')
    if sha256_file(lc3/'manifest.json')!=LC3_MANIFEST:raise ValueError('L-C3 manifest identity mismatch')
    ps,pm=check_run(production);ls,lm=check_run(lc3);verify_policy(lm)
    if pm.get('metadata',{}).get('model_id')!=MODEL or pm['metadata'].get('configuration_identity')!=config_identity()[0]:raise ValueError('production run configuration mismatch')
    prodmeta=pm['metadata'];reviewmeta=lm.get('metadata',{})
    for prodkey,reviewkey in [('serving_db_sha256','serving_db_sha256'),('inventory_id','inventory_id'),('mapping_sha256','mapping_sha256'),('evidence_sha256','evidence_archive_sha256'),('acceptance_identity','acceptance_identity')]:
        if not prodmeta.get(prodkey) or prodmeta.get(prodkey)!=reviewmeta.get(reviewkey):raise ValueError('production and L-C3 input identity mismatch: '+prodkey)
    if pm['metadata'].get('reporting_month')!='2026-08':raise ValueError('August 2026 comparison required')
    before={str(p):sha256_file(p) for root in (production,lc3) for p in root.rglob('*') if p.is_file()}
    results=[];cutoff=pd.Timestamp('2026-08-31')
    for name,keys in KEYS.items():
        actual=ps.read_dataframe(production.name,name);expected=ls.read_dataframe(lc3.name,'candidate_'+name)
        if set(actual.columns)!=set(expected.columns):raise ValueError('analytical schema mismatch: '+name)
        actual=ordered(actual[expected.columns],keys);expected=ordered(expected,keys)
        try:assert_frame_equal(actual,expected,check_dtype=False,check_exact=True)
        except AssertionError as exc:raise ValueError('full-history analytical mismatch: '+name) from exc
        date='evaluation_date' if 'evaluation_date' in expected else 'date' if 'date' in expected else None
        if date:
            a=actual[pd.to_datetime(actual[date]).le(cutoff)].reset_index(drop=True);b=expected[pd.to_datetime(expected[date]).le(cutoff)].reset_index(drop=True)
            try:assert_frame_equal(a,b,check_dtype=False,check_exact=True)
            except AssertionError as exc:raise ValueError('cutoff analytical mismatch: '+name) from exc
            cutoff_rows=len(b)
        else:cutoff_rows=len(expected)
        results.append({'artifact':name,'full_history_rows':len(expected),'cutoff_rows':cutoff_rows,'exact':True})
    status=ps.read_dataframe(production.name,'geography_status');
    if len(status)!=139 or status.geo_id.duplicated().any():raise ValueError('geography status universe mismatch')
    eligible=ps.read_dataframe(production.name,'eligible_geographies');assign=ps.read_dataframe(production.name,'regime_assignments')
    expected_status=geography_status(eligible,assign,cutoff)
    try:assert_frame_equal(ordered(status,['geo_id']),ordered(expected_status,['geo_id']),check_dtype=False,check_exact=True)
    except AssertionError as exc:raise ValueError('reporting geography status mismatch') from exc
    report_frames={name:ps.read_dataframe(production.name,name) for name in ('source_metrics','features','normalized_features','metric_scores','aligned_metric_scores','dimension_scores','coordinates','regime_assignments')}
    cohorts=ps.read_dataframe(production.name,'continuity_cohorts');coverage=ps.read_dataframe(production.name,'reporting_coverage_by_cohort')
    expected_coverage=reporting_coverage(eligible,report_frames,cohorts,cutoff)
    try:assert_frame_equal(ordered(coverage,['stage','cohort']),ordered(expected_coverage,['stage','cohort']),check_dtype=False,check_exact=True)
    except AssertionError as exc:raise ValueError('reporting maturity coverage mismatch') from exc
    latest=pd.to_datetime(report_frames['aligned_metric_scores'].evaluation_date).max()
    if pm['metadata'].get('reporting_date')!=str(cutoff.date()) or pm['metadata'].get('latest_engine_evaluation_date')!=(str(latest.date()) if pd.notna(latest) else None) or pm['metadata'].get('historical_score_semantics')!='full_snapshot_restated':raise ValueError('reporting or engine evaluation metadata mismatch')
    if before!={str(p):sha256_file(p) for root in (production,lc3) for p in root.rglob('*') if p.is_file()}:raise ValueError('run input changed during reconciliation')
    output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
    pd.DataFrame(results).to_csv(output/'analytical_equivalence.csv',index=False)
    summary={'lc3_manifest_sha256':LC3_MANIFEST,'lc3_policy_sha256':LC3_POLICY,'production_manifest_sha256':sha256_file(production/'manifest.json'),'reporting_cutoff':str(cutoff.date()),'reporting_date':pm['metadata']['reporting_date'],'latest_engine_evaluation_date':pm['metadata']['latest_engine_evaluation_date'],'historical_score_semantics':'full_snapshot_restated','eligible_geographies':len(status),'ever_classified':int(status.ever_classified.sum()),'classified_at_cutoff':int(status.classified_at_cutoff.sum()),'insufficient_evidence_at_cutoff':int(status.status.eq('insufficient_evidence').sum()),'schema_differences':'Production adds geography_status, reporting_coverage_by_cohort and production provenance; analytical artifact columns are identical.','exact_full_history':True,'exact_cutoff':True}
    (output/'summary.json').write_text(json.dumps(summary,sort_keys=True,indent=2)+'\n');return summary


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('production','lc3','output'):p.add_argument('--'+name,required=True)
    a=p.parse_args();print(json.dumps(reconcile(production=a.production,lc3=a.lc3,output=a.output),indent=2))
if __name__=='__main__':main()
