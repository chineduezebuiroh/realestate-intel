"""Read-only L-B1/L-B0 review through August 2026; never modifies either run."""
from __future__ import annotations
import argparse,hashlib,json
from pathlib import Path
import pandas as pd
from regime.artifacts import RegimeArtifactStore

CUTOFF=pd.Timestamp('2026-08-31')


def references(path):
    """Read explicit existing L-B0.6 IDs, retaining supplied selection labels."""
    if path.suffix.lower()=='.csv':
        rows=pd.read_csv(path,dtype=str).fillna('').to_dict('records')
    else:
        obj=json.loads(path.read_text());rows=[]
        def visit(value,label=''):
            if isinstance(value,dict):
                if 'geo_id' in value:rows.append({**value,'selection_group':value.get('selection_group',value.get('group',label))})
                else:
                    for k,v in value.items():visit(v,k)
            elif isinstance(value,list):
                for v in value:visit(v,label)
            elif isinstance(value,str) and value.endswith('__zip'):rows.append({'geo_id':value,'selection_group':label})
        visit(obj)
    result=[]
    for r in rows:
        geo=str(r.get('geo_id',''));group=str(r.get('reference_role') or r.get('selection_group') or r.get('group') or r.get('category') or '')
        if not geo.endswith('__zip') or not group:raise ValueError('reference manifest has an unresolved ZIP identity or selection role')
        result.append({**r,'geo_id':geo,'selection_group':group})
    if not result or len({r['geo_id'] for r in result})!=len(result):raise ValueError('reference manifest must contain distinct ZIP geo_id and selection group')
    return pd.DataFrame(result)


def load_run(root,run_id):
    store=RegimeArtifactStore(root);manifest=store.read_manifest(run_id)
    if manifest.get('status')!='complete':raise ValueError('run is not complete')
    checks=store.verify_run(run_id)
    if checks.empty or not checks['exists'].all() or not checks['hash_matches'].all():raise ValueError('run artifact integrity failure')
    return store,manifest


def load(store,run_id,name):
    data=pd.read_parquet(store.artifact_path(run_id,name))
    for col in ('date','evaluation_date','metric_date'):
        if col in data.columns:data[col]=pd.to_datetime(data[col])
    col='evaluation_date' if 'evaluation_date' in data else 'date' if 'date' in data else None
    return data[data[col]<=CUTOFF].copy() if col else data


def persistence(frame,model):
    x=frame.sort_values(['geo_id','date']).copy();prior=x.groupby('geo_id').major_regime.shift();dates=x.groupby('geo_id').date.shift()
    consecutive=x.date.dt.to_period('M').astype('int64')-dates.dt.to_period('M').astype('int64')==1
    x['comparable_previous']=consecutive & prior.notna()
    x['transition']=x.comparable_previous & x.major_regime.ne(prior)
    x['persistence_run']=(~x.comparable_previous | x.transition).groupby(x.geo_id).cumsum()
    x['model']=model
    return x


def review(*,lb0_root,lb0_id,lb1_root,lb1_id,reference_manifest,output):
    reference_manifest=Path(reference_manifest);output=Path(output)
    if output.exists():raise FileExistsError(output)
    if any(output.resolve().is_relative_to((Path(root)/rid).resolve()) for root,rid in ((lb0_root,lb0_id),(lb1_root,lb1_id))):raise ValueError('review output cannot be inside an input run')
    refs=references(reference_manifest);baseline,bm=load_run(lb0_root,lb0_id);candidate,cm=load_run(lb1_root,lb1_id)
    if bm.get('metadata',{}).get('serving_db_sha256')!=cm.get('metadata',{}).get('serving_db_sha256'):raise ValueError('run serving database hashes differ')
    cohort=load(candidate,lb1_id,'continuity_cohorts')[['geo_id','cohort']]
    if len(cohort)!=139 or cohort.geo_id.duplicated().any():raise ValueError('continuity universe mismatch')
    if not set(refs.geo_id)<=set(cohort.geo_id):raise ValueError('reference geography outside Local universe')
    output.mkdir(parents=True,exist_ok=False)
    metadata={'cutoff':'2026-08-31','lb0_run_id':lb0_id,'lb1_run_id':lb1_id,'serving_db_sha256':bm['metadata']['serving_db_sha256'],
        'reference_manifest_sha256':hashlib.sha256(reference_manifest.read_bytes()).hexdigest(),
        'point_in_time_reconstruction':False,'selection_manifest_modified':False}
    (output/'review_manifest.json').write_text(json.dumps(metadata,sort_keys=True,indent=2)+'\n')
    refs.merge(cohort,on='geo_id').to_csv(output/'reference_selection.csv',index=False)
    stage=[]; attrition=[]
    universe=cohort.groupby('cohort').geo_id.nunique().to_dict()
    for model,store,rid in [('lb0',baseline,lb0_id),('lb1',candidate,lb1_id)]:
        for name in ('eligible_geographies','source_metrics','features','normalized_features','metric_scores','aligned_metric_scores','dimension_scores','coordinates','regime_assignments'):
            frame=load(store,rid,name);x=frame.merge(cohort,on='geo_id',how='left');datecol='evaluation_date' if 'evaluation_date' in x else 'date' if 'date' in x else None
            observed=x.groupby('cohort').geo_id.nunique().to_dict()
            attrition.extend({'model':model,'stage':name,'cohort':k,'eligible_geographies':n,'observed_geographies':int(observed.get(k,0)),'missing_geographies':n-int(observed.get(k,0))} for k,n in sorted(universe.items()))
            group=['cohort']+(['canonical_metric_key'] if 'canonical_metric_key' in x else ['dimension'] if 'dimension' in x else [])
            for key,g in x.groupby(group,dropna=False):
                key=key if isinstance(key,tuple) else (key,)
                row={'model':model,'stage':name,'cohort':key[0],'metric_or_dimension':key[1] if len(key)>1 else '', 'rows':len(g),'geographies':g.geo_id.nunique(),'first_date':g[datecol].min() if datecol else None,'last_date':g[datecol].max() if datecol else None}
                if 'metric_age_days' in g:row['median_metric_age_days']=g.metric_age_days.median();row['max_metric_age_days']=g.metric_age_days.max()
                stage.append(row)
    pd.DataFrame(stage).to_csv(output/'coverage_maturity_freshness_by_cohort.csv',index=False)
    pd.DataFrame(attrition).to_csv(output/'stage_attrition_by_cohort.csv',index=False)
    for name in ('feature_contributions','metric_contributions','dimension_contributions','freshness_components','freshness_derived','basis_carry_forward_suppression'):
        frame=load(candidate,lb1_id,name);frame.merge(cohort,on='geo_id',how='left').to_csv(output/f'{name}.csv',index=False)
    for name in ('source_metrics','features','normalized_features','metric_scores','aligned_metric_scores','dimension_scores','coordinates','regime_assignments'):
        frame=load(candidate,lb1_id,name);frame.merge(refs,on='geo_id').merge(cohort,on='geo_id').to_csv(output/f'reference_{name}.csv',index=False)
    lb0=load(baseline,lb0_id,'regime_assignments');lb1=load(candidate,lb1_id,'regime_assignments')
    compare=lb0.merge(lb1,on=['geo_id','date'],how='outer',suffixes=('_lb0','_lb1'),indicator=True).merge(cohort,on='geo_id',how='left')
    compare['demand_change']=compare.demand_strength_score_lb1-compare.demand_strength_score_lb0
    compare['supply_change']=compare.supply_pressure_score_lb1-compare.supply_pressure_score_lb0
    compare.to_csv(output/'coordinates_and_regimes_comparison.csv',index=False)
    sequences=pd.concat([persistence(lb0,'lb0'),persistence(lb1,'lb1')],ignore_index=True)
    summary=sequences.groupby(['model','geo_id']).agg(observations=('major_regime','size'),transitions=('transition','sum'),comparable_month_pairs=('comparable_previous','sum')).reset_index()
    summary['transition_frequency']=summary.transitions/summary.comparable_month_pairs.replace(0,float('nan'))
    runs=sequences.groupby(['model','geo_id','persistence_run']).size().groupby(['model','geo_id']).agg(['mean','max']).reset_index().rename(columns={'mean':'mean_persistence_months','max':'max_persistence_months'})
    summary=summary.merge(runs,on=['model','geo_id'],validate='one_to_one')
    summary.merge(cohort,on='geo_id',how='left').to_csv(output/'persistence_and_transitions.csv',index=False)
    for store,rid in ((baseline,lb0_id),(candidate,lb1_id)):
        check=store.verify_run(rid)
        if not check['exists'].all() or not check['hash_matches'].all():raise ValueError('input run changed during review')
    if hashlib.sha256(reference_manifest.read_bytes()).hexdigest()!=metadata['reference_manifest_sha256']:raise ValueError('reference manifest changed during review')
    return metadata


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('lb0-root','lb0-id','lb1-root','lb1-id','reference-manifest','output'):p.add_argument('--'+name,required=True)
    a=p.parse_args();print(json.dumps(review(lb0_root=a.lb0_root,lb0_id=a.lb0_id,lb1_root=a.lb1_root,lb1_id=a.lb1_id,reference_manifest=a.reference_manifest,output=a.output),sort_keys=True))
if __name__=='__main__':main()
