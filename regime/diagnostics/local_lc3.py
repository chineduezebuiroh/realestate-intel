"""Read-only comparisons and conservative axis reconciliation for Local L-C3."""
from __future__ import annotations
import numpy as np
import pandas as pd
from regime._00_config_loader import RegimeConfig, validate_regime_config
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.diagnostics.local_lc1 import candidate_config
from regime.diagnostics.local_lc2 import weight_config
from regime.diagnostics.local_lc1 import FAMILIES, _series_stats
from scripts.review_local_lb1 import persistence

CUTOFF=pd.Timestamp('2026-08-31')


def candidate_config_combined(base,registry):
    expected={'LC2-P2':(12,35,30,35),'LC2-I0':(9,40,15,45)}
    for sid,values in expected.items():
        row=registry[registry.scenario_id.eq(sid)]
        if len(row)!=1 or tuple(int(row.iloc[0][c]) for c in ('ma_months','level','short','long'))!=values:raise ValueError('reviewed scenario registry mismatch')
    p=weight_config(base,'price_affordability',(35,30,35))
    c=candidate_config(p,'inventory',9)
    validate_regime_config(c)
    for family,window,weights in [('price_affordability',12,(.35,.30,.35)),('inventory',9,(.40,.15,.45))]:
        metric_keys=set(c.metric_dimensions[c.metric_dimensions.canonical_metric_key.isin(FAMILIES[family])].metric_key)
        for metric in metric_keys:
            f=c.features[c.features.metric_key.eq(metric)].set_index('feature_type')
            for kind,weight,transform,suffix in [('level',weights[0],'ma_level','m'),('short_term_change',weights[1],'ma_pct_change','m/lag3m'),('long_term_change',weights[2],'ma_pct_change','m/lag12m')]:
                if kind not in f.index or float(f.loc[kind,'feature_weight'])!=weight or f.loc[kind,'transform']!=transform or f.loc[kind,'feature_window']!=str(window)+suffix:raise ValueError('candidate feature definition mismatch')
    return c


def filtered(frame,column='date'):
    q=frame.copy();q[column]=pd.to_datetime(q[column]);return q[q[column].le(CUTOFF)].copy()


def axis_reconcile(candidate,reviewed,axis,*,candidate_metrics=None,reviewed_metrics=None):
    """Never excuse a value mismatch; characterize calendar-only key gaps."""
    keys=['geo_id','date','axis'];a=filtered(reviewed);b=filtered(candidate)
    a=a[a.axis.eq(axis)];b=b[b.axis.eq(axis)]
    if a.duplicated(keys).any() or b.duplicated(keys).any():raise ValueError('duplicate axis key')
    r=a[keys+['axis_score']].merge(b[keys+['axis_score']],on=keys,how='outer',suffixes=('_reviewed','_combined'),indicator=True)
    r['difference']=r.axis_score_combined-r.axis_score_reviewed
    r['status']=r['_merge'].astype(str);r['explanation']=''
    both=r._merge.eq('both');r.loc[both,'explanation']='exact_common_key'
    if not np.isfinite(r.loc[both,'difference']).all() or r.loc[both,'difference'].ne(0).any():raise ValueError(f'{axis}: unexplained common-key score discrepancy')
    # As-of calendars are the month-end union of native metric-score dates.
    # Persisted native rows allow us to prove calendar gaps and first-score
    # maturity without guessing from the absence of an axis observation.
    left=r._merge.eq('left_only');right=r._merge.eq('right_only')
    def calendar(metrics):
        if metrics is None:return None
        return set((pd.to_datetime(metrics.date)+pd.offsets.MonthEnd(0)).dropna())
    review_dates=calendar(reviewed_metrics);candidate_dates=calendar(candidate_metrics)
    if candidate_dates is not None:r.loc[left & ~r.date.isin(candidate_dates),'explanation']='combined_evaluation_calendar_absent'
    if review_dates is not None:r.loc[right & ~r.date.isin(review_dates),'explanation']='reviewed_evaluation_calendar_absent'
    axis_metrics={'demand':{'median_sale_price','median_ppsf','price_to_income'},'supply':{'active_inventory'}}[axis]
    def before_first(metrics,geo,date):
        if metrics is None:return False
        q=metrics[metrics.geo_id.eq(geo)&metrics.canonical_metric_key.isin(axis_metrics)&pd.to_datetime(metrics.date).le(date)]
        return q.empty
    for idx,row in r[(~both)&r.explanation.eq('')].iterrows():
        missing=candidate_metrics if row['_merge']=='left_only' else reviewed_metrics
        if before_first(missing,row.geo_id,row.date):r.at[idx,'explanation']='combined_no_mature_axis_metrics' if row['_merge']=='left_only' else 'reviewed_no_mature_axis_metrics'
    unexplained=(~both)&r.explanation.eq('')
    if unexplained.any():
        sample=r.loc[unexplained,keys+['status']].head(10).to_dict('records')
        raise ValueError(f'{axis}: unresolved availability or maturity discrepancy ({int(unexplained.sum())} keys); first keys: {sample}')
    return r.drop(columns='_merge')


def reconstruct(axes):
    return assign_regimes(assign_geometry(build_coordinates(axes)),regime_type='local')


def review(variants,eligible,references):
    if len(eligible)!=139 or eligible.geo_id.duplicated().any():raise ValueError('eligible universe must have 139 distinct ZIPs')
    if len(references)!=18 or references.geo_id.duplicated().any() or not set(references.geo_id)<=set(eligible.geo_id):raise ValueError('reference selection mismatch')
    regimes={name:filtered(reconstruct(axes)) for name,axes in variants.items()}
    comparisons=[]
    for left,right in [('A','B'),('B','C'),('A','C')]:
        q=regimes[left].merge(regimes[right],on=['geo_id','date'],how='outer',suffixes=('_control','_candidate'),indicator=True)
        q['comparison']=f'{left}_vs_{right}';q['coverage_status']=q._merge.astype(str)
        for field in ('supply_pressure_score','demand_strength_score','regime_strength','angle_degrees','distance_to_boundary_degrees'):
            q[field+'_delta']=q[field+'_candidate']-q[field+'_control']
        q['major_changed']=q._merge.eq('both') & q.major_regime_control.ne(q.major_regime_candidate)
        q['minor_changed']=q._merge.eq('both') & q.minor_regime_control.ne(q.minor_regime_candidate)
        comparisons.append(q.drop(columns='_merge'))
    chronology=pd.concat([x.assign(variant=k) for k,x in regimes.items()],ignore_index=True)
    distribution=chronology.groupby('variant')[['supply_pressure_score','demand_strength_score','regime_strength','distance_to_boundary_degrees']].agg(['count','median','std','min','max']).reset_index()
    distribution.columns=['_'.join(col).strip('_') if isinstance(col,tuple) else col for col in distribution.columns]
    sequences=pd.concat([persistence(x,k) for k,x in regimes.items()],ignore_index=True)
    sequences=sequences.sort_values(['model','geo_id','date']).copy()
    prior_minor=sequences.groupby(['model','geo_id']).minor_regime.shift()
    sequences['minor_transition']=sequences.comparable_previous & prior_minor.notna() & sequences.minor_regime.ne(prior_minor)
    groups=sequences.groupby(['model','geo_id']);stats=groups.agg(observations=('date','size'),consecutive_pairs=('comparable_previous','sum'),transitions=('transition','sum'),minor_transitions=('minor_transition','sum')).reset_index()
    stats['transition_frequency']=stats.transitions/stats.consecutive_pairs.replace(0,np.nan)
    stats['minor_transition_frequency']=stats.minor_transitions/stats.consecutive_pairs.replace(0,np.nan)
    runs=sequences.groupby(['model','geo_id','persistence_run']).size().groupby(['model','geo_id']).agg(['mean','max']).reset_index().rename(columns={'mean':'mean_persistence_months','max':'max_persistence_months'})
    stats=stats.merge(runs,on=['model','geo_id'],validate='one_to_one')
    sequences['minor_persistence_run']=(~sequences.comparable_previous | sequences.minor_transition).groupby([sequences.model,sequences.geo_id]).cumsum()
    minor_runs=sequences.groupby(['model','geo_id','minor_persistence_run']).size().groupby(['model','geo_id']).agg(['mean','max']).reset_index().rename(columns={'mean':'mean_minor_persistence_months','max':'max_minor_persistence_months'})
    stats=stats.merge(minor_runs,on=['model','geo_id'],validate='one_to_one')
    comparisons=pd.concat(comparisons,ignore_index=True)
    coverage=pd.concat([eligible[['geo_id']].assign(variant=k).merge(x.groupby('geo_id').size().rename('classified_months'),on='geo_id',how='left') for k,x in regimes.items()],ignore_index=True)
    coverage['classified_months']=coverage.classified_months.fillna(0).astype(int)
    dynamics=[]
    for variant,frame in regimes.items():
        for geo,g in frame.groupby('geo_id'):
            for field in ('supply_pressure_score','demand_strength_score'):
                q=g[['geo_id','date',field]].rename(columns={field:'metric_score'}).copy()
                dynamics.append({'variant':variant,'geo_id':geo,'axis':field,**_series_stats(q)})
    return {'coordinate_distribution':distribution,'axis_dynamics':pd.DataFrame(dynamics),'eligible_universe':eligible,'reference_selection':references,'classification_chronology':chronology,'comparison':comparisons,'coverage':coverage,'persistence':stats,'reference_trajectories':chronology.merge(references,on='geo_id',how='inner')}
