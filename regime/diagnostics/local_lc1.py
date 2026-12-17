"""Bounded Local MA window review over verified L-B1 inputs.

Reuses Local scoring/segmentation and Macro turning-point, comparison and SVG
primitives. No candidate modifies the baseline or production configuration.
"""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
import numpy as np
import pandas as pd
from regime._00_config_loader import RegimeConfig, validate_regime_config
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.diagnostics.capital_markets_ma import detect_turning_points, match_turning_points
from regime.diagnostics.correlation import safe_corr
from regime.diagnostics.price_final_ma_calibration import _svg
from regime.calendar_ma import minimum_valid_observations
from regime.experiments.demand_labor_finalist import reversal_events
from regime.local_lb1 import calculate, contributions

PRICE={'median_sale_price','median_ppsf','price_to_income'}
INVENTORY={'active_inventory'}
FAMILIES={'price_affordability':PRICE,'inventory':INVENTORY}
WINDOWS=(6,9,12)
CUTOFF=pd.Timestamp("2026-08-31")
TOLERANCE=1e-12
STAGES={'continuity_cohorts':['geo_id'],
        'invalidation_windows':['geo_id','canonical_metric_key','invalid_from','reason'],
        'basis_carry_forward_suppression':['geo_id','evaluation_date','canonical_metric_key','metric_date'],
        'derived_lineage':['geo_id','date','derived_metric_key','component_metric_key'],
        'acs_mapping_lineage':['geo_id','date','canonical_metric_key'],
        'source_metrics':['geo_id','date','canonical_metric_key'],
        'features':['geo_id','date','canonical_metric_key','feature_key'],
        'normalized_features':['geo_id','date','canonical_metric_key','feature_key'],
        'metric_scores':['geo_id','date','canonical_metric_key'],
        'aligned_metric_scores':['geo_id','evaluation_date','canonical_metric_key'],
        'dimension_scores':['geo_id','date','dimension'],
        'axis_scores':['geo_id','date','axis'],
        'coordinates':['geo_id','date'],'geometry':['geo_id','date'],
        'regime_assignments':['geo_id','date']}


def candidate_config(base: RegimeConfig, family: str, window: int) -> RegimeConfig:
    if family not in FAMILIES or window not in WINDOWS:raise ValueError('candidate outside closed Local window grid')
    features=base.features.copy(deep=True)
    metric_keys=set(base.metric_dimensions[base.metric_dimensions.canonical_metric_key.isin(FAMILIES[family])].metric_key)
    changed=features.metric_key.isin(metric_keys)
    if int(changed.sum()) != (9 if family=='price_affordability' else 3):raise ValueError('Local feature contract drift')
    for idx in features.index[changed]:
        transform=features.at[idx,'transform'];old=features.at[idx,'feature_window']
        expected={'ma_level':'12m','ma_pct_change':None}
        if transform not in expected or (transform=='ma_level' and old!='12m') or (transform=='ma_pct_change' and old not in {'12m/lag3m','12m/lag12m'}):raise ValueError('unexpected baseline transform')
        features.at[idx,'feature_window']=str(window)+old[2:]
    result=RegimeConfig(base.source_metrics.copy(deep=True),features,base.metric_dimensions.copy(deep=True),base.axes.copy(deep=True))
    validate_regime_config(result);return result


def _ordered(frame,keys):
    if set(keys)-set(frame.columns) or frame.duplicated(keys).any():raise ValueError('artifact key missing or duplicate')
    return frame.sort_values(keys,kind='mergesort').reset_index(drop=True)


def compare_frames(original, rebuilt, keys, *, require_exact=False):
    """Require identical keys/discrete values; report exact and float-only drift."""
    a=_ordered(original,keys);b=_ordered(rebuilt,keys)
    if set(a.columns)!=set(b.columns) or len(a)!=len(b):raise ValueError('incumbent artifact shape drift')
    b=b[a.columns]
    exact=True;maximum=0.0;different=0
    for col in a.columns:
        x,y=a[col],b[col]
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y) and not pd.api.types.is_bool_dtype(x):
            xa=pd.to_numeric(x,errors='raise').to_numpy(dtype=float,na_value=np.nan);ya=pd.to_numeric(y,errors='raise').to_numpy(dtype=float,na_value=np.nan)
            if not np.array_equal(np.isnan(xa),np.isnan(ya)) or not np.isfinite(xa[~np.isnan(xa)]).all() or not np.isfinite(ya[~np.isnan(ya)]).all():raise ValueError('incumbent finite/missingness drift')
            diff=np.abs(xa-ya);valid=diff[np.isfinite(diff)];maxdiff=float(valid.max()) if len(valid) else 0.0;maximum=max(maximum,maxdiff)
            count=int((diff>0).sum());different+=count;exact=exact and count==0
            if maxdiff>TOLERANCE:raise ValueError('incumbent numeric drift exceeds declared tolerance')
        else:
            def scalar(value):
                if isinstance(value,(list,tuple,np.ndarray)):return tuple(scalar(v) for v in value)
                return None if pd.isna(value) else value
            aa=[scalar(v) for v in x];bb=[scalar(v) for v in y]
            if aa!=bb:raise ValueError(f'incumbent nonnumeric mismatch: {col}')
    if require_exact and not exact:raise ValueError('isolated axis changed')
    return {'rows':len(a),'exact':exact,'floating_cells_different':different,'maximum_absolute_difference':maximum,'absolute_tolerance':TOLERANCE}


def reconcile_incumbent(persisted, rebuilt):
    return pd.DataFrame([{'artifact':name,**compare_frames(persisted[name],rebuilt[name],keys)} for name,keys in STAGES.items()])


def _isolate(candidate,baseline,config,family):
    """Lock the non-target axis to the incumbent's exact evaluation surface."""
    target=FAMILIES[family]; untouched={'population','median_household_income'} | (INVENTORY if family=='price_affordability' else PRICE)
    for stage,keys in [('features',STAGES['features']),('normalized_features',STAGES['normalized_features']),('metric_scores',STAGES['metric_scores'])]:
        x=baseline[stage];y=candidate[stage]
        compare_frames(x[x.canonical_metric_key.isin(untouched)],y[y.canonical_metric_key.isin(untouched)],keys,require_exact=True)
    for stage in ('aligned_metric_scores',):
        x=baseline[stage];y=candidate[stage]
        candidate[stage]=pd.concat([y[y.canonical_metric_key.isin(target)],x[x.canonical_metric_key.isin(untouched)]],ignore_index=True)
    frozen_dims={'supply','market_context'} if family=='price_affordability' else {'price','affordability','market_context'}
    candidate['dimension_scores']=pd.concat([candidate['dimension_scores'][~candidate['dimension_scores'].dimension.isin(frozen_dims)],baseline['dimension_scores'][baseline['dimension_scores'].dimension.isin(frozen_dims)]],ignore_index=True)
    frozen_axis='supply' if family=='price_affordability' else 'demand'
    candidate['axis_scores']=pd.concat([candidate['axis_scores'][~candidate['axis_scores'].axis.eq(frozen_axis)],baseline['axis_scores'][baseline['axis_scores'].axis.eq(frozen_axis)]],ignore_index=True)
    compare_frames(baseline['axis_scores'][baseline['axis_scores'].axis.eq(frozen_axis)],candidate['axis_scores'][candidate['axis_scores'].axis.eq(frozen_axis)],STAGES['axis_scores'],require_exact=True)
    candidate['coordinates']=build_coordinates(candidate['axis_scores']);candidate['geometry']=assign_geometry(candidate['coordinates']);candidate['regime_assignments']=assign_regimes(candidate['geometry'],regime_type='local')
    f,m,d=contributions(candidate['normalized_features'],candidate['aligned_metric_scores'],candidate['dimension_scores'],candidate['axis_scores'],config)
    candidate.update(feature_contributions=f,metric_contributions=m,dimension_contributions=d)
    return candidate


def build_candidates(eligible,combined,review,config,*,omissions=(),mapping=(),incumbent=None):
    incumbent=incumbent if incumbent is not None else calculate(eligible,combined,review,config,omissions=omissions,mapping=mapping)
    result={}
    for family in FAMILIES:
        for window in WINDOWS:
            sid=f'{family}_ma{window}'
            candidate=incumbent if window==12 else calculate(eligible,combined,review,candidate_config(config,family,window),omissions=omissions,mapping=mapping)
            if window!=12:candidate=_isolate(candidate,incumbent,candidate_config(config,family,window),family)
            result[sid]=candidate
    return result


def _raw_cycle(source,cohorts,events):
    x=source[source.canonical_metric_key.isin(PRICE|INVENTORY)][['geo_id','date','canonical_metric_key','value']].copy()
    x['date']=pd.to_datetime(x.date);x=x.sort_values(['geo_id','canonical_metric_key','date'])
    prev=x.copy();prev['date']=(prev.date.dt.to_period('M')+12).dt.to_timestamp('M');prev=prev.rename(columns={'value':'lag12_value'})
    x=x.merge(prev,on=['geo_id','date','canonical_metric_key'],how='left',validate='one_to_one')
    x['raw_12m_change']=(x.value/x.lag12_value.replace(0,np.nan)-1).replace([np.inf,-np.inf],np.nan)
    cohort=dict(zip(cohorts.geo_id,cohorts.cohort))
    relevant=events[events.canonical_metric_key.eq('price_to_income')] if not events.empty else events
    for idx,row in x[x.canonical_metric_key.eq('price_to_income')].iterrows():
        start=pd.Timestamp(row.date)-pd.DateOffset(months=12);end=pd.Timestamp(row.date)
        if cohort.get(row.geo_id)!='continuous_geography_screen_pass' and start<pd.Timestamp('2021-01-01')<=end:x.at[idx,'raw_12m_change']=np.nan;continue
        if not relevant.empty:
            for e in relevant[relevant.geo_id.eq(row.geo_id)].itertuples():
                stop=pd.Timestamp(e.valid_from) if pd.notna(e.valid_from) else pd.Timestamp.max
                if pd.Timestamp(e.invalid_from)<=end and stop>start:x.at[idx,'raw_12m_change']=np.nan;break
    # Affordability has a negative score direction; inventory and prices positive.
    x['oriented_raw_cycle']=x.raw_12m_change.where(~x.canonical_metric_key.eq('price_to_income'),-x.raw_12m_change)
    return x


def _periods(g):
    return (("full_history",g),("2022_plus",g[g.date.ge("2022-01-01")]),
            ("latest_36_months",g[g.date.ge((CUTOFF.to_period("M")-35).to_timestamp())]))


def _runs(frame):
    """Split on missing calendar months and explicit governed continuity breaks."""
    q=frame.sort_values('date').copy()
    month=q.date.dt.year*12+q.date.dt.month
    split=month.diff().ne(1)
    if 'continuity_segment' in q:split |= q.continuity_segment.ne(q.continuity_segment.shift())
    return [part for _,part in q.groupby(split.cumsum(),sort=False)]


def _turn_compare(part):
    q=part.dropna(subset=['metric_score','oriented_raw_cycle']).sort_values('date')
    raw_count=score_count=0;matches=[]
    for segment in _runs(q):
        if len(segment)<5:continue
        raw=detect_turning_points(segment,'oriented_raw_cycle',persistence=2)
        scored=detect_turning_points(segment,'metric_score',persistence=2)
        raw_count+=int(raw.qualified.sum()) if not raw.empty else 0
        score_count+=int(scored.qualified.sum()) if not scored.empty else 0
        match=match_turning_points(raw,scored,3)
        if not match.empty:matches.append(match)
    matched=pd.concat(matches,ignore_index=True) if matches else pd.DataFrame()
    hits=matched[matched.matched] if not matched.empty else matched
    corr=safe_corr(q.metric_score,q.oriented_raw_cycle)
    return {'raw_turns':raw_count,'score_turns':score_count,'matched_turns':len(hits),
            'median_delay_months':pd.to_numeric(hits.signed_delay_months,errors='coerce').median() if not hits.empty else np.nan,
            'correlation':corr.correlation,'correlation_status':corr.status,'raw_cycle_observations':len(q)},matched


def _series_stats(frame):
    q=frame.dropna(subset=['metric_score']).sort_values('date').copy()
    if q.empty:return {'observations':0,'std':np.nan,'mean_abs_monthly_move':np.nan,'reversals':0,'whipsaw_2m':np.nan,'whipsaw_3m':np.nan,'seasonal_range':np.nan}
    events=[];moves=[]
    for segment in _runs(q):
        move=segment.metric_score.diff();moves.extend(move.dropna())
        events.append(reversal_events(segment.assign(move=move),'move',(1,2,3)))
    events=pd.concat(events,ignore_index=True) if events else pd.DataFrame()
    season=q.assign(month=q.date.dt.month).groupby('month').metric_score.mean()
    return {'observations':len(q),'std':q.metric_score.std(),'mean_abs_monthly_move':np.mean(np.abs(moves)) if moves else np.nan,
            'reversals':int(events.loc[events.horizon_months.eq(1),'reversed'].sum()) if not events.empty else 0,
            'whipsaw_2m':events.loc[events.horizon_months.eq(2),'reversed'].mean() if not events.empty else np.nan,
            'whipsaw_3m':events.loc[events.horizon_months.eq(3),'reversed'].mean() if not events.empty else np.nan,
            'seasonal_range':season.max()-season.min() if len(season) else np.nan}


def _continuity_segments(metrics, review, events):
    """Carry explicit break labels to all diagnostic event calculations."""
    q=metrics.copy();q['continuity_segment']=0
    cohorts=dict(zip(review.geo_id,review.cohort))
    affected=q.canonical_metric_key.eq('price_to_income')
    discontinuous=q.geo_id.map(cohorts).ne('continuous_geography_screen_pass')
    q.loc[affected & discontinuous & q.date.ge('2021-01-01'),'continuity_segment']+=1
    for e in events.itertuples():
        if e.canonical_metric_key!='price_to_income':continue
        for boundary in (e.invalid_from,e.valid_from):
            if pd.notna(boundary):
                q.loc[affected & q.geo_id.eq(e.geo_id) & q.date.ge(pd.Timestamp(boundary)),'continuity_segment']+=1
    return q


def _matched_statistics(metrics,raw):
    """Three-way score intersection; raw comparisons share its valid raw subset."""
    keys=['family','geo_id','canonical_metric_key','date']
    valid=metrics[metrics.metric_score.notna() & np.isfinite(metrics.metric_score)].copy()
    valid['date']=pd.to_datetime(valid.date).dt.to_period('M').dt.to_timestamp('M')
    if valid.duplicated(['scenario_id',*keys]).any():raise ValueError('duplicate scenario evaluation month')
    raw=raw.copy();raw['date']=pd.to_datetime(raw.date).dt.to_period('M').dt.to_timestamp('M')
    if raw.duplicated(keys[1:]).any():raise ValueError('duplicate raw-cycle evaluation month')
    counts=valid.groupby(keys).scenario_id.nunique()
    common=counts[counts.eq(3)].reset_index()[keys]
    matched=valid.merge(common,on=keys,validate='many_to_one')
    matched=matched.merge(raw[['geo_id','date','canonical_metric_key','oriented_raw_cycle']],on=keys[1:],how='left',validate='many_to_one')
    rows=[]
    for (sid,metric,geo),part in matched.groupby(['scenario_id','canonical_metric_key','geo_id'],sort=True):
        for period,q in _periods(part):
            if q.empty:continue
            turn,_=_turn_compare(q)
            rows.append({'scenario_id':sid,'metric':metric,'geo_id':geo,'period':period,**_series_stats(q),**turn})
    columns=['scenario_id','metric','geo_id','period','observations','std','mean_abs_monthly_move','reversals','whipsaw_2m','whipsaw_3m','seasonal_range','raw_turns','score_turns','matched_turns','median_delay_months','correlation','correlation_status','raw_cycle_observations']
    stats=pd.DataFrame(rows,columns=columns)
    values=['std','mean_abs_monthly_move','reversals','whipsaw_2m','whipsaw_3m','seasonal_range','raw_turns','score_turns','matched_turns','median_delay_months','correlation']
    paired=[]
    for family in FAMILIES:
        base=stats[stats.scenario_id.eq(f'{family}_ma12')]
        for window in (6,9):
            challenger=stats[stats.scenario_id.eq(f'{family}_ma{window}')]
            x=challenger.merge(base,on=['metric','geo_id','period'],suffixes=('_candidate','_incumbent'),validate='one_to_one')
            x['family']=family;x['candidate_window']=window
            for col in values:x[col+'_delta']=x[col+'_candidate']-x[col+'_incumbent']
            paired.append(x)
    pairs=pd.concat(paired,ignore_index=True)
    pooled=[]
    for (sid,metric,period),g in stats.groupby(['scenario_id','metric','period'],sort=True):
        row={'scenario_id':sid,'metric':metric,'period':period,'market_count':len(g),'observation_count':int(g.observations.sum()),'raw_cycle_observation_count':int(g.raw_cycle_observations.sum())}
        for col in values:row[col]=g[col].median();row[col+'_valid_markets']=int(g[col].notna().sum())
        pooled.append(row)
    paired_pooled=[]
    for (family,window,metric,period),g in pairs.groupby(['family','candidate_window','metric','period'],sort=True):
        row={'family':family,'candidate_window':window,'metric':metric,'period':period,'market_count':len(g),'observation_count':int(g.observations_candidate.sum()),'raw_cycle_observation_count':int(g.raw_cycle_observations_candidate.sum())}
        for col in values:row[col+'_delta']=g[col+'_delta'].median();row[col+'_valid_markets']=int(g[col+'_delta'].notna().sum())
        paired_pooled.append(row)
    return matched,stats,pairs,pd.DataFrame(pooled),pd.DataFrame(paired_pooled)

def review_tables(candidates,review,reference,volume):
    """Full-universe, market-first evidence; pooled values weight markets equally."""
    cohorts=review[['geo_id','cohort']].copy();raw=_raw_cycle(candidates['price_affordability_ma12']['source_metrics'],review,candidates['price_affordability_ma12']['invalidation_windows'])
    raw['date']=pd.to_datetime(raw.date);raw=raw[raw.date<=pd.Timestamp('2026-08-31')];frames=[];features=[];axes=[];regimes=[];coords=[];coverage=[];dimension_parts=[];metric_parts=[]
    for sid,result in candidates.items():
        family,ma=sid.rsplit('_ma',1);targets=FAMILIES[family]
        metrics=result['metric_scores'];q=metrics[metrics.canonical_metric_key.isin(targets)].copy();q['scenario_id']=sid;q['family']=family;q['ma_months']=int(ma);frames.append(q)
        fc=result['feature_contributions'];fc=fc[fc.canonical_metric_key.isin(targets)].copy();fc['scenario_id']=sid;fc['family']=family;features.append(fc)
        ax=result['axis_scores'].copy();ax['scenario_id']=sid;axes.append(ax)
        dc=result['dimension_contributions'];dc=dc[dc.axis.eq('demand' if family=='price_affordability' else 'supply')].copy();dc['scenario_id']=sid;dimension_parts.append(dc)
        mc=result['metric_contributions'];mc=mc[mc.canonical_metric_key.isin(targets)].copy();mc['scenario_id']=sid;metric_parts.append(mc)
        rr=result['regime_assignments'].copy();rr['scenario_id']=sid;regimes.append(rr)
        cc=result['coordinates'].copy();cc['scenario_id']=sid;coords.append(cc)
        for stage in ('features','normalized_features','metric_scores','aligned_metric_scores'):
            frame=result[stage];date_col='evaluation_date' if stage=='aligned_metric_scores' else 'date';q=frame[frame.canonical_metric_key.isin(targets) & pd.to_datetime(frame[date_col]).le(CUTOFF)]
            for metric in sorted(targets):
                qq=q[q.canonical_metric_key.eq(metric)]
                for cohort,group in cohorts.groupby('cohort',sort=True):
                    subset=qq[qq.geo_id.isin(group.geo_id)];n=len(group)
                    coverage.append({'scenario_id':sid,'stage':stage,'metric':metric,'cohort':cohort,'rows':len(subset),'geographies':subset.geo_id.nunique(),'eligible_geographies':n,'missing_geographies':n-subset.geo_id.nunique()})
    metrics=pd.concat(frames,ignore_index=True);features=pd.concat(features,ignore_index=True);axes=pd.concat(axes,ignore_index=True);regimes=pd.concat(regimes,ignore_index=True);coords=pd.concat(coords,ignore_index=True);dimension_parts=pd.concat(dimension_parts,ignore_index=True);metric_parts=pd.concat(metric_parts,ignore_index=True)
    cutoff=CUTOFF
    metrics=metrics[pd.to_datetime(metrics.date)<=cutoff];features=features[pd.to_datetime(features.date)<=cutoff]
    axes=axes[pd.to_datetime(axes.date)<=cutoff];regimes=regimes[pd.to_datetime(regimes.date)<=cutoff];coords=coords[pd.to_datetime(coords.date)<=cutoff]
    dimension_parts=dimension_parts[pd.to_datetime(dimension_parts.date)<=cutoff];metric_parts=metric_parts[pd.to_datetime(metric_parts.evaluation_date)<=cutoff]
    for row in coverage:
        row['minimum_valid_months']=minimum_valid_observations(int(row['scenario_id'].rsplit('ma',1)[1]));row['calendar_lags']='3m and 12m'
    metrics['date']=pd.to_datetime(metrics.date);features['date']=pd.to_datetime(features.date)
    metrics=_continuity_segments(metrics,review,candidates['price_affordability_ma12']['invalidation_windows'])
    matched,matched_stats,matched_pairs,matched_pooled,matched_paired_pooled=_matched_statistics(metrics,raw)
    metrics=metrics.merge(cohorts,on='geo_id',how='left').merge(reference,on='geo_id',how='left')
    anatomy=features.merge(raw[['geo_id','date','canonical_metric_key','value','raw_12m_change','oriented_raw_cycle']],on=['geo_id','date','canonical_metric_key'],how='left',validate='many_to_one')
    anatomy=anatomy.merge(cohorts,on='geo_id',how='left').merge(reference,on='geo_id',how='left')
    results=[];turn_matches=[]
    for (sid,metric,geo),part in metrics.groupby(['scenario_id','canonical_metric_key','geo_id'],sort=True):
        series=part.merge(raw[['geo_id','date','canonical_metric_key','oriented_raw_cycle']],on=['geo_id','date','canonical_metric_key'],how='left',validate='one_to_one')
        for period,q in _periods(series):
            if q.empty:continue
            turn_summary,matches=_turn_compare(q)
            results.append({'scenario_id':sid,'metric':metric,'geo_id':geo,'period':period,**_series_stats(q),**turn_summary})
            if not matches.empty:
                matches=matches.assign(scenario_id=sid,metric=metric,geo_id=geo,period=period)
                turn_matches.append(matches)
    market_stats=pd.DataFrame(results)
    if not volume.empty:
        volume=volume.copy();volume['date']=pd.to_datetime(volume.date);volume=volume[volume.date<=pd.Timestamp('2026-08-31')]
        volume_summary=volume.groupby('geo_id').value.agg(volume_months='count',median_monthly_homes_sold='median',min_monthly_homes_sold='min').reset_index()
        market_stats=market_stats.merge(volume_summary,on='geo_id',how='left',validate='many_to_one')
    if market_stats.empty:raise ValueError('no mature candidate metrics')
    nums=['std','mean_abs_monthly_move','reversals','whipsaw_2m','whipsaw_3m','seasonal_range','raw_turns','score_turns','matched_turns','median_delay_months','correlation']
    pooled=market_stats.groupby(['scenario_id','metric','period'],dropna=False)[nums].median().reset_index();pooled['pooling']='median_of_market_statistics';pooled['market_count']=market_stats.groupby(['scenario_id','metric','period'],dropna=False).size().to_numpy()
    comparisons=[]
    for family in FAMILIES:
        incumbent=metrics[metrics.scenario_id.eq(f'{family}_ma12')]
        for window in (6,9):
            challenger=metrics[metrics.scenario_id.eq(f'{family}_ma{window}')]
            keys=['geo_id','date','canonical_metric_key']
            joined=incumbent[keys+['metric_score']].merge(challenger[keys+['metric_score']],on=keys,how='outer',suffixes=('_incumbent','_candidate'),indicator=True)
            joined['family']=family;joined['candidate_window']=window;joined['coverage_status']=joined['_merge'].map({'both':'common','left_only':'lost','right_only':'new'}).astype(str)
            joined['score_delta']=joined.metric_score_candidate-joined.metric_score_incumbent;comparisons.append(joined.drop(columns='_merge'))
    comparisons=pd.concat(comparisons,ignore_index=True)
    cancellation=[];correlations=[]
    for (sid,geo,metric),part in features.groupby(['scenario_id','geo_id','canonical_metric_key'],sort=True):
        wide=part.pivot(index='date',columns='feature_key',values='weighted_contribution');gross=wide.abs().sum(axis=1,min_count=1);net=wide.sum(axis=1,min_count=1)
        cancellation.append({'scenario_id':sid,'geo_id':geo,'metric':metric,'mean_cancellation':(1-net.abs().div(gross.replace(0,np.nan))).mean(),'observations':len(wide)})
        cols=sorted(wide.columns)
        for i,a in enumerate(cols):
            for b in cols[i+1:]:
                corr=safe_corr(wide[a],wide[b]);correlations.append({'scenario_id':sid,'geo_id':geo,'metric':metric,'feature_a':a,'feature_b':b,'correlation':corr.correlation,'status':corr.status,'overlap_count':corr.overlap_count})
    axis_cancellation=[];axis_correlations=[]
    for (sid,geo),part in dimension_parts.groupby(['scenario_id','geo_id'],sort=True):
        wide=part.pivot(index='date',columns='dimension',values='weighted_contribution');gross=wide.abs().sum(axis=1,min_count=1);net=wide.sum(axis=1,min_count=1)
        axis_cancellation.append({'scenario_id':sid,'geo_id':geo,'mean_cancellation':(1-net.abs().div(gross.replace(0,np.nan))).mean(),'observations':len(wide)})
        cols=sorted(wide.columns)
        for i,a in enumerate(cols):
            for b in cols[i+1:]:
                corr=safe_corr(wide[a],wide[b]);axis_correlations.append({'scenario_id':sid,'geo_id':geo,'component_a':a,'component_b':b,'correlation':corr.correlation,'status':corr.status,'overlap_count':corr.overlap_count})
    trajectories=[]
    for sid,g in regimes.groupby('scenario_id'):
        z=g.sort_values(['geo_id','date']).copy();z['date']=pd.to_datetime(z.date);prior=z.groupby('geo_id').major_regime.shift();previous=z.groupby('geo_id').date.shift()
        month_gap=(z.date.dt.year-previous.dt.year)*12+z.date.dt.month-previous.dt.month
        z['comparable_previous']=month_gap.eq(1)&prior.notna();z['transition']=z.comparable_previous&z.major_regime.ne(prior)
        for geo,q in z.groupby('geo_id'):
            steps=int(q.comparable_previous.sum());transitions=int(q.transition.sum());runs=(~q.comparable_previous|q.transition).cumsum().value_counts()
            trajectories.append({'scenario_id':sid,'geo_id':geo,'observations':len(q),'comparable_month_pairs':steps,'transitions':transitions,'transition_frequency':transitions/steps if steps else np.nan,'mean_persistence_months':runs.mean(),'max_persistence_months':runs.max()})
    coordinate_comparisons=[]
    for family in FAMILIES:
        incumbent=coords[coords.scenario_id.eq(f'{family}_ma12')]
        incumbent_regime=regimes[regimes.scenario_id.eq(f'{family}_ma12')][['geo_id','date','major_regime','minor_regime']]
        for window in (6,9):
            challenger=coords[coords.scenario_id.eq(f'{family}_ma{window}')]
            candidate_regime=regimes[regimes.scenario_id.eq(f'{family}_ma{window}')][['geo_id','date','major_regime','minor_regime']]
            keys=['geo_id','date']
            left=incumbent[keys+['x_supply','y_demand']].merge(incumbent_regime,on=keys,validate='one_to_one')
            right=challenger[keys+['x_supply','y_demand']].merge(candidate_regime,on=keys,validate='one_to_one')
            q=left.merge(right,on=keys,how='outer',suffixes=('_incumbent','_candidate'),indicator=True)
            q['family']=family;q['candidate_window']=window;q['coverage_status']=q['_merge'].map({'both':'common','left_only':'lost','right_only':'new'}).astype(str)
            q['supply_delta']=q.x_supply_candidate-q.x_supply_incumbent;q['demand_delta']=q.y_demand_candidate-q.y_demand_incumbent
            coordinate_comparisons.append(q.drop(columns='_merge'))
    coordinate_comparisons=pd.concat(coordinate_comparisons,ignore_index=True)
    aligned=[]
    for sid,result in candidates.items():
        family=sid.rsplit('_ma',1)[0];q=result['aligned_metric_scores'];q=q[q.canonical_metric_key.isin(FAMILIES[family])].copy();q['scenario_id']=sid;aligned.append(q)
    aligned=pd.concat(aligned,ignore_index=True);aligned=aligned[pd.to_datetime(aligned.evaluation_date)<=cutoff]
    age=aligned.groupby(['scenario_id','geo_id','canonical_metric_key']).metric_age_days.agg(['count','median','max']).reset_index().rename(columns={'count':'aligned_observations','median':'median_age_days','max':'max_age_days'})
    age['status']='descriptive_no_staleness_exclusion'
    return {'matched_candidate_metrics':matched,'matched_market_statistics':matched_stats,'matched_paired_differences':matched_pairs,'matched_equal_market_pooled_statistics':matched_pooled,'matched_paired_pooled_statistics':matched_paired_pooled,'candidate_metrics':metrics,'feature_anatomy':anatomy,'coverage_maturity':pd.DataFrame(coverage),'market_statistics':market_stats,'turning_point_matches':pd.concat(turn_matches,ignore_index=True) if turn_matches else pd.DataFrame(columns=['turning_point_type','incumbent_date','challenger_date','signed_delay_months','matched','scenario_id','metric','geo_id','period']),'equal_market_pooled_statistics':pooled,'common_new_lost_metrics':comparisons,'feature_cancellation':pd.DataFrame(cancellation),'feature_correlations':pd.DataFrame(correlations),'metric_contributions':metric_parts,'dimension_contributions':dimension_parts,'axis_cancellation':pd.DataFrame(axis_cancellation),'axis_component_correlations':pd.DataFrame(axis_correlations),'axis_chronology':axes,'coordinate_chronology':coords,'regime_chronology':regimes,'regime_persistence':pd.DataFrame(trajectories),'raw_cycle_reference':raw,'reference_selection':reference,'continuity_cohorts':review,'reported_transaction_volume':volume,'aligned_metric_chronology':aligned,'score_age_summary':age,'common_new_lost_coordinates':coordinate_comparisons}


def write_review(tables: dict, output: Path):
    for name,frame in sorted(tables.items()):frame.to_parquet(output/f'{name}.parquet',index=False)
    reference=set(tables['reference_selection'].geo_id);metrics=tables['candidate_metrics'];plots=[]
    matched=tables['matched_candidate_metrics']
    for metric in sorted(PRICE|INVENTORY):
        data=matched[matched.canonical_metric_key.eq(metric)]
        for geo in sorted(reference):
            sample=data[data.geo_id.eq(geo)]
            series=[(sid,q[['date','metric_score']].rename(columns={'metric_score':'value'})) for sid,q in sample.groupby('scenario_id') if not q.empty]
            if series:
                name=f'{metric}__{geo}__matched.svg';_svg(output/name,series,f'{geo}: {metric} common support');plots.append(name)
        pooled=data.groupby(['scenario_id','date'],as_index=False).metric_score.median()
        series=[(sid,q[['date','metric_score']].rename(columns={'metric_score':'value'})) for sid,q in pooled.groupby('scenario_id') if not q.empty]
        if series:
            name=f'{metric}__matched_equal_market_median.svg';_svg(output/name,series,f'{metric}: common-support monthly market median');plots.append(name)
    for metric in sorted(PRICE|INVENTORY):
        data=metrics[metrics.canonical_metric_key.eq(metric)]
        for geo in sorted(reference):
            sample=data[data.geo_id.eq(geo)]
            series=[(sid,q[['date','metric_score']].rename(columns={'metric_score':'value'})) for sid,q in sample.groupby('scenario_id') if not q.empty]
            if not series:continue
            name=f'{metric}__{geo}.svg';_svg(output/name,series,f'{geo}: {metric} candidate scores');plots.append(name)
            source=tables['raw_cycle_reference'];source=source[(source.geo_id==geo)&source.canonical_metric_key.eq(metric)][['date','oriented_raw_cycle']].rename(columns={'oriented_raw_cycle':'value'}).dropna()
            if not source.empty:
                name=f'{metric}__{geo}__raw_cycle.svg';_svg(output/name,[('raw 12-month cycle',source),*series],f'{geo}: {metric} raw cycle and candidate scores (different scales)');plots.append(name)
            anatomy=tables['feature_anatomy'];anatomy=anatomy[(anatomy.geo_id==geo)&anatomy.canonical_metric_key.eq(metric)]
            for sid,part in anatomy.groupby('scenario_id'):
                parts=[(str(key),q[['date','weighted_contribution']].rename(columns={'weighted_contribution':'value'})) for key,q in part.groupby('feature_key') if q.weighted_contribution.notna().any()]
                if parts:
                    name=f'{metric}__{geo}__{sid}__contributions.svg';_svg(output/name,parts,f'{geo}: {metric} {sid} feature contributions');plots.append(name)
        pooled=data.groupby(['scenario_id','date'],as_index=False).metric_score.median()
        series=[(sid,q[['date','metric_score']].rename(columns={'metric_score':'value'})) for sid,q in pooled.groupby('scenario_id') if not q.empty]
        if series:
            name=f'{metric}__equal_market_median.svg';_svg(output/name,series,f'{metric}: monthly median across available markets');plots.append(name)
    (output/'index.html').write_text('<!doctype html><meta charset="utf-8"><h1>Local L-C1 review</h1><p>Experimental evidence; no winner selected. Market medians weight available markets equally. Observation dates are not publication dates.</p>'+''.join(f'<p><a href="{p}">{p}</a></p>' for p in plots),encoding='utf-8')
