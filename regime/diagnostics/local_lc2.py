"""Bounded Local feature-weight campaign; delegates scoring and review to L-C1."""
from __future__ import annotations
import pandas as pd
import numpy as np
from regime._00_config_loader import RegimeConfig, validate_regime_config
from regime.diagnostics.local_lc1 import (CUTOFF, FAMILIES, STAGES, _isolate,
    candidate_config, compare_frames, review_tables, _continuity_segments, _runs, _periods)
from regime.local_lb1 import calculate

PRICE_WEIGHTS=((35,20,45),(35,10,55),(35,30,35),(25,20,55),(45,20,35))
INVENTORY_WEIGHTS=((40,15,45),(40,5,55),(40,25,35),(30,15,55),(50,15,35))
TYPES=('level','short_term_change','long_term_change')


def weight_config(base, family, weights):
    grid=PRICE_WEIGHTS if family=='price_affordability' else INVENTORY_WEIGHTS if family=='inventory' else ()
    if tuple(weights) not in grid:raise ValueError('weight candidate outside approved grid')
    window=12 if family=='price_affordability' else 9
    cfg=candidate_config(base,family,window);features=cfg.features.copy(deep=True)
    metric_keys=set(cfg.metric_dimensions[cfg.metric_dimensions.canonical_metric_key.isin(FAMILIES[family])].metric_key)
    for kind,weight in zip(TYPES,weights):
        mask=features.metric_key.isin(metric_keys)&features.feature_type.eq(kind)
        if int(mask.sum())!=(3 if family=='price_affordability' else 1):raise ValueError('feature registry contract drift')
        features.loc[mask,'feature_weight']=str(weight/100)
    result=RegimeConfig(cfg.source_metrics,features,cfg.metric_dimensions,cfg.axes)
    validate_regime_config(result);return result


def controls(eligible,source,review,base,*,omissions=(),mapping=(),incumbent=None):
    incumbent=incumbent if incumbent is not None else calculate(eligible,source,review,base,omissions=omissions,mapping=mapping)
    out={'LC2-P0':incumbent,'LC2-I-MA12':incumbent}
    for family,sid in [('inventory','LC2-I0'),('price_affordability','LC2-P-MA9')]:
        cfg=candidate_config(base,family,9)
        result=calculate(eligible,source,review,cfg,omissions=omissions,mapping=mapping)
        out[sid]=_isolate(result,incumbent,cfg,family)
    return out


def candidates(eligible,source,review,base,control,*,omissions=(),mapping=()):
    out=dict(control);invariance=[]
    for family,prefix,grid in [('price_affordability','P',PRICE_WEIGHTS),('inventory','I',INVENTORY_WEIGHTS)]:
        baseline=control[f'LC2-{prefix}0']
        for n,weights in enumerate(grid[1:],1):
            sid=f'LC2-{prefix}{n}';cfg=weight_config(base,family,weights)
            result=calculate(eligible,source,review,cfg,omissions=omissions,mapping=mapping)
            for stage in ('source_metrics','features','normalized_features'):
                report=compare_frames(baseline[stage],result[stage],STAGES[stage],require_exact=True)
                invariance.append({'scenario_id':sid,'control':f'LC2-{prefix}0','artifact':stage,**report})
            out[sid]=_isolate(result,baseline,cfg,family)
            axis='supply' if family=='price_affordability' else 'demand'
            a=baseline['axis_scores'];b=out[sid]['axis_scores']
            report=compare_frames(a[a.axis.eq(axis)],b[b.axis.eq(axis)],STAGES['axis_scores'],require_exact=True)
            invariance.append({'scenario_id':sid,'control':f'LC2-{prefix}0','artifact':'opposite_axis',**report})
    return out,pd.DataFrame(invariance)


def control_reconciliation(control,lc1):
    """Check L-C1 persisted native metric and axis results before challengers."""
    rows=[]
    for sid,old in [('LC2-P0','price_affordability_ma12'),('LC2-P-MA9','price_affordability_ma9'),('LC2-I0','inventory_ma9'),('LC2-I-MA12','inventory_ma12')]:
        family='price_affordability' if '-P' in sid else 'inventory'
        checks=[('feature_contributions','feature_anatomy',['geo_id','date','canonical_metric_key','feature_key'],['raw_feature_value','feature_score','weighted_contribution']),('metric_scores','candidate_metrics',['geo_id','date','canonical_metric_key'],['metric_score']),('axis_scores','axis_chronology',['geo_id','date','axis'],['axis_score']),('coordinates','coordinate_chronology',['geo_id','date'],['x_supply','y_demand'])]
        for stage,table,keys,values in checks:
            a=lc1[table];a=a[a.scenario_id.eq(old)];b=control[sid][stage]
            if stage in ('metric_scores','feature_contributions'):b=b[b.canonical_metric_key.isin(FAMILIES[family])]
            b=b[pd.to_datetime(b.date)<=CUTOFF]
            report=compare_frames(a[keys+values],b[keys+values],keys,require_exact=True)
            rows.append({'scenario_id':sid,'lc1_scenario':old,'artifact':stage,**report})
    return pd.DataFrame(rows)


def validate_same_window_support(candidates):
    """Positive weights must not change the valid native metric key surface."""
    keys=['geo_id','date','canonical_metric_key'];rows=[]
    for family,prefix in [('price_affordability','P'),('inventory','I')]:
        surfaces=[]
        for n in range(5):
            sid=f'LC2-{prefix}{n}';q=candidates[sid]['metric_scores'];q=q[q.canonical_metric_key.isin(FAMILIES[family])].copy()
            q=q[pd.to_numeric(q.metric_score,errors='coerce').map(np.isfinite)]
            if q.duplicated(keys).any():raise ValueError('duplicate metric score key')
            surfaces.append(pd.MultiIndex.from_frame(q[keys]))
        for n,surface in enumerate(surfaces):
            if len(surface)!=len(surfaces[0]) or not surface.difference(surfaces[0]).empty or not surfaces[0].difference(surface).empty:
                raise ValueError(f'same-window valid metric support differs: LC2-{prefix}{n}')
            rows.append({'scenario_id':f'LC2-{prefix}{n}','control':f'LC2-{prefix}0','valid_metric_keys':len(surface),'identical':True})
    return pd.DataFrame(rows)


def turn_receipts(raw,score):
    """One forward match; every qualified point appears exactly once."""
    from regime.diagnostics.capital_markets_ma import match_turning_points
    matched=match_turning_points(raw,score,3).copy()
    matched['event_kind']=np.where(matched.matched,'matched',np.where(matched.incumbent_date.notna() & matched.challenger_date.isna(),'raw_unmatched',np.where(matched.incumbent_date.isna() & matched.challenger_date.notna(),'score_unmatched','invalid')))
    if matched.event_kind.eq('invalid').any() or (matched.matched & (matched.incumbent_date.isna() | matched.challenger_date.isna())).any():raise ValueError('invalid turning-point receipt')
    raw_count=int(raw.qualified.sum()) if not raw.empty else 0;score_count=int(score.qualified.sum()) if not score.empty else 0
    counts=matched.event_kind.value_counts()
    if counts.get('matched',0)+counts.get('raw_unmatched',0)!=raw_count or counts.get('matched',0)+counts.get('score_unmatched',0)!=score_count:raise ValueError('turning-point receipt count mismatch')
    return matched


def scenario_window(sid):
    if sid=='LC2-P-MA9':return 9
    if sid=='LC2-I-MA12':return 12
    if str(sid).startswith('LC2-P'):return 12
    if str(sid).startswith('LC2-I'):return 9
    raise ValueError(f'unknown scenario {sid}')

def review(candidates,review,reference,volume):
    """Reuse L-C1 paired/matched statistics without a Cartesian policy grid."""
    support=validate_same_window_support(candidates)
    buckets={}
    for i in range(5):
        proxy={}
        for family,prefix in [('price_affordability','P'),('inventory','I')]:
            proxy[f'{family}_ma12']=candidates[f'LC2-{prefix}0']
            proxy[f'{family}_ma6']=candidates[f'LC2-{prefix}{i}']
            proxy[f'{family}_ma9']=candidates[f'LC2-{prefix}{i}']
        tables=review_tables(proxy,review,reference,volume)
        for name,frame in tables.items():
            f=frame.copy();f['comparison_index']=i
            if 'scenario_id' in f:
                # MA9 is only a duplicate adapter row; MA6 represents the
                # actual challenger, and MA12 the actual same-window control.
                f=f[~f.scenario_id.str.endswith('_ma9')].copy()
                if i==0:f=f[~f.scenario_id.str.endswith('_ma6')].copy()
                f['lc2_scenario']=f.scenario_id.map(lambda s:f'LC2-{"P" if s.startswith("price_") else "I"}{0 if s.endswith("ma12") else i}')
            # Proxy IDs are internal labels for the L-C1 comparison machinery.
            if 'candidate_window' in f:f=f[f.candidate_window.eq(6)].copy()
            buckets.setdefault(name,[]).append(f)
    out={name:pd.concat(frames,ignore_index=True) for name,frames in buckets.items()}
    for name,f in out.items():
        if 'scenario_id' in f:
            f['scenario_id']=f['lc2_scenario'];f.drop(columns='lc2_scenario',inplace=True)
        for col in ('scenario_id_candidate','scenario_id_incumbent'):
            if col in f:
                f[col]=[f"LC2-{'P' if str(s).startswith('price_') else 'I'}{0 if str(s).endswith('ma12') else idx}" for s,idx in zip(f[col],f.comparison_index)]
        if 'candidate_window' in f:
            f['candidate_id']=[f"LC2-{'P' if fam=='price_affordability' else 'I'}{idx}" for fam,idx in zip(f.family,f.comparison_index)]
            f['candidate_window']=f.family.map({'price_affordability':12,'inventory':9})
        if 'ma_months' in f and 'scenario_id' in f:f['ma_months']=f.scenario_id.map(scenario_window)
        if name=='coverage_maturity':f['minimum_valid_months']=f.scenario_id.map(lambda sid:__import__('regime.calendar_ma',fromlist=['minimum_valid_observations']).minimum_valid_observations(scenario_window(sid)))
    out['same_window_support']=support
    for name in ('reference_selection','continuity_cohorts','raw_cycle_reference','reported_transaction_volume'):
        out[name]=out[name][out[name].comparison_index.eq(0)].drop(columns='comparison_index').reset_index(drop=True)
    # Controls and paired proxies recur across comparisons; retain one native
    # chronology per scenario so chart lines cannot jump backward in time.
    for name,keys in [('candidate_metrics',['scenario_id','geo_id','date','canonical_metric_key']),('matched_candidate_metrics',['scenario_id','geo_id','date','canonical_metric_key']),('feature_anatomy',['scenario_id','geo_id','date','canonical_metric_key','feature_key']),('axis_chronology',['scenario_id','geo_id','date','axis']),('coordinate_chronology',['scenario_id','geo_id','date']),('regime_chronology',['scenario_id','geo_id','date'])]:
        out[name]=out[name].drop_duplicates(keys).reset_index(drop=True)
    raw_features=[]
    for sid,result in candidates.items():
        if sid in ('LC2-P-MA9','LC2-I-MA12'):continue
        family='price_affordability' if '-P' in sid else 'inventory'
        f=result['features'];f=f[f.canonical_metric_key.isin(FAMILIES[family]) & pd.to_datetime(f.date).le(CUTOFF)].copy()
        f['scenario_id']=sid;raw_features.append(f)
    out['raw_feature_chronology']=pd.concat(raw_features,ignore_index=True)
    # Exact same-window feature sets make all five candidates share support;
    # cross-window observations are reported separately from these pairs.
    cross=[]
    for family,baseline,challenger in [('price_affordability','LC2-P0','LC2-P-MA9'),('inventory','LC2-I-MA12','LC2-I0')]:
        keys=['geo_id','date','canonical_metric_key'];a=candidates[baseline]['metric_scores'];b=candidates[challenger]['metric_scores']
        a=a[a.canonical_metric_key.isin(FAMILIES[family]) & pd.to_datetime(a.date).le(CUTOFF)]
        b=b[b.canonical_metric_key.isin(FAMILIES[family]) & pd.to_datetime(b.date).le(CUTOFF)]
        q=a[keys+['metric_score']].merge(b[keys+['metric_score']],on=keys,how='outer',suffixes=('_control','_challenger'),indicator=True)
        q['family']=family;q['control']=baseline;q['challenger']=challenger;q['score_delta']=q.metric_score_challenger-q.metric_score_control;cross.append(q.drop(columns='_merge'))
    out['cross_window_metric_comparison']=pd.concat(cross,ignore_index=True)
    detail=[]
    for sid,result in candidates.items():
        family='price_affordability' if '-P' in sid else 'inventory';control_id='LC2-P0' if family=='price_affordability' else ('LC2-I-MA12' if sid=='LC2-I-MA12' else 'LC2-I0');challenger_id='LC2-I0' if sid=='LC2-I-MA12' else sid;baseline=candidates[control_id];result=candidates[challenger_id]
        keys=['geo_id','date'];a=baseline['geometry'];b=result['geometry'];a=a[pd.to_datetime(a.date)<=CUTOFF];b=b[pd.to_datetime(b.date)<=CUTOFF]
        cols=keys+['x_supply','y_demand','radius','distance_to_boundary_degrees','major_regime','minor_regime']
        q=a[cols].merge(b[cols],on=keys,how='outer',suffixes=('_control','_candidate'),indicator=True);q['scenario_id']=sid;q['control']=control_id;q['challenger']=challenger_id
        for col in ('x_supply','y_demand','radius','distance_to_boundary_degrees'):q[col+'_delta']=q[col+'_candidate']-q[col+'_control']
        q['major_changed']=q.major_regime_control.ne(q.major_regime_candidate)&q._merge.eq('both');q['minor_changed']=q.minor_regime_control.ne(q.minor_regime_candidate)&q._merge.eq('both');detail.append(q.drop(columns='_merge'))
    all_boundaries=pd.concat(detail,ignore_index=True)
    cross_window=all_boundaries.scenario_id.isin(['LC2-P-MA9','LC2-I-MA12'])
    out['classification_boundary_comparison']=all_boundaries[~cross_window].copy()
    out['cross_window_classification_comparison']=all_boundaries[cross_window].copy()
    for stage,key,value in [('dimension_scores','dimension','dimension_score'),('axis_scores','axis','axis_score')]:
        pairs=[]
        for sid,result in candidates.items():
            family='price_affordability' if '-P' in sid else 'inventory';control_id='LC2-P0' if family=='price_affordability' else 'LC2-I0'
            challenger_id=sid
            if sid=='LC2-I-MA12':control_id='LC2-I-MA12';challenger_id='LC2-I0'
            a=candidates[control_id][stage];b=candidates[challenger_id][stage];keys=['geo_id','date',key]
            a=a[pd.to_datetime(a.date).le(CUTOFF)];b=b[pd.to_datetime(b.date).le(CUTOFF)]
            q=a[keys+[value]].merge(b[keys+[value]],on=keys,how='outer',suffixes=('_control','_candidate'),indicator=True)
            q['scenario_id']=sid;q['control']=control_id;q['challenger']=challenger_id;q['comparison_type']='cross_window' if sid in ('LC2-P-MA9','LC2-I-MA12') else 'same_window';q['delta']=q[value+'_candidate']-q[value+'_control'];pairs.append(q.drop(columns='_merge'))
        all_pairs=pd.concat(pairs,ignore_index=True)
        out[stage+'_differences']=all_pairs[all_pairs.comparison_type.eq('same_window')].copy()
        out['cross_window_'+stage+'_differences']=all_pairs[all_pairs.comparison_type.eq('cross_window')].copy()
    from regime.diagnostics.capital_markets_ma import detect_turning_points,match_turning_points
    event_rows=[];turn_counts=[];matched=out['matched_candidate_metrics'].drop_duplicates(['scenario_id','geo_id','date','canonical_metric_key'])
    for (sid,geo,metric),g in matched.groupby(['scenario_id','geo_id','canonical_metric_key'],sort=True):
        for period,part in _periods(g):
            q=part.dropna(subset=['metric_score','oriented_raw_cycle'])
            for segment in _runs(q):
                if len(segment)<5:continue
                raw=detect_turning_points(segment,'oriented_raw_cycle',persistence=2);score=detect_turning_points(segment,'metric_score',persistence=2)
                receipts=turn_receipts(raw,score)
                counts=receipts.event_kind.value_counts()
                turn_counts.append({'scenario_id':sid,'geo_id':geo,'metric':metric,'period':period,'segment_start':segment.date.min(),'segment_end':segment.date.max(),'qualified_raw':int(raw.qualified.sum()) if not raw.empty else 0,'qualified_score':int(score.qualified.sum()) if not score.empty else 0,'matched':int(counts.get('matched',0)),'raw_unmatched':int(counts.get('raw_unmatched',0)),'score_unmatched':int(counts.get('score_unmatched',0))})
                for r in receipts.to_dict('records'):event_rows.append({'scenario_id':sid,'geo_id':geo,'metric':metric,'period':period,**r})
    out['turning_point_event_receipts']=pd.DataFrame(event_rows,columns=['scenario_id','geo_id','metric','period','event_kind','turning_point_type','incumbent_date','challenger_date','signed_delay_months','matched'])
    out['turning_point_reconciliation']=pd.DataFrame(turn_counts,columns=['scenario_id','geo_id','metric','period','segment_start','segment_end','qualified_raw','qualified_score','matched','raw_unmatched','score_unmatched'])
    anatomy=out['feature_anatomy'];anatomy=_continuity_segments(anatomy,review,candidates['LC2-P0']['invalidation_windows'])
    movement=[]
    for (sid,geo,metric,key),g in anatomy.drop_duplicates(['scenario_id','geo_id','date','canonical_metric_key','feature_key']).groupby(['scenario_id','geo_id','canonical_metric_key','feature_key']):
        moves=[]
        for seg in _runs(g):moves.extend(seg.weighted_contribution.diff().abs().dropna())
        movement.append({'scenario_id':sid,'geo_id':geo,'metric':metric,'feature_key':key,'observations':len(g),'consecutive_moves':len(moves),'mean_absolute_contribution':g.weighted_contribution.abs().mean(),'mean_absolute_monthly_contribution_move':sum(moves)/len(moves) if moves else None})
    out['feature_contribution_movement']=pd.DataFrame(movement)
    stats=out['market_statistics'].copy()
    reference_stats=stats.drop_duplicates(['scenario_id','metric','geo_id','period']).merge(reference,on='geo_id',how='inner')
    summary_cols=['std','mean_abs_monthly_move','reversals','whipsaw_2m','whipsaw_3m','correlation']
    group_cols=['scenario_id','metric','period','reference_role']
    if not reference_stats.empty:
        summary=reference_stats.groupby(group_cols,dropna=False)[summary_cols].median().reset_index()
        count=reference_stats.groupby(group_cols,dropna=False).geo_id.nunique().reset_index(name='market_count')
        out['reference_group_statistics']=summary.merge(count,on=group_cols)
    else:out['reference_group_statistics']=pd.DataFrame(columns=group_cols+['market_count'])
    if not volume.empty:
        v=volume.copy();v=v[pd.to_datetime(v.date).le(CUTOFF)]
        med=v.groupby('geo_id').value.median().rename('median_sales').reset_index()
        med['volume_cohort']=pd.cut(med.median_sales.rank(method='average',pct=True),bins=[0,.25,.5,.75,1],labels=['Q1_low','Q2','Q3','Q4_high'],include_lowest=True).astype(str)
        stats=stats.merge(med[['geo_id','volume_cohort']],on='geo_id',how='left')
        cols=['std','mean_abs_monthly_move','reversals','whipsaw_2m','whipsaw_3m','correlation']
        vol=stats.groupby(['scenario_id','metric','period','volume_cohort'],dropna=False)[cols].median().reset_index()
        counts=stats.groupby(['scenario_id','metric','period','volume_cohort'],dropna=False).geo_id.nunique().reset_index(name='market_count')
        out['transaction_volume_cohort_statistics']=vol.merge(counts,on=['scenario_id','metric','period','volume_cohort'])
    else:out['transaction_volume_cohort_statistics']=pd.DataFrame(columns=['scenario_id','metric','period','volume_cohort','market_count'])
    return out


def write_decomposition_charts(tables,output):
    """Show the raw/normalized signal and weighted decomposition per reference."""
    from regime.diagnostics.price_final_ma_calibration import _svg
    anatomy=tables['feature_anatomy'];ref=set(tables['reference_selection'].geo_id);plots=[]
    raw=tables['raw_feature_chronology']
    for (sid,geo,metric),part in raw[raw.geo_id.isin(ref)].groupby(['scenario_id','geo_id','canonical_metric_key'],sort=True):
        series=[(str(key),q[['date','raw_feature_value']].rename(columns={'raw_feature_value':'value'}).dropna()) for key,q in part.groupby('feature_key')]
        series=[(key,q) for key,q in series if not q.empty]
        if series:
            name=f'{metric}__{geo}__{sid}__raw_full_history.svg';_svg(output/name,series,f'{geo}: {metric} {sid} raw features including immature history');plots.append(name)
    unique=anatomy.drop_duplicates(['scenario_id','geo_id','date','canonical_metric_key','feature_key'])
    for (sid,geo,metric),part in unique[unique.geo_id.isin(ref)].groupby(['scenario_id','geo_id','canonical_metric_key'],sort=True):
        for column,label in [('raw_feature_value','raw_feature'),('feature_score','normalized_feature'),('weighted_contribution','weighted_feature')]:
            if column not in part:continue
            series=[(str(key),q[['date',column]].rename(columns={column:'value'}).dropna()) for key,q in part.groupby('feature_key')]
            series=[(key,q) for key,q in series if not q.empty]
            if not series:continue
            name=f'{metric}__{geo}__{sid}__{label}.svg';_svg(output/name,series,f'{geo}: {metric} {sid} {label}');plots.append(name)
    with (output/'index.html').open('a',encoding='utf-8') as page:
        page.write('<h2>L-C2 feature decomposition</h2>'+''.join(f'<p><a href="{p}">{p}</a></p>' for p in plots))


def annotate_chart_labels(output):
    """Label plotted scenario IDs with their actual structural window."""
    import re
    pattern=re.compile(r'LC2-(?:P-MA9|I-MA12|[PI][0-4])(?![A-Za-z0-9-])')
    for path in output.glob('*.svg'):
        contents=path.read_text(encoding='utf-8')
        path.write_text(pattern.sub(lambda m:f'{m.group()} (MA{scenario_window(m.group())})',contents),encoding='utf-8')
