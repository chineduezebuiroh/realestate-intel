"""Shared Local geography segmentation, scoring and lineage mechanics."""
from pathlib import Path
import numpy as np
import pandas as pd
from regime._01_feature_engine import build_feature_matrix_with_lineage
from regime._02_feature_normalizer import normalize_features
from regime._03_metric_scorer import score_metrics
from regime._04_asof_aligner import align_metric_scores_asof
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.derived_metrics import build_derived_metrics_with_lineage
from regime.freshness import evaluate_derived_input_freshness
ACS_KEYS={'population','median_household_income','price_to_income'}
TRANSITION=pd.Timestamp('2021-01-01')
FRESHNESS=Path('config/derived_input_freshness_registry.csv')

def _derive_local(combined, review, windows):
    panel=combined[['geo_id','date','canonical_metric_key','value']].copy()
    # Annual observations must enter the shared derivation calendar even when
    # Redfin has no price that month. A null calendar anchor is not a price or
    # a source fact; it permits annual as-of updates without fabricating values.
    annual=panel[panel.canonical_metric_key.eq('median_household_income')][['geo_id','date']].drop_duplicates()
    price_dates=panel[panel.canonical_metric_key.eq('median_sale_price')][['geo_id','date']].drop_duplicates()
    anchors=annual.merge(price_dates,on=['geo_id','date'],how='left',indicator=True)
    anchors=anchors[anchors['_merge'].eq('left_only')][['geo_id','date']].assign(canonical_metric_key='median_sale_price',value=np.nan)
    derived,lineage=build_derived_metrics_with_lineage(pd.concat([panel,anchors],ignore_index=True))
    if not set(derived.canonical_metric_key)<={'price_to_income'}:raise ValueError('unexpected derived metric')
    if derived.empty:return derived,lineage
    incomes=lineage[lineage.component_metric_key.eq('median_household_income')].copy()
    source_year=pd.to_datetime(incomes.component_source_date).dt.year
    date_year=pd.to_datetime(incomes.date).dt.year
    invalid=incomes[(source_year<=2020)&(date_year>=2021)]
    bad=set(zip(invalid.geo_id,pd.to_datetime(invalid.date),invalid.derived_metric_key))
    for row in incomes.itertuples():
        if any(start <= pd.Timestamp(row.date) and (end is None or pd.Timestamp(row.date) < end) for start,end in windows.get((row.geo_id,'price_to_income'), [])):
            bad.add((row.geo_id,pd.Timestamp(row.date),row.derived_metric_key))
    nonfinite=derived[~np.isfinite(derived.value.astype(float))]
    bad.update(zip(nonfinite.geo_id,pd.to_datetime(nonfinite.date),nonfinite.canonical_metric_key))
    derived=derived[[(g,pd.Timestamp(d),k) not in bad for g,d,k in zip(derived.geo_id,derived.date,derived.canonical_metric_key)]].copy()
    lineage=lineage[[(g,pd.Timestamp(d),k) not in bad for g,d,k in zip(lineage.geo_id,lineage.date,lineage.derived_metric_key)]].copy()
    return derived,lineage


def invalidation_windows(combined, omissions, mapping):
    """Explicit missing income and zero denominators end prior valid score runs."""
    mapped={(m['zcta_geo_id'],m['acs_vintage']):m['zip_geo_id'] for m in mapping}
    missing={}
    for item in omissions:
        key=(item['native_geo_id'],item['vintage'])
        if key not in mapped:raise ValueError('omission has no approved mapping')
        variable=item.get('variable');geo=mapped[key];when=pd.Timestamp(f"{item['vintage']}-12-31")
        if variable in (None,'B19013_001E'):missing.setdefault((geo,'income'),set()).add(when)
        if variable in (None,'B01003_001E'):missing.setdefault((geo,'population'),set()).add(when)
    windows={}; events=[]
    geo_ids=set(combined.geo_id)|{g for g,_ in missing}
    for geo in geo_ids:
        for key in ('population','median_household_income','price_to_income'):
            source_key='population' if key=='population' else 'median_household_income'
            series=combined[combined.geo_id.eq(geo)&combined.canonical_metric_key.eq(source_key)].sort_values('date')
            starts=set(missing.get((geo,'population' if key=='population' else 'income'),set()))
            if key=='price_to_income': starts.update(pd.to_datetime(series.loc[series.value.eq(0),'date']))
            good=pd.to_datetime(series.loc[series.value.gt(0) if key=='price_to_income' else series.value.ge(0),'date']).tolist()
            ranges=[]
            for start in sorted(starts):
                later=[d for d in good if d>start]; end=min(later) if later else None
                if ranges and (ranges[-1][1] is None or start<=ranges[-1][1]):
                    old_start,old_end=ranges[-1]
                    ranges[-1]=(old_start,None if old_end is None or end is None else max(old_end,end))
                else:ranges.append((start,end))
            windows[(geo,key)]=ranges
            events.extend({'geo_id':geo,'canonical_metric_key':key,'invalid_from':start,'valid_from':end,'reason':'provider_missing_or_undefined_denominator'} for start,end in ranges)
    return windows,pd.DataFrame(events,columns=['geo_id','canonical_metric_key','invalid_from','valid_from','reason'])


def segmented_features(combined, review, config, *, omissions=(), mapping=(), normalization_path=Path('config/local_lb1/normalization_registry.csv')):
    """Use internal segment IDs to reset feature, normalization and alignment."""
    windows,events=invalidation_windows(combined,omissions,mapping)
    derived,lineage=_derive_local(combined,review,windows)
    if not derived.empty:derived=derived.assign(metric_origin='derived')
    source=pd.concat([combined,derived],ignore_index=True)
    cohorts=dict(zip(review.geo_id,review.cohort));lookup={}; work=source.copy()
    for idx,row in work[work.canonical_metric_key.isin(ACS_KEYS)].iterrows():
        geo=row.geo_id;cohort=cohorts.get(geo);date=pd.Timestamp(row.date);key=row.canonical_metric_key
        if cohort not in {'continuous_geography_screen_pass','boundary_discontinuity','new_2020_basis','discontinued_after_2010_basis'}:raise ValueError('ACS fact has no eligible continuity cohort')
        segment='full' if cohort=='continuous_geography_screen_pass' else ('old' if date.year<=2020 else 'new')
        if cohort=='new_2020_basis' and segment!='new' or cohort=='discontinued_after_2010_basis' and segment!='old':raise ValueError('ACS fact outside eligible geography basis')
        lower=TRANSITION if segment=='new' else None;upper=TRANSITION if segment=='old' else None;run=0
        for start,end in windows.get((geo,key),[]):
            if start<=date and (end is None or date<end):raise ValueError('invalid income interval contains an observation')
            if end is not None and date>=end:
                run+=1;lower=max(lower,end) if lower is not None else end
            elif date<start:
                upper=min(upper,start) if upper is not None else start;break
        # Include metric key so independent ACS runs cannot share bounds.
        internal=f'{geo}::lb1::{segment}::{key}::{run}';info=(geo,segment,cohort,lower,upper)
        if internal in lookup and lookup[internal]!=info:raise ValueError('ambiguous continuity interval')
        lookup[internal]=info;work.at[idx,'geo_id']=internal
    features,_=build_feature_matrix_with_lineage(config=config,canonical_observations=work,derived_metric_lineage=lineage)
    features=features[np.isfinite(pd.to_numeric(features.raw_feature_value,errors='coerce'))].copy()
    # Shared calendar MAs can produce values in unobserved months. Do not let
    # a screen-pass history become current 2021 evidence before a valid
    # 2020-basis income observation exists; keep the historical segment so
    # reviewed long-run comparability and maturity are not reset.
    current_income=combined[combined.canonical_metric_key.eq('median_household_income') & (pd.to_datetime(combined.date)>=TRANSITION) & combined.value.gt(0)]
    first_new=current_income.groupby('geo_id').date.min().to_dict()
    waiting=[];gap_rows=[]
    for internal,info in lookup.items():
        geo,segment,cohort,_,_=info
        if '::price_to_income::' not in internal or cohort!='continuous_geography_screen_pass':continue
        end=first_new.get(geo)
        waiting.append((internal,end))
        gap_rows.append({'geo_id':geo,'canonical_metric_key':'price_to_income','invalid_from':TRANSITION,'valid_from':end,'reason':'new_geography_basis_income_pending'})
    for internal,end in waiting:
        mask=features.geo_id.eq(internal) & (features.date>=TRANSITION)
        if end is not None:mask &= features.date<pd.Timestamp(end)
        features=features.loc[~mask].copy()
    if gap_rows:
        gaps=pd.DataFrame(gap_rows).drop_duplicates()
        events=gaps if events.empty else pd.concat([events,gaps],ignore_index=True)
    normalized=normalize_features(features,config=config,normalization_path=normalization_path) if not features.empty else pd.DataFrame()
    metrics=score_metrics(normalized,config=config) if not normalized.empty else pd.DataFrame()
    if metrics.empty:raise ValueError('no mature Local metric scores')
    aligned=align_metric_scores_asof(metrics,local_geo_ids=set(metrics.geo_id))
    keep=[]
    for row in aligned.itertuples():
        info=lookup.get(row.geo_id);date=pd.Timestamp(row.evaluation_date)
        keep.append(not info or ((info[3] is None or date>=info[3]) and (info[4] is None or date<info[4])))
    # A full-history screen-pass segment remains comparable for feature and
    # normalization history, but an old-basis score is not current evidence
    # after the transition. It may resume only with a new-basis metric score.
    old_basis=(aligned.canonical_metric_key.isin(ACS_KEYS)
               & (pd.to_datetime(aligned.metric_date)<TRANSITION)
               & (pd.to_datetime(aligned.evaluation_date)>=TRANSITION))
    basis_suppressed=aligned.loc[old_basis].copy()
    aligned=aligned.loc[np.asarray(keep) & ~old_basis].copy()
    def restore(frame):
        out=frame.copy();out['continuity_segment']=out.geo_id.map(lambda g:lookup[g][1] if g in lookup else 'redfin')
        out['geo_id']=out.geo_id.map(lambda g:lookup[g][0] if g in lookup else g)
        return out
    return source,lineage,restore(features),restore(normalized),restore(metrics),restore(aligned),events,restore(basis_suppressed)


def contributions(normalized, aligned, dimensions, axes, config):
    f=normalized.merge(config.features[['feature_key','feature_weight']],on='feature_key',validate='many_to_one')
    f['feature_weight']=f.feature_weight.astype(float);den=f.groupby(['geo_id','date','canonical_metric_key']).feature_weight.transform('sum')
    f['effective_feature_weight']=f.feature_weight/den;f['weighted_contribution']=f.feature_score*f.effective_feature_weight
    md=config.metric_dimensions[['canonical_metric_key','dimension','metric_weight']].drop_duplicates().copy();md.metric_weight=md.metric_weight.astype(float)
    m=aligned.merge(md,on='canonical_metric_key',validate='many_to_one');den=m.groupby(['geo_id','evaluation_date','dimension']).metric_weight.transform('sum')
    m['effective_metric_weight']=m.metric_weight/den;m['weighted_contribution']=m.metric_score*m.effective_metric_weight
    aw=config.axes[['axis','dimension','dimension_weight']].copy();aw.dimension_weight=aw.dimension_weight.astype(float)
    d=dimensions.merge(aw,on='dimension',how='inner',validate='many_to_many');den=d.groupby(['geo_id','date','axis']).dimension_weight.transform('sum')
    d['effective_dimension_weight']=d.dimension_weight/den;d['weighted_contribution']=d.dimension_score*d.effective_dimension_weight
    return f,m,d


def calculate(eligible,combined,review,config,*,omissions=(),mapping=(),normalization_path=Path('config/local_lb1/normalization_registry.csv')):
    source,derived_lineage,features,normalized,metrics,aligned,events,basis_suppressed=segmented_features(combined,review,config,omissions=omissions,mapping=mapping,normalization_path=normalization_path)
    dimensions=score_dimensions(aligned,config=config,model='local');axes=score_axes(dimensions,config=config)
    coords=build_coordinates(axes);geometry=assign_geometry(coords);assignments=assign_regimes(geometry,regime_type='local')
    fc,mc,dc=contributions(normalized,aligned,dimensions,axes,config)
    cohort=review[['geo_id','cohort']]
    stages=[]
    for name,frame in [('eligible',eligible),('source',source),('features',features),('normalized',normalized),('metrics',metrics),('aligned',aligned),('dimensions',dimensions),('coordinates',coords),('assignments',assignments)]:
        counts=frame[['geo_id']].drop_duplicates().merge(cohort,on='geo_id',how='left').groupby('cohort').size()
        stages.extend({'stage':name,'cohort':k,'geographies':int(v)} for k,v in counts.items())
    fresh=evaluate_derived_input_freshness(derived_lineage,policy_path=FRESHNESS) if not derived_lineage.empty else {'component_status':pd.DataFrame(),'derived_status':pd.DataFrame()}
    return {'eligible_geographies':eligible,'continuity_cohorts':review,'invalidation_windows':events,'basis_carry_forward_suppression':basis_suppressed,'source_metrics':source,'derived_lineage':derived_lineage,'features':features,'normalized_features':normalized,'metric_scores':metrics,'aligned_metric_scores':aligned,'dimension_scores':dimensions,'axis_scores':axes,'coordinates':coords,'geometry':geometry,'regime_assignments':assignments,'feature_contributions':fc,'metric_contributions':mc,'dimension_contributions':dc,'coverage_by_cohort':pd.DataFrame(stages),'freshness_components':fresh['component_status'],'freshness_derived':fresh['derived_status']}
