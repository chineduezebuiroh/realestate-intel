import hashlib
import subprocess
import sys
from pathlib import Path
import numpy as np
import pandas as pd
import pytest
from regime.local_lb1 import load_config,calculate,segmented_features,contributions
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes


def synthetic():
    geos=['20019_district_of_columbia_dc__zip','20020_district_of_columbia_dc__zip','20002_district_of_columbia_dc__zip','20001_district_of_columbia_dc__zip']
    cohorts=['continuous_geography_screen_pass','boundary_discontinuity','new_2020_basis','discontinued_after_2010_basis']
    review=pd.DataFrame({'geo_id':geos,'cohort':cohorts})
    source=[]
    for g,cohort in zip(geos,cohorts):
        for i,d in enumerate(pd.date_range('2010-01-31','2025-12-31',freq='ME')):
            for key,val,origin in [('median_sale_price',100000+i*100,'redfin_median_sale_price'),('median_ppsf',100+i,'redfin_median_ppsf'),('active_inventory',100+i,'redfin_inventory')]:
                source.append({'geo_id':g,'date':d,'canonical_metric_key':key,'value':val,'metric_origin':origin})
        for y in range(2011,2025):
            if cohort=='new_2020_basis' and y<=2020 or cohort=='discontinued_after_2010_basis' and y>=2021:continue
            for key,val,origin in [('population',0 if y==2018 else 1000+y,'census_acs5_pop_total'),('median_household_income',0 if y==2019 else 30000+(y-2010)*1000,'census_acs5_median_household_income')]:
                source.append({'geo_id':g,'date':pd.Timestamp(f'{y}-12-31'),'canonical_metric_key':key,'value':val,'metric_origin':origin})
    return pd.DataFrame(source),review


def test_config_carries_macro_features_and_context_excluded_from_axes():
    cfg=load_config();macro=pd.read_csv('config/feature_registry.csv',dtype=str).fillna('')
    for _,r in cfg.features.iterrows():
        prior=macro[macro.feature_key.eq(r.feature_key)].iloc[0].copy()
        if prior.metric_key.startswith('acs1_'):prior['metric_key']=prior.metric_key.replace('acs1_','acs5_')
        pd.testing.assert_series_equal(r,prior,check_names=False)
    assert dict(zip(cfg.axes.dimension,cfg.axes.dimension_weight))=={'price':'0.7','affordability':'0.3','supply':'1.0'}
    assert 'market_context' not in set(cfg.axes.dimension)


def test_segment_reset_alignment_and_zero_safety():
    data,review=synthetic();cfg=load_config();source,lineage,features,normalized,metrics,aligned,_=segmented_features(data,review,cfg)
    assert set(features.canonical_metric_key)>={'population','median_household_income','price_to_income'}
    assert np.isfinite(features.raw_feature_value).all()
    material=review.iloc[1].geo_id;passed=review.iloc[0].geo_id;discontinued=review.iloc[3].geo_id
    m=aligned[(aligned.geo_id==material)&aligned.canonical_metric_key.isin(['population','median_household_income','price_to_income'])]
    assert not ((m.continuity_segment=='old') & (m.evaluation_date>=pd.Timestamp('2021-01-01'))).any()
    assert not ((m.continuity_segment=='new') & (m.metric_date<pd.Timestamp('2021-01-01'))).any()
    old=aligned[(aligned.geo_id==discontinued)&aligned.canonical_metric_key.isin(['population','median_household_income','price_to_income'])]
    assert not (old.evaluation_date>=pd.Timestamp('2021-01-01')).any()
    full=features[(features.geo_id==passed)&features.canonical_metric_key.eq('population')]
    assert set(full.continuity_segment)=={'full'}
    redfin=features[(features.geo_id==material)&features.canonical_metric_key.eq('median_sale_price')]
    assert set(redfin.continuity_segment)=={'redfin'} and (redfin.date.dt.year==2021).any()
    later=normalized[(normalized.geo_id==material)&normalized.canonical_metric_key.eq('median_household_income')&(normalized.date.dt.year>=2021)]
    assert later.empty or later.date.min().year>=2024
    assert source[(source.canonical_metric_key=='population')&(source.value==0)].shape[0]>0
    assert not np.isinf(source.value).any()


def test_effective_renormalization_and_context_no_axis():
    cfg=load_config();date=pd.Timestamp('2024-12-31')
    aligned=pd.DataFrame([{'geo_id':'x','evaluation_date':date,'canonical_metric_key':'median_sale_price','metric_score':.4,'metric_age_days':0},{'geo_id':'x','evaluation_date':date,'canonical_metric_key':'population','metric_score':.8,'metric_age_days':0}])
    dims=score_dimensions(aligned,config=cfg,model='local');axes=score_axes(dims,config=cfg)
    assert set(dims.dimension)=={'price','market_context'} and set(axes.axis)=={'demand'}
    assert axes.iloc[0].axis_score==pytest.approx(.4) and axes.iloc[0].dimension_weight_sum==pytest.approx(.7)
    assert dims.set_index('dimension').loc['market_context','metric_weight_sum']==.5


def test_macro_eight_stage_equivalence_fixture():
    import os
    p=subprocess.run([sys.executable,'tests/fixtures/local_lb0/macro_equivalence.py'],capture_output=True,text=True,check=True,env={**os.environ,'PYTHONPATH':'.'})
    assert p.stdout.strip()==Path('tests/fixtures/local_lb0/macro_equivalence_expected.txt').read_text().strip()


def test_synthetic_full_calculation_artifact_integrity(tmp_path):
    from regime.artifacts import RegimeArtifactStore
    data,review=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    # Include all eligible ZIPs in the continuity lineage, even without facts.
    missing=eligible[~eligible.geo_id.isin(review.geo_id)].assign(cohort='never_matched')
    review=pd.concat([review,missing[['geo_id','cohort']]],ignore_index=True)
    frames=calculate(eligible,data,review,load_config())
    assert len(frames['eligible_geographies'])==139
    assert not frames['regime_assignments'].empty
    assert 'market_context' in set(frames['dimension_scores'].dimension)
    assert 'market_context' not in set(frames['dimension_contributions'].dimension)
    assert set(frames['dimension_contributions'].axis)<={'demand','supply'}
    store=RegimeArtifactStore(tmp_path);store.initialize_run('local_lb1_fixture',experiment_id='local_lb1_v1')
    for name,frame in frames.items():store.write_dataframe('local_lb1_fixture',name,frame)
    check=store.verify_run('local_lb1_fixture');assert check['hash_matches'].all()
    with pytest.raises(Exception):store.initialize_run('local_lb1_fixture',experiment_id='local_lb1_v1')


def test_income_omission_blocks_derived_and_aligned_carry():
    data,review=synthetic();geo=review.iloc[0].geo_id
    data=data[~((data.geo_id==geo)&data.canonical_metric_key.eq('median_household_income')&(data.date.dt.year==2016))].copy()
    from sources.census_acs.local_zcta import native_id
    omissions=[{'native_geo_id':native_id('20019',2016),'vintage':2016,'variable':'B19013_001E','classification':'provider_null'}]
    mapping=[{'zcta_geo_id':native_id('20019',2016),'acs_vintage':2016,'zip_geo_id':geo}]
    _,lineage,features,normalized,metrics,aligned,events=segmented_features(data,review,load_config(),omissions=omissions,mapping=mapping)
    target=aligned[(aligned.geo_id==geo)&aligned.canonical_metric_key.isin(['median_household_income','price_to_income'])]
    assert target[(target.evaluation_date>=pd.Timestamp('2016-12-31'))&(target.evaluation_date<pd.Timestamp('2017-12-31'))].empty
    assert not events.empty
    redfin=aligned[(aligned.geo_id==geo)&aligned.canonical_metric_key.eq('median_sale_price')]
    assert not redfin[(redfin.evaluation_date>=pd.Timestamp('2016-12-31'))&(redfin.evaluation_date<pd.Timestamp('2017-12-31'))].empty


def test_income_updates_when_december_redfin_price_is_missing():
    from regime.local_lb1 import _derive_local,invalidation_windows
    geo='20019_district_of_columbia_dc__zip';review=pd.DataFrame([{'geo_id':geo,'cohort':'continuous_geography_screen_pass'}])
    source=pd.DataFrame([{'geo_id':geo,'date':pd.Timestamp(d),'canonical_metric_key':key,'value':v,'metric_origin':origin} for d,key,v,origin in [
        ('2018-12-31','median_sale_price',100,'redfin_median_sale_price'),('2018-12-31','median_household_income',10,'census_acs5_median_household_income'),
        ('2019-12-31','median_household_income',20,'census_acs5_median_household_income'),('2020-01-31','median_sale_price',100,'redfin_median_sale_price')]])
    windows,_=invalidation_windows(source,[],[]);derived,_=_derive_local(source,review,windows)
    assert derived.loc[derived.date.eq(pd.Timestamp('2020-01-31')),'value'].iloc[0]==5


def test_synthetic_runner_persists_all_artifacts_and_rejects_collision(tmp_path,monkeypatch):
    import json
    import regime.local_lb1 as lb1
    from regime.artifacts import RegimeArtifactStore
    data,review=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(review.geo_id)].assign(cohort='never_matched')
    review=pd.concat([review,missing[['geo_id','cohort']]],ignore_index=True)
    inputs=tmp_path/'input-files';inputs.mkdir()
    paths={k:inputs/k for k in ('db','mapping','archive','acceptance')}
    for p in paths.values():p.write_text('[]')
    root=tmp_path/'supplement';root.mkdir();inventory=root/'inventory.json';inventory.write_text('{}')
    actual_hash=lb1.sha256_file
    special={str(paths['db']):lb1.R3_SHA,str(paths['mapping']):lb1.MAPPING_SHA,str(paths['archive']):lb1.EVIDENCE_SHA}
    monkeypatch.setattr(lb1,'sha256_file',lambda p:special.get(str(p),actual_hash(p)))
    monkeypatch.setattr(lb1,'load_acceptance',lambda p:{'acceptance_identity':'fixture'})
    monkeypatch.setattr(lb1,'continuity_review',lambda *args:review)
    monkeypatch.setattr(lb1,'compose_verified_inventory',lambda *args:(eligible,data,None,(pd.DataFrame({'geo_id':[]}),pd.DataFrame()),lb1.R3_SHA))
    monkeypatch.setattr(lb1,'verify_supplement_inventory',lambda *args:({},[],[],pd.DataFrame()))
    result=lb1.run(db_path=paths['db'],inventory_path=inventory,mapping_path=paths['mapping'],evidence_path=paths['archive'],acceptance_path=paths['acceptance'],run_id='local_lb1_fixture',artifact_root=tmp_path/'runs')
    assert result['status']=='complete' and not result['metadata']['point_in_time_reconstruction']
    checks=RegimeArtifactStore(tmp_path/'runs').verify_run('local_lb1_fixture');assert checks['hash_matches'].all()
    with pytest.raises(Exception):lb1.run(db_path=paths['db'],inventory_path=inventory,mapping_path=paths['mapping'],evidence_path=paths['archive'],acceptance_path=paths['acceptance'],run_id='local_lb1_fixture',artifact_root=tmp_path/'runs')


def test_read_only_comparison_preserves_reference_selection(tmp_path):
    from regime.artifacts import RegimeArtifactStore
    from scripts.review_local_lb1 import review as run_review
    data,cohorts=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(cohorts.geo_id)].assign(cohort='never_matched');cohorts=pd.concat([cohorts,missing[['geo_id','cohort']]],ignore_index=True)
    frames=calculate(eligible,data,cohorts,load_config());store=RegimeArtifactStore(tmp_path/'runs')
    for rid in ('baseline','candidate'):
        store.initialize_run(rid,experiment_id='fixture',metadata={'serving_db_sha256':'frozen'})
        for name,frame in frames.items():store.write_dataframe(rid,name,frame)
        store.update_manifest(rid,status='complete')
    selection=tmp_path/'lb0-6.csv';selection.write_text('geo_id,selection_group\n20019_district_of_columbia_dc__zip,core\n20020_district_of_columbia_dc__zip,stress\n')
    original=selection.read_bytes()
    result=run_review(lb0_root=tmp_path/'runs',lb0_id='baseline',lb1_root=tmp_path/'runs',lb1_id='candidate',reference_manifest=selection,output=tmp_path/'review')
    assert result['cutoff']=='2026-08-31' and not result['point_in_time_reconstruction']
    assert selection.read_bytes()==original and (tmp_path/'review'/'persistence_and_transitions.csv').exists()
    with pytest.raises(FileExistsError):run_review(lb0_root=tmp_path/'runs',lb0_id='baseline',lb1_root=tmp_path/'runs',lb1_id='candidate',reference_manifest=selection,output=tmp_path/'review')
