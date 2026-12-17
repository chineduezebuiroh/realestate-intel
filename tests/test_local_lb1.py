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
    data,review=synthetic();cfg=load_config();source,lineage,features,normalized,metrics,aligned,_,_=segmented_features(data,review,cfg)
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
    _,lineage,features,normalized,metrics,aligned,events,_=segmented_features(data,review,load_config(),omissions=omissions,mapping=mapping)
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
    selection=tmp_path/'lb0-6.csv';selection.write_bytes(Path('tests/fixtures/local_lb1/reference_market_manifest.csv').read_bytes())
    original=selection.read_bytes()
    result=run_review(lb0_root=tmp_path/'runs',lb0_id='baseline',lb1_root=tmp_path/'runs',lb1_id='candidate',reference_manifest=selection,output=tmp_path/'review')
    assert result['cutoff']=='2026-08-31' and not result['point_in_time_reconstruction']
    assert selection.read_bytes()==original and (tmp_path/'review'/'persistence_and_transitions.csv').exists()
    selected=pd.read_csv(tmp_path/'review'/'reference_selection.csv',dtype=str).fillna('');expected=pd.read_csv(selection,dtype=str).fillna('')
    assert len(selected)==18
    pd.testing.assert_frame_equal(selected[expected.columns],expected)
    with pytest.raises(FileExistsError):run_review(lb0_root=tmp_path/'runs',lb0_id='baseline',lb1_root=tmp_path/'runs',lb1_id='candidate',reference_manifest=selection,output=tmp_path/'review')


def test_basis_transition_blocks_old_income_and_alignment_for_both_cohorts():
    data,review=synthetic()
    # Remove unrelated zero-income interruption to isolate geography behavior.
    data.loc[data.canonical_metric_key.eq('median_household_income') & data.value.eq(0),'value']=35000
    source,lineage,features,normalized,metrics,aligned,events,suppressed=segmented_features(data,review,load_config())
    for geo in review.geo_id.iloc[:2]:
        income=lineage[(lineage.geo_id==geo)&lineage.component_metric_key.eq('median_household_income')]
        assert not ((pd.to_datetime(income.component_source_date).dt.year<=2020)&(pd.to_datetime(income.date).dt.year>=2021)).any()
        target=aligned[(aligned.geo_id==geo)&aligned.canonical_metric_key.isin(['population','median_household_income','price_to_income'])]
        assert not ((target.metric_date<pd.Timestamp('2021-01-01'))&(target.evaluation_date>=pd.Timestamp('2021-01-01'))).any()
        assert not suppressed[suppressed.geo_id.eq(geo)].empty
        for frame,col in ((features,'date'),(normalized,'date'),(aligned,'evaluation_date')):
            selected=frame[(frame.geo_id==geo)&frame.canonical_metric_key.isin(['median_household_income','price_to_income'])]
            assert selected[(selected[col]>=pd.Timestamp('2021-01-01'))&(selected[col]<pd.Timestamp('2021-12-31'))].empty
    passed=review.iloc[0].geo_id
    assert set(features[(features.geo_id==passed)&features.canonical_metric_key.eq('population')].continuity_segment)=={'full'}
    assert not normalized[(normalized.geo_id==passed)&normalized.canonical_metric_key.eq('population')&(normalized.date.dt.year==2021)].empty


def test_four_new_basis_annual_vintages_do_not_reach_eight_observation_maturity():
    data,review=synthetic();geo=review.iloc[1].geo_id
    _,_,_,normalized,_,_,_,_=segmented_features(data,review,load_config())
    after=normalized[(normalized.geo_id==geo)&normalized.canonical_metric_key.isin(['population','median_household_income'])&(normalized.date.dt.year>=2021)]
    assert after.empty


def test_actual_reference_manifest_schema_preserves_all_rows():
    from scripts.review_local_lb1 import references
    path=Path('tests/fixtures/local_lb1/reference_market_manifest.csv');before=path.read_bytes()
    expected=pd.read_csv(path,dtype=str).fillna('');actual=references(path)
    assert len(actual)==18 and set(actual.reference_role)=={'core','core_candidate','stress_test'}
    pd.testing.assert_frame_equal(actual[expected.columns],expected)
    assert actual.selection_group.tolist()==expected.reference_role.tolist() and path.read_bytes()==before


def test_controlled_lb0_equivalence_for_redfin_supply_and_never_matched():
    from regime.local_lb0 import load_local_config
    from regime._01_feature_engine import build_canonical_source_metrics_with_lineage,build_feature_matrix_with_lineage
    from regime._02_feature_normalizer import normalize_features
    from regime._03_metric_scorer import score_metrics
    from regime._04_asof_aligner import align_metric_scores_asof
    from regime._07_coordinate_engine import build_coordinates
    from regime._08_geometry_engine import assign_geometry
    from regime._09_regime_assignment import assign_regimes
    data,review=synthetic();never='20003_district_of_columbia_dc__zip'
    cloned=data[(data.geo_id==review.iloc[0].geo_id)&data.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])].copy();cloned['geo_id']=never
    data=pd.concat([data,cloned],ignore_index=True);review=pd.concat([review,pd.DataFrame([{'geo_id':never,'cohort':'never_matched'}])],ignore_index=True)
    eligible=pd.DataFrame({'geo_id':review.geo_id,'geo_name':review.geo_id});lb1=calculate(eligible,data,review,load_config())
    cfg=load_local_config();redfin=data[data.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])].copy()
    source,lineage=build_canonical_source_metrics_with_lineage(config=cfg,serving_observations=redfin)
    feats,_=build_feature_matrix_with_lineage(config=cfg,canonical_observations=source,derived_metric_lineage=lineage)
    norm=normalize_features(feats,config=cfg,normalization_path='config/local_lb0/normalization_registry.csv')
    native=score_metrics(norm,config=cfg);aligned=align_metric_scores_asof(native,local_geo_ids=set(review.geo_id))
    dims=score_dimensions(aligned,config=cfg,model='local');axes=score_axes(dims,config=cfg)
    lb0_coordinates=build_coordinates(axes)
    assignments=assign_regimes(assign_geometry(lb0_coordinates),regime_type='local')
    keys=['geo_id','date','canonical_metric_key'];cols=keys+['metric_score']
    l1=lb1['metric_scores'];l1=l1[l1.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])]
    pd.testing.assert_frame_equal(native[cols].sort_values(keys).reset_index(drop=True),l1[cols].sort_values(keys).reset_index(drop=True),check_exact=True)
    keys=['geo_id','date'];l0s=axes[axes.axis.eq('supply')][keys+['axis_score']];l1s=lb1['axis_scores'][lb1['axis_scores'].axis.eq('supply')][keys+['axis_score']]
    pd.testing.assert_frame_equal(l0s.sort_values(keys).reset_index(drop=True),l1s.sort_values(keys).reset_index(drop=True),check_exact=True)
    coord_cols=keys+['x_supply','y_demand','radius','angle_degrees']
    pd.testing.assert_frame_equal(lb0_coordinates[lb0_coordinates.geo_id.eq(never)][coord_cols].sort_values(keys).reset_index(drop=True),lb1['coordinates'][lb1['coordinates'].geo_id.eq(never)][coord_cols].sort_values(keys).reset_index(drop=True),check_exact=True)
    cols=keys+['major_regime','minor_regime','supply_pressure_score','demand_strength_score']
    a=assignments[assignments.geo_id.eq(never)][cols].sort_values(keys).reset_index(drop=True)
    b=lb1['regime_assignments'][lb1['regime_assignments'].geo_id.eq(never)][cols].sort_values(keys).reset_index(drop=True)
    pd.testing.assert_frame_equal(a,b,check_exact=True)
