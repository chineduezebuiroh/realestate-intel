import pandas as pd
import pytest
from regime.local_lb1 import calculate,load_config
from regime.diagnostics.local_lc1 import STAGES,compare_frames
from regime.diagnostics.local_lc2 import (PRICE_WEIGHTS,INVENTORY_WEIGHTS,weight_config,controls,candidates,review,control_reconciliation)
from test_local_lb1 import synthetic

@pytest.fixture(scope='module')
def data():
    source,cohorts=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(cohorts.geo_id)].assign(cohort='never_matched')
    cohorts=pd.concat([cohorts,missing[['geo_id','cohort']]],ignore_index=True)
    base=load_config();inc=calculate(eligible,source,cohorts,base)
    return eligible,source,cohorts,base,inc


def test_grid_changes_only_approved_weights_and_window(data):
    _,_,_,base,_=data
    for family,grid in [('price_affordability',PRICE_WEIGHTS),('inventory',INVENTORY_WEIGHTS)]:
        for weights in grid:
            cfg=weight_config(base,family,weights)
            assert cfg.axes.equals(base.axes) and cfg.metric_dimensions.equals(base.metric_dimensions)
            assert sum(weights)==100
            assert len(cfg.features)==len(base.features)
    with pytest.raises(ValueError):weight_config(base,'inventory',(1,2,97))


def test_same_window_features_and_opposite_axes(data):
    eligible,source,cohorts,base,inc=data
    control=controls(eligible,source,cohorts,base,incumbent=inc)
    result,reports=candidates(eligible,source,cohorts,base,control)
    assert len(result)==12 and reports.exact.all()
    for family,prefix,axis in [('price_affordability','P','supply'),('inventory','I','demand')]:
        a=control[f'LC2-{prefix}0']['axis_scores'];a=a[a.axis.eq(axis)]
        for n in range(1,5):
            b=result[f'LC2-{prefix}{n}']['axis_scores'];b=b[b.axis.eq(axis)]
            assert compare_frames(a,b,STAGES['axis_scores'],require_exact=True)['exact']
    material=cohorts.iloc[1].geo_id
    for q in result.values():
        a=q['aligned_metric_scores'];a=a[(a.geo_id==material)&a.canonical_metric_key.eq('price_to_income')]
        assert not ((a.metric_date<pd.Timestamp('2021-01-01'))&(a.evaluation_date>=pd.Timestamp('2021-01-01'))).any()


def test_review_controls_and_same_window_support(data,tmp_path):
    from regime.diagnostics.local_lc1 import review_tables
    eligible,source,cohorts,base,inc=data
    cohorts=cohorts.copy();cohorts['candidate_vintages']=[[2019,2020] for _ in range(len(cohorts))]
    control=controls(eligible,source,cohorts,base,incumbent=inc)
    proxy={}
    for family,prefix in [('price_affordability','P'),('inventory','I')]:
        proxy[f'{family}_ma12']=inc
        proxy[f'{family}_ma9']=control['LC2-P-MA9' if prefix=='P' else 'LC2-I0']
        proxy[f'{family}_ma6']=proxy[f'{family}_ma9']
    ref=cohorts.iloc[:4][['geo_id']].assign(reference_role='core',origin='fixture',selection_reason='fixture',resolution_status='resolved',requested_zip='00000',selection_group='core')
    volume=pd.DataFrame(columns=['geo_id','date','value'])
    lc1=review_tables(proxy,cohorts,ref,volume)
    assert control_reconciliation(control,lc1).exact.all()
    all_candidates,_=candidates(eligible,source,cohorts,base,control)
    result=review(all_candidates,cohorts,ref,volume)
    assert set(result['matched_candidate_metrics'].scenario_id)=={f'LC2-{p}{n}' for p in ('P','I') for n in range(5)}
    assert set(result['common_new_lost_metrics'].coverage_status)=={'common'}
    assert len(result['reference_selection'])==len(ref)
    assert set(result['reference_group_statistics'].reference_role)=={'core'}
    assert not result['matched_market_statistics'].duplicated(['scenario_id','metric','geo_id','period','comparison_index']).any()
    assert set(result['cross_window_metric_comparison'].control)=={'LC2-P0','LC2-I-MA12'}
    assert not result['classification_boundary_comparison'].scenario_id.isin(['LC2-P-MA9','LC2-I-MA12']).any()
    assert set(result['cross_window_classification_comparison'].scenario_id)=={'LC2-P-MA9','LC2-I-MA12'}
    assert 'distance_to_boundary_degrees_delta' in result['classification_boundary_comparison']
    assert len(result['raw_feature_chronology']) > len(result['feature_anatomy'].drop_duplicates(['scenario_id','geo_id','date','canonical_metric_key','feature_key']))
    assert set(result['turning_point_event_receipts'].event_kind)<= {'matched','raw_unmatched','score_unmatched'}
    counts=result['turning_point_reconciliation']
    assert (counts.qualified_raw==counts.matched+counts.raw_unmatched).all()
    assert (counts.qualified_score==counts.matched+counts.score_unmatched).all()
    for name,frame in result.items():
        if 'ma_months' in frame and 'scenario_id' in frame:
            assert frame.ma_months.eq(frame.scenario_id.map(lambda x:12 if x.startswith('LC2-P') else 9)).all(),name
        if 'candidate_window' in frame:assert frame.candidate_window.eq(frame.family.map({'price_affordability':12,'inventory':9})).all(),name
    for name in ('cross_window_metric_comparison','cross_window_dimension_scores_differences','cross_window_axis_scores_differences','cross_window_classification_comparison'):
        frame=result[name]; assert set(zip(frame.control,frame.challenger))=={('LC2-P0','LC2-P-MA9'),('LC2-I-MA12','LC2-I0')},name
        if name=='cross_window_metric_comparison':assert (frame.score_delta.fillna(0)==(frame.metric_score_challenger-frame.metric_score_control).fillna(0)).all()
        elif name=='cross_window_classification_comparison':assert (frame.x_supply_delta.fillna(0)==(frame.x_supply_candidate-frame.x_supply_control).fillna(0)).all()
        else:assert (frame.delta.fillna(0)==(frame.filter(regex='_candidate$').iloc[:,0]-frame.filter(regex='_control$').iloc[:,0]).fillna(0)).all()
    from regime.diagnostics.local_lc1 import write_review
    from regime.diagnostics.local_lc2 import write_decomposition_charts
    write_review(result,tmp_path);write_decomposition_charts(result,tmp_path)
    assert (tmp_path/'index.html').is_file()
    assert list(tmp_path.glob('*__normalized_feature.svg'))


def test_turn_receipts_forward_both_unmatched_and_signed_delay():
    from regime.diagnostics.local_lc2 import turn_receipts
    raw=pd.DataFrame({'turning_point_date':pd.to_datetime(['2020-01-31','2021-01-31']),'turning_point_type':['peak','trough'],'qualified':[True,True]})
    score=pd.DataFrame({'turning_point_date':pd.to_datetime(['2020-02-29','2022-01-31']),'turning_point_type':['peak','trough'],'qualified':[True,True]})
    r=turn_receipts(raw,score);assert r.event_kind.value_counts().to_dict()=={'matched':1,'raw_unmatched':1,'score_unmatched':1}
    assert r.loc[r.event_kind.eq('matched'),'signed_delay_months'].iloc[0]==1
    assert r.loc[r.event_kind.eq('score_unmatched'),'incumbent_date'].isna().all()
    assert r.loc[r.event_kind.eq('raw_unmatched'),'challenger_date'].isna().all()


def test_same_window_support_rejects_missing_or_invalid_key():
    from regime.diagnostics.local_lc2 import validate_same_window_support
    d=pd.DataFrame({'geo_id':['g'],'date':pd.to_datetime(['2020-01-31']),'canonical_metric_key':['median_sale_price'],'metric_score':[1.]})
    inv=d.assign(canonical_metric_key='active_inventory');q={f'LC2-{p}{n}':{'metric_scores':d.copy() if p=='P' else inv.copy()} for p in ('P','I') for n in range(5)}
    assert validate_same_window_support(q).identical.all()
    q['LC2-P3']['metric_scores'].loc[0,'metric_score']=float('nan')
    with pytest.raises(ValueError,match='support differs'):validate_same_window_support(q)


def test_scenario_windows_and_chart_labels(tmp_path):
    from regime.diagnostics.local_lc2 import scenario_window,annotate_chart_labels
    assert [scenario_window(x) for x in ('LC2-P1','LC2-I2','LC2-P-MA9','LC2-I-MA12')]==[12,9,9,12]
    p=tmp_path/'x.svg';p.write_text('<text>LC2-P1 LC2-I2 LC2-P-MA9 LC2-I-MA12</text>')
    annotate_chart_labels(tmp_path)
    assert p.read_text()=='<text>LC2-P1 (MA12) LC2-I2 (MA9) LC2-P-MA9 (MA9) LC2-I-MA12 (MA12)</text>'


def test_lc1_review_identity_pinned_and_inventory_verified(tmp_path,monkeypatch):
    import json
    import scripts.run_local_lc2 as runner
    files={f'{i:03}.txt':'fixture' for i in range(458)}
    for name in files:(tmp_path/name).write_text('x')
    manifest={'schema_version':'local_lc1_review_v1','baseline_run_id':runner.BASELINE,'outputs':files}
    (tmp_path/'manifest.json').write_text(json.dumps(manifest))
    monkeypatch.setattr(runner,'sha256_file',lambda p:runner.LC1_REVIEWED_MANIFEST_SHA256 if p.name=='manifest.json' else 'fixture')
    assert runner.verify_lc1_identity(tmp_path,runner.LC1_REVIEWED_MANIFEST_SHA256)==manifest
    with pytest.raises(ValueError,match='identity mismatch'):runner.verify_lc1_identity(tmp_path,'0'*64)
    (tmp_path/'000.txt').unlink()
    with pytest.raises(ValueError,match='integrity'):runner.verify_lc1_identity(tmp_path,runner.LC1_REVIEWED_MANIFEST_SHA256)
