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
    from regime.diagnostics.local_lc1 import write_review
    from regime.diagnostics.local_lc2 import write_decomposition_charts
    write_review(result,tmp_path);write_decomposition_charts(result,tmp_path)
    assert (tmp_path/'index.html').is_file()
    assert list(tmp_path.glob('*__normalized_feature.svg'))
