from pathlib import Path
import pandas as pd
import pytest
from regime.local_lb1 import load_config
from regime.diagnostics.local_lc3 import candidate_config_combined,axis_reconcile,review
from scripts.package_local_lc3 import package


def registry():
    return pd.DataFrame([{'scenario_id':'LC2-P2','ma_months':12,'level':35,'short':30,'long':35},{'scenario_id':'LC2-I0','ma_months':9,'level':40,'short':15,'long':45}])


def axes(dates=('2020-01-31','2020-02-29')):
    return pd.DataFrame([{'geo_id':'g0','date':pd.Timestamp(d),'axis':a,'axis_score':v,'max_dimension_age_days':0} for d in dates for a,v in [('demand',.2),('supply',-.1)]])


def test_exact_registry_and_combined_configuration():
    base=load_config();c=candidate_config_combined(base,registry())
    assert c.axes.equals(base.axes) and c.metric_dimensions.equals(base.metric_dimensions)
    inv=c.features[c.features.metric_key.eq('redfin_inventory')]
    assert inv.feature_window.tolist()==['9m','9m/lag3m','9m/lag12m']
    bad=registry();bad.loc[0,'short']=31
    with pytest.raises(ValueError,match='registry'):candidate_config_combined(base,bad)


def test_axis_reconciliation_rejects_unexplained_values_and_explains_calendar():
    a=axes();b=axes(('2020-01-31','2020-02-29','2020-03-31'))
    metric=lambda dates:pd.DataFrame({'geo_id':'g0','date':pd.to_datetime(dates),'canonical_metric_key':'median_sale_price'})
    out=axis_reconcile(b,a,'demand',candidate_metrics=metric(b.date.unique()),reviewed_metrics=metric(a.date.unique()))
    assert out.explanation.value_counts().to_dict()=={'exact_common_key':2,'reviewed_evaluation_calendar_absent':1}
    b.loc[0,'axis_score']+=1e-14
    with pytest.raises(ValueError,match='common-key'):axis_reconcile(b,a,'demand')
    b=axes();b=b[~((b.axis=='demand')&(b.date==pd.Timestamp('2020-02-29')))]
    with pytest.raises(ValueError,match='unresolved'):axis_reconcile(b,a,'demand')
    old=a[~((a.axis=='demand')&(a.date==pd.Timestamp('2020-01-31')))]
    late=pd.DataFrame({'geo_id':['g0','g0'],'date':pd.to_datetime(['2020-01-31','2020-02-29']),'canonical_metric_key':['active_inventory','median_sale_price']})
    maturity=axis_reconcile(a,old,'demand',candidate_metrics=metric(a.date.unique()),reviewed_metrics=late)
    assert 'reviewed_no_mature_axis_metrics' in set(maturity.explanation)


def test_review_keeps_universe_and_never_joins_gaps():
    eligible=pd.DataFrame({'geo_id':[f'g{i}' for i in range(139)]});ref=eligible.iloc[:18].assign(reference_role='core')
    a=axes(('2020-01-31','2020-03-31'));tables=review({'A':a,'B':a,'C':a},eligible,ref)
    assert len(tables['coverage'])==417 and len(tables['reference_selection'])==18
    assert tables['coverage'].classified_months.eq(0).sum()==414
    assert tables['persistence'].consecutive_pairs.eq(0).all()
    assert tables['persistence'].minor_transitions.eq(0).all()
    assert tables['persistence'].max_minor_persistence_months.eq(1).all()
    assert not tables['comparison'].major_changed.any()


def test_output_collision_rejected_before_read(tmp_path):
    from scripts.run_local_lc3 import run
    with pytest.raises(FileExistsError):
        run(baseline='x',db='x',inventory='x',mapping='x',evidence='x',acceptance='x',reference='x',lc1='x',lc2='x',root=tmp_path,run_id='local_lc3_x') if (tmp_path/'local_lc3_x').mkdir() is None else None


def test_combined_shared_engine_synthetic_reconciles_separate_axes():
    from test_local_lb1 import synthetic
    from regime.local_lb1 import calculate
    from regime.diagnostics.local_lc1 import candidate_config
    from regime.diagnostics.local_lc2 import weight_config
    source,cohorts=synthetic();eligible=pd.DataFrame({'geo_id':cohorts.geo_id,'geo_name':cohorts.geo_id});base=load_config()
    p=calculate(eligible,source,cohorts,weight_config(base,'price_affordability',(35,30,35)))
    i=calculate(eligible,source,cohorts,candidate_config(base,'inventory',9))
    c=calculate(eligible,source,cohorts,candidate_config_combined(base,registry()))
    assert axis_reconcile(c['axis_scores'],p['axis_scores'],'demand').difference.fillna(0).eq(0).all()
    assert axis_reconcile(c['axis_scores'],i['axis_scores'],'supply').difference.fillna(0).eq(0).all()
    a=c['aligned_metric_scores'];bad=a.canonical_metric_key.isin(['population','median_household_income','price_to_income']) & (a.metric_date<pd.Timestamp('2021-01-01')) & (a.evaluation_date>=pd.Timestamp('2021-01-01'))
    assert not bad.any()


def test_fixture_end_to_end_run_and_compact_package(tmp_path,monkeypatch):
    import json
    from regime.artifacts import RegimeArtifactStore
    from regime.local_lb1 import calculate
    from regime.diagnostics.local_lc1 import candidate_config
    from regime.diagnostics.local_lc2 import weight_config
    from regime.serving_input import sha256_file
    from test_local_lb1 import synthetic
    import scripts.run_local_lc3 as runner
    source,cohorts=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(cohorts.geo_id)].assign(cohort='never_matched');cohorts=pd.concat([cohorts,missing[['geo_id','cohort']]],ignore_index=True)
    cfg=load_config();base=calculate(eligible,source,cohorts,cfg)
    p=calculate(eligible,source,cohorts,weight_config(cfg,'price_affordability',(35,30,35)))
    i=calculate(eligible,source,cohorts,candidate_config(cfg,'inventory',9))
    inroot=tmp_path/'input';inroot.mkdir();baseline=inroot/runner.BASELINE;bs=RegimeArtifactStore(inroot)
    bs.initialize_run(runner.BASELINE,experiment_id='fixture')
    for name in ('source_metrics','axis_scores','features','normalized_features','metric_scores','aligned_metric_scores','dimension_scores','coordinates','regime_assignments'):bs.write_dataframe(runner.BASELINE,name,base[name])
    bs.update_manifest(runner.BASELINE,status='complete')
    for name in ('db','mapping','evidence','acceptance'): (inroot/name).write_text('[]')
    supplement=inroot/'supplement';supplement.mkdir();(supplement/'inventory.json').write_text('{}')
    lc1=inroot/'lc1';lc1.mkdir();lc2=inroot/'lc2';lc2.mkdir()
    pd.DataFrame([{'scenario_id':'price_affordability_ma12','ma_months':12},{'scenario_id':'inventory_ma9','ma_months':9}]).to_parquet(lc1/'scenario_registry.parquet',index=False)
    registry().to_parquet(lc2/'scenario_registry.parquet',index=False)
    pd.concat([p['axis_scores'].assign(scenario_id='LC2-P2',comparison_index=2),i['axis_scores'].assign(scenario_id='LC2-I0',comparison_index=0)]).to_parquet(lc2/'axis_chronology.parquet',index=False)
    pd.concat([p['feature_contributions'].assign(scenario_id='LC2-P2'),i['feature_contributions'].assign(scenario_id='LC2-I0')]).to_parquet(lc2/'feature_anatomy.parquet',index=False)
    pd.concat([p['metric_scores'][p['metric_scores'].canonical_metric_key.isin(['median_sale_price','median_ppsf','price_to_income'])].assign(scenario_id='LC2-P2'),i['metric_scores'][i['metric_scores'].canonical_metric_key.eq('active_inventory')].assign(scenario_id='LC2-I0')]).to_parquet(lc2/'candidate_metrics.parquet',index=False)
    pd.DataFrame({'scenario_id':['LC2-P2'],'rows':[1]}).to_parquet(lc2/'coverage_maturity.parquet',index=False)
    ref=Path('tests/fixtures/local_lb1/reference_market_manifest.csv')
    config_hashes={str(p):sha256_file(p) for p in runner.CONFIG_FILES}
    common={'baseline_run_id':runner.BASELINE,'baseline_manifest_sha256':runner.LB1_SHA,'serving_db_sha256':runner.R3_SHA,'supplement_inventory_id':runner.INVENTORY_ID,'mapping_sha256':runner.MAPPING_SHA,'evidence_archive_sha256':runner.EVIDENCE_SHA,'reference_manifest_sha256':sha256_file(ref),'config_hashes':config_hashes,'acceptance_identity':'fixture'}
    monkeypatch.setattr(runner,'reviewed',lambda path,expected,schema:{**common,'lc1_manifest_sha256':runner.LC1_SHA})
    fixed={str(baseline/'manifest.json'):runner.LB1_SHA,str(inroot/'db'):runner.R3_SHA,str(inroot/'mapping'):runner.MAPPING_SHA,str(inroot/'evidence'):runner.EVIDENCE_SHA}
    monkeypatch.setattr(runner,'sha256_file',lambda p:fixed.get(str(p),sha256_file(p)))
    monkeypatch.setattr(runner,'load_acceptance',lambda p:{'acceptance_identity':'fixture'})
    monkeypatch.setattr(runner,'continuity_review',lambda *args:cohorts)
    monkeypatch.setattr(runner,'compose_verified_inventory',lambda *args:(eligible,source,None,(pd.DataFrame(columns=['geo_id','date','canonical_metric_key']),pd.DataFrame()),runner.R3_SHA))
    monkeypatch.setattr(runner,'verify_supplement_inventory',lambda *args:({},[],[],pd.DataFrame()))
    monkeypatch.setattr(runner,'reconcile_observations',lambda records:([],[]))
    root=tmp_path/'run';out=runner.run(baseline=baseline,db=inroot/'db',inventory=supplement/'inventory.json',mapping=inroot/'mapping',evidence=inroot/'evidence',acceptance=inroot/'acceptance',reference=ref,lc1=lc1,lc2=lc2,root=root,run_id='local_lc3_fixture')
    assert (out/'summary.md').is_file() and (out/'review_comparison.parquet').is_file()
    assert len(package(out,tmp_path/'review.zip'))==64
    with pytest.raises(FileExistsError):package(out,tmp_path/'review.zip')
