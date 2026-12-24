import hashlib,json
from pathlib import Path
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal
from regime.local_production import load_config,config_identity,geography_status,run_offline as run
from regime.local_engine import calculate
from regime.diagnostics.local_lc3 import candidate_config_combined
from test_local_lb1 import synthetic


def registry():
    return pd.DataFrame([{'scenario_id':'LC2-P2','ma_months':12,'level':35,'short':30,'long':35},{'scenario_id':'LC2-I0','ma_months':9,'level':40,'short':15,'long':45}])


def test_production_policy_exactly_matches_reviewed_calculation():
    from regime.local_lb1 import load_config as baseline
    source,cohorts=synthetic();eligible=pd.DataFrame({'geo_id':cohorts.geo_id,'geo_name':cohorts.geo_id})
    approved=candidate_config_combined(baseline(),registry());prod=load_config()
    expected=calculate(eligible,source,cohorts,approved)
    actual=calculate(eligible,source,cohorts,prod,normalization_path=Path('config/local_production_v1/normalization_registry.csv'))
    assert set(actual)==set(expected)
    for name in actual:assert_frame_equal(actual[name],expected[name],check_exact=True,check_dtype=False,obj=name)
    assert 'market_context' not in set(prod.axes.dimension)


def test_geography_status_is_cutoff_specific():
    eligible=pd.DataFrame({'geo_id':['a','b','c']});assign=pd.DataFrame({'geo_id':['a','b','c'],'date':pd.to_datetime(['2026-08-31','2026-07-31','2027-01-31'])})
    x=geography_status(eligible,assign,pd.Timestamp('2026-08-31')).set_index('geo_id')
    assert x.loc['a','status']=='classified' and x.loc['b','status']=='insufficient_evidence' and x.loc['b','ever_classified'] and not x.loc['c','ever_classified']


def test_end_to_end_fixture_production_and_exact_reconciliation(tmp_path,monkeypatch):
    from regime.artifacts import RegimeArtifactStore
    from regime.local_lb1 import load_config as baseline
    from regime.serving_input import sha256_file
    import regime.local_production as prod
    import scripts.reconcile_local_production as recon
    source,cohorts=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(cohorts.geo_id)].assign(cohort='never_matched');cohorts=pd.concat([cohorts,missing[['geo_id','cohort']]],ignore_index=True)
    geo=cohorts.iloc[0].geo_id
    line=pd.DataFrame({'geo_id':[geo,geo],'date':pd.to_datetime(['2024-12-31','2027-12-31']),'canonical_metric_key':['median_household_income','median_household_income']})
    mock=tmp_path/'inputs';mock.mkdir();inventory=mock/'inventory.json';inventory.write_text('{}')
    for name in ('db','mapping','evidence','acceptance'):(mock/name).write_text('[]')
    aid='a'*64;iid='b'*64
    mapping=[{'zip_geo_id':geo,'zcta_geo_id':'future-zcta','acs_vintage':2027}]
    (mock/'mapping').write_text(json.dumps(mapping))
    omissions=[{'native_geo_id':'future-zcta','vintage':2027,'variable':'B19013_001E'}]
    monkeypatch.setattr(prod,'load_acceptance',lambda *args,**kw:{'acceptance_identity':aid})
    monkeypatch.setattr(prod,'validate_geography',lambda *args:cohorts)
    future=source[source.metric_origin.str.startswith('redfin') & pd.to_datetime(source.date).ge('2024-01-01')].copy()
    future['date']=pd.to_datetime(future.date)+pd.DateOffset(years=2)
    supplied=pd.concat([source,future],ignore_index=True)
    monkeypatch.setattr(prod,'compose_verified_inventory_for_serving',lambda *args,**kw:(eligible,supplied,None,(line,pd.DataFrame()),sha256_file(mock/'db')))
    monkeypatch.setattr(prod,'verify_supplement_inventory',lambda *args:({},[],[],pd.DataFrame()))
    monkeypatch.setattr(prod,'reconcile_observations',lambda records:([],omissions))
    root=tmp_path/'runs';meta=run(db_path=mock/'db',db_sha256=sha256_file(mock/'db'),inventory_path=inventory,inventory_id=iid,mapping_path=mock/'mapping',mapping_sha256=sha256_file(mock/'mapping'),evidence_path=mock/'evidence',evidence_sha256=sha256_file(mock/'evidence'),acceptance_path=mock/'acceptance',acceptance_sha256=sha256_file(mock/'acceptance'),acceptance_id=aid,expected_config_id=config_identity()[0],reporting_month='2026-08',run_id='local_production_fixture',artifact_root=root)
    assert meta['status']=='complete';store=RegimeArtifactStore(root);status=store.read_dataframe('local_production_fixture','geography_status');assert len(status)==139
    from scripts.accept_local_monthly_offline import reconcile as compare_monthly
    fixture = root / "local_production_fixture"
    import shutil
    control = shutil.copytree(fixture, tmp_path / "control" / fixture.name)
    assert len(compare_monthly(fixture, control)) == 24
    assert pd.to_datetime(store.read_dataframe('local_production_fixture','source_metrics').date).max()>pd.Timestamp('2026-08-31')
    assert pd.to_datetime(store.read_dataframe('local_production_fixture','acs_mapping_lineage').date).max()>pd.Timestamp('2026-08-31')
    assert pd.to_datetime(store.read_dataframe('local_production_fixture','invalidation_windows').invalid_from).max()>pd.Timestamp('2026-08-31')
    assert meta['metadata']['reporting_date']=='2026-08-31'
    assert pd.Timestamp(meta['metadata']['latest_engine_evaluation_date'])>pd.Timestamp('2026-08-31')
    assert meta['metadata']['historical_score_semantics']=='full_snapshot_restated'
    expected_status=geography_status(eligible,store.read_dataframe('local_production_fixture','regime_assignments'),pd.Timestamp('2026-08-31'))
    assert_frame_equal(status.reset_index(drop=True),expected_status.reset_index(drop=True),check_exact=True)
    coverage=store.read_dataframe('local_production_fixture','reporting_coverage_by_cohort')
    full=store.read_dataframe('local_production_fixture','coverage_by_cohort')
    assert not coverage.empty and not full.empty
    assert coverage.loc[coverage.stage.eq('assignments'),'geographies'].sum()<=full.loc[full.stage.eq('assignments'),'geographies'].sum()
    bad_binding=tmp_path/'bad-binding.json';bad_binding.write_text('{}')
    with pytest.raises(ValueError,match='invalid Local input binding identity'):
        run(db_path=mock/'db',db_sha256=sha256_file(mock/'db'),inventory_path=inventory,inventory_id=iid,mapping_path=mock/'mapping',mapping_sha256=sha256_file(mock/'mapping'),evidence_path=mock/'evidence',evidence_sha256=sha256_file(mock/'evidence'),acceptance_path=mock/'acceptance',acceptance_sha256=sha256_file(mock/'acceptance'),acceptance_id=aid,expected_config_id=config_identity()[0],reporting_month='2026-08',run_id='local_production_bad_binding',artifact_root=root,input_binding_path=bad_binding)
    assert not (root/'local_production_bad_binding').exists()
    with pytest.raises(ValueError,match='configuration identity mismatch'):
        run(db_path=mock/'db',db_sha256=sha256_file(mock/'db'),inventory_path=inventory,inventory_id=iid,mapping_path=mock/'mapping',mapping_sha256=sha256_file(mock/'mapping'),evidence_path=mock/'evidence',evidence_sha256=sha256_file(mock/'evidence'),acceptance_path=mock/'acceptance',acceptance_sha256=sha256_file(mock/'acceptance'),acceptance_id=aid,expected_config_id='c'*64,reporting_month='2026-08',run_id='local_production_wrong_config',artifact_root=root)
    with pytest.raises(FileExistsError):run(db_path=mock/'db',db_sha256=sha256_file(mock/'db'),inventory_path=inventory,inventory_id=iid,mapping_path=mock/'mapping',mapping_sha256=sha256_file(mock/'mapping'),evidence_path=mock/'evidence',evidence_sha256=sha256_file(mock/'evidence'),acceptance_path=mock/'acceptance',acceptance_sha256=sha256_file(mock/'acceptance'),acceptance_id=aid,expected_config_id=config_identity()[0],reporting_month='2026-08',run_id='local_production_fixture',artifact_root=root)
    cfg=candidate_config_combined(baseline(),registry());frames=calculate(eligible,supplied,cohorts,cfg,omissions=omissions,mapping=mapping);frames['acs_mapping_lineage']=line
    policy={'scenario_ids':['LC2-P2','LC2-I0'],'features':cfg.features.fillna('').astype(str).to_dict('records'),'source_metrics':cfg.source_metrics.fillna('').astype(str).to_dict('records'),'metric_dimensions':cfg.metric_dimensions.fillna('').astype(str).to_dict('records'),'axes':cfg.axes.fillna('').astype(str).to_dict('records')}
    ph=hashlib.sha256(json.dumps(policy,sort_keys=True,separators=(',',':')).encode()).hexdigest();lcroot=tmp_path/'lc3';ls=RegimeArtifactStore(lcroot);ls.initialize_run('fixture',experiment_id='fixture',metadata={'policy':policy,'policy_sha256':ph,'serving_db_sha256':meta['metadata']['serving_db_sha256'],'inventory_id':meta['metadata']['inventory_id'],'mapping_sha256':meta['metadata']['mapping_sha256'],'evidence_archive_sha256':meta['metadata']['evidence_sha256'],'acceptance_identity':meta['metadata']['acceptance_identity']})
    for name,frame in frames.items():ls.write_dataframe('fixture','candidate_'+name,frame)
    ls.update_manifest('fixture',status='complete');monkeypatch.setattr(recon,'LC3_MANIFEST',sha256_file(lcroot/'fixture'/'manifest.json'));monkeypatch.setattr(recon,'LC3_POLICY',ph)
    result=recon.reconcile(production=root/'local_production_fixture',lc3=lcroot/'fixture',output=tmp_path/'comparison')
    assert result['exact_full_history'] and result['exact_cutoff'] and result['eligible_geographies']==139
    axes=store.read_dataframe('local_production_fixture','axis_scores');axes.loc[axes.index[0],'axis_score']+=1e-14
    store.write_dataframe('local_production_fixture','axis_scores',axes,allow_overwrite=True)
    with pytest.raises(ValueError, match='axis_scores composition mismatch'):
        compare_monthly(fixture, control)
    with pytest.raises(ValueError,match='full-history analytical mismatch: axis_scores'):
        recon.reconcile(production=root/'local_production_fixture',lc3=lcroot/'fixture',output=tmp_path/'mismatch')


def test_production_redfin_adapter_matches_lb0_selection(tmp_path):
    from regime._00_config_loader import RegimeConfig
    from regime.local_lb0 import load_local_config
    from regime.local_serving_input import load_local_input
    from test_local_lb0 import make_db
    db=tmp_path/'input.duckdb';digest=make_db(db);cfg=load_config()
    dims=cfg.metric_dimensions[cfg.metric_dimensions.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])].copy()
    input_cfg=RegimeConfig(cfg.source_metrics,cfg.features,dims,cfg.axes)
    old=load_local_input(db,digest,load_local_config());new=load_local_input(db,digest,input_cfg)
    assert_frame_equal(old[0],new[0],check_exact=True);assert_frame_equal(old[1],new[1],check_exact=True);assert old[2]==new[2]


def test_legacy_r3_guard_remains_and_production_accepts_explicit_serving_identity(tmp_path):
    from regime.local_acs5_input import _verified_mapping
    from regime.serving_input import sha256_file
    mapping=tmp_path/'mapping.json';mapping.write_text('[]');digest=sha256_file(mapping)
    with pytest.raises(ValueError,match='frozen August R3'):_verified_mapping('a'*64,mapping,digest)
    assert _verified_mapping('a'*64,mapping,digest,require_august_r3=False)==[]
    with pytest.raises(ValueError,match='serving database digest'):_verified_mapping('not-a-digest',mapping,digest,require_august_r3=False)
