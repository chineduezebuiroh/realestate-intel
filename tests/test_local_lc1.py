import json
from pathlib import Path
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal
from regime.local_lb1 import calculate,load_config
from regime.diagnostics.local_lc1 import (STAGES,FAMILIES,_isolate,build_candidates,candidate_config,
    compare_frames,reconcile_incumbent,review_tables,write_review)
from scripts.package_local_lc1 import package
from test_local_lb1 import synthetic


@pytest.fixture(scope='module')
def campaign():
    source,review=synthetic();eligible=pd.read_csv('config/geo_manifest.generated.csv',dtype=str).fillna('')
    eligible=eligible[eligible.level.eq('zip')][['geo_slug','geo_name']].rename(columns={'geo_slug':'geo_id'})
    missing=eligible[~eligible.geo_id.isin(review.geo_id)].assign(cohort='never_matched')
    review=pd.concat([review,missing[['geo_id','cohort']]],ignore_index=True)
    config=load_config();inc=calculate(eligible,source,review,config)
    return eligible,source,review,config,inc


def test_closed_grid_preserves_local_weights_and_windows(campaign):
    _,_,_,base,_=campaign
    for family in FAMILIES:
        for ma in (6,9,12):
            candidate=candidate_config(base,family,ma)
            assert candidate.axes.equals(base.axes) and candidate.metric_dimensions.equals(base.metric_dimensions)
            assert candidate.features.feature_weight.tolist()==base.features.feature_weight.tolist()
            changed=candidate.features.feature_window.ne(base.features.feature_window)
            assert int(changed.sum())==(0 if ma==12 else 9 if family=='price_affordability' else 3)
    with pytest.raises(ValueError):candidate_config(base,'inventory',3)


def test_incumbent_reconcile_rejects_discrete_and_large_drift(campaign):
    _,_,_,_,inc=campaign
    inc=dict(inc);inc['acs_mapping_lineage']=pd.DataFrame(columns=STAGES['acs_mapping_lineage'])
    assert reconcile_incumbent(inc,inc)['exact'].all()
    x=inc['metric_scores'].copy();x.loc[x.index[0],'metric_score']+=1e-14
    report=compare_frames(inc['metric_scores'],x,STAGES['metric_scores'])
    assert not report['exact'] and report['maximum_absolute_difference']>0
    x.loc[x.index[0],'metric_score']+=1e-5
    with pytest.raises(ValueError,match='drift'):compare_frames(inc['metric_scores'],x,STAGES['metric_scores'])


def test_candidates_isolate_opposite_axis_and_preserve_segments(campaign):
    eligible,source,review,config,inc=campaign
    candidates=build_candidates(eligible,source,review,config,incumbent=inc)
    assert set(candidates)=={f'{f}_ma{m}' for f in FAMILIES for m in (6,9,12)}
    for sid,c in candidates.items():
        family=sid.rsplit('_ma',1)[0];axis='supply' if family=='price_affordability' else 'demand'
        a=inc['axis_scores'];b=c['axis_scores'];keys=['geo_id','date','axis']
        assert_frame_equal(a[a.axis.eq(axis)].sort_values(keys).reset_index(drop=True),b[b.axis.eq(axis)].sort_values(keys).reset_index(drop=True),check_exact=True)
        material=review.iloc[1].geo_id
        z=c['aligned_metric_scores'];z=z[(z.geo_id==material)&z.canonical_metric_key.isin(['population','median_household_income','price_to_income'])]
        assert not ((z.metric_date<pd.Timestamp('2021-01-01'))&(z.evaluation_date>=pd.Timestamp('2021-01-01'))).any()


def test_review_and_package_are_collision_safe(tmp_path,campaign):
    eligible,source,review,config,inc=campaign
    candidates=build_candidates(eligible,source,review,config,incumbent=inc)
    ref=review.iloc[:4][['geo_id']].assign(reference_role='core',origin='fixture',selection_reason='fixture',resolution_status='resolved',requested_zip='00000',selection_group='core')
    volume=pd.DataFrame(columns=['geo_id','date','value'])
    tables=review_tables(candidates,review,ref,volume)
    assert set(tables['common_new_lost_metrics'].coverage_status)<= {'common','new','lost'}
    assert tables['coverage_maturity'].groupby(['scenario_id','stage','metric']).eligible_geographies.sum().eq(139).all()
    out=tmp_path/'review';out.mkdir();write_review(tables,out)
    from regime.serving_input import sha256_file
    files={p.name:sha256_file(p) for p in out.iterdir() if p.is_file()};(out/'manifest.json').write_text(json.dumps({'outputs':files}))
    archive=tmp_path/'evidence.zip';first=package(out,archive);assert len(first)==64
    with pytest.raises(FileExistsError):package(out,archive)


def test_fixture_campaign_reconstructs_incumbent_and_preserves_inputs(tmp_path,monkeypatch,campaign):
    import duckdb
    from regime.artifacts import RegimeArtifactStore
    import scripts.run_local_lc1 as runner
    eligible,source,review,config,inc=campaign
    root=tmp_path/'runs';store=RegimeArtifactStore(root);run_id=runner.BASELINE
    conf={str(p):runner.sha256_file(p) for p in runner.CONFIG_FILES}
    metadata={'model_id':'local_lb1_v1','serving_db_sha256':runner.R3_SHA,'inventory_id':runner.INVENTORY_ID,
              'mapping_sha256':runner.MAPPING_SHA,'evidence_archive_sha256':runner.EVIDENCE_SHA,'config_hashes':conf}
    store.initialize_run(run_id,experiment_id='fixture',metadata=metadata)
    empty=pd.DataFrame(columns=STAGES['acs_mapping_lineage']);inc=dict(inc);inc['acs_mapping_lineage']=empty
    for name in STAGES:store.write_dataframe(run_id,name,inc[name])
    store.update_manifest(run_id,status='complete')
    inp=tmp_path/'inputs';inp.mkdir();db=inp/'r3.duckdb'
    with duckdb.connect(str(db)) as c:c.execute('create table fact_timeseries(geo_id varchar,date date,value double,source_id varchar,metric_id varchar,property_type_id varchar)')
    for name in ('mapping','evidence','acceptance','inventory'): (inp/name).write_text('[]')
    ref=Path('tests/fixtures/local_lb1/reference_market_manifest.csv')
    actual=runner.sha256_file;fixed={str(db):runner.R3_SHA,str(inp/'mapping'):runner.MAPPING_SHA,str(inp/'evidence'):runner.EVIDENCE_SHA}
    monkeypatch.setattr(runner,'sha256_file',lambda p:fixed.get(str(p),actual(p)))
    monkeypatch.setattr(runner,'load_acceptance',lambda p:{'acceptance_identity':'fixture'})
    monkeypatch.setattr(runner,'continuity_review',lambda *args:review)
    monkeypatch.setattr(runner,'compose_verified_inventory',lambda *args:(eligible,source,None,(empty,pd.DataFrame()),runner.R3_SHA))
    monkeypatch.setattr(runner,'verify_supplement_inventory',lambda *args:({},[],[],pd.DataFrame()))
    output=tmp_path/'campaign'
    info=runner.run(baseline=root/run_id,db=db,inventory=inp/'inventory',mapping=inp/'mapping',evidence=inp/'evidence',acceptance=inp/'acceptance',reference=ref,output=output)
    assert not info['automatic_winner'] and not info['point_in_time_reconstruction']
    assert (output/'incumbent_reconciliation.parquet').is_file() and (output/'index.html').is_file()
    with pytest.raises(FileExistsError):runner.run(baseline=root/run_id,db=db,inventory=inp/'inventory',mapping=inp/'mapping',evidence=inp/'evidence',acceptance=inp/'acceptance',reference=ref,output=output)
