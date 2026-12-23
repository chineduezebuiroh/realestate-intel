import json
from pathlib import Path
import pandas as pd
import pytest
from core.source_artifacts.hashing import sha256_json
from regime.serving_input import sha256_file
from regime.local_acs5_governed import assemble,validate_binding,verify_resolved,frame_sha
from sources.census_acs.local_zcta_batch import plan_governed_local_cycle
from test_local_lb1 import synthetic


def test_binding_reconciles_source_lineage_and_detects_conflicts(tmp_path,monkeypatch):
    import regime.local_acs5_governed as g
    data,cohorts=synthetic();eligible=pd.DataFrame({'geo_id':cohorts.geo_id,'geo_name':cohorts.geo_id})
    input_root=tmp_path/'inputs';input_root.mkdir()
    native=pd.DataFrame({'geo_id':[cohorts.iloc[0].geo_id],'date':[pd.Timestamp('2024-12-31')],'canonical_metric_key':['population']})
    for name in ('db','inventory.json','mapping','evidence','acceptance'):(input_root/name).write_text('[]')
    aid='a'*64;iid='b'*64;mh=sha256_file(input_root/'mapping');dh=sha256_file(input_root/'db');eh=sha256_file(input_root/'evidence');ah=sha256_file(input_root/'acceptance')
    monkeypatch.setattr(g,'load_acceptance',lambda *args,**kw:{'acceptance_identity':aid})
    monkeypatch.setattr(g,'validate_geography',lambda *args:cohorts)
    monkeypatch.setattr(g,'verify_supplement_inventory',lambda *args:({'acceptance_identity':aid,'artifacts':[{'artifact_id':'fixture','vintage':2024}]},[{'receipt_sha256':'c'*64}],[],pd.DataFrame({'x':[1]})))
    monkeypatch.setattr(g,'compose_verified_inventory_for_serving',lambda *args,**kw:(eligible,data,None,(native,pd.DataFrame()),dh))
    monkeypatch.setattr(g,'reconcile_observations',lambda records:([],[]))
    args=dict(db=input_root/'db',db_sha256=dh,inventory=input_root/'inventory.json',inventory_id=iid,mapping=input_root/'mapping',mapping_sha256=mh,evidence=input_root/'evidence',evidence_sha256=eh,acceptance=input_root/'acceptance',acceptance_sha256=ah,acceptance_id=aid)
    binding,values=assemble(**args);assert binding['eligible_geographies']==4
    validate_binding(binding,db_sha256=dh,inventory_id=iid,inventory_sha256=sha256_file(input_root/'inventory.json'),mapping_sha256=mh,evidence_sha256=eh,acceptance_sha256=ah,acceptance_id=aid)
    assert verify_resolved(binding,eligible,data,cohorts,native,[],[],{'acceptance_identity':aid,'artifacts':[{'artifact_id':'fixture','vintage':2024}]},[{'receipt_sha256':'c'*64}],pd.DataFrame({'x':[1]}))
    altered=data.copy();altered.loc[0,'value']+=1
    with pytest.raises(ValueError,match='differs'):verify_resolved(binding,eligible,altered,cohorts,native,[],[],{'acceptance_identity':aid,'artifacts':[{'artifact_id':'fixture','vintage':2024}]},[{'receipt_sha256':'c'*64}],pd.DataFrame({'x':[1]}))
    with pytest.raises(ValueError,match='binding mismatch'):validate_binding(binding,db_sha256='d'*64,inventory_id=iid,inventory_sha256=sha256_file(input_root/'inventory.json'),mapping_sha256=mh,evidence_sha256=eh,acceptance_sha256=ah,acceptance_id=aid)
    assert frame_sha(data,['geo_id','date','canonical_metric_key'])==frame_sha(data.sample(frac=1,random_state=42),['geo_id','date','canonical_metric_key'])
    import regime.local_production as prod
    from regime.local_production import config_identity
    binding_path=tmp_path/'binding.json';binding_path.write_text(json.dumps(binding))
    inv={'acceptance_identity':aid,'artifacts':[{'artifact_id':'fixture','vintage':2024}]};receipts=[{'receipt_sha256':'c'*64}];physical=pd.DataFrame({'x':[1]})
    monkeypatch.setattr(prod,'load_acceptance',lambda *args,**kw:{'acceptance_identity':aid})
    monkeypatch.setattr(prod,'validate_geography',lambda *args:cohorts)
    monkeypatch.setattr(prod,'verify_supplement_inventory',lambda *args:(inv,receipts,[],physical))
    monkeypatch.setattr(prod,'compose_verified_inventory_for_serving',lambda *args,**kw:(eligible,data,None,(native,pd.DataFrame()),dh))
    monkeypatch.setattr(prod,'reconcile_observations',lambda records:([],[]))
    class ReachedScoring(Exception):pass
    def stop(*args,**kw):raise ReachedScoring()
    monkeypatch.setattr(prod,'calculate',stop)
    runargs=dict(db_path=input_root/'db',db_sha256=dh,inventory_path=input_root/'inventory.json',inventory_id=iid,mapping_path=input_root/'mapping',mapping_sha256=mh,evidence_path=input_root/'evidence',evidence_sha256=eh,acceptance_path=input_root/'acceptance',acceptance_sha256=ah,acceptance_id=aid,expected_config_id=config_identity()[0],reporting_month='2026-08',run_id='local_production_fixture',artifact_root=tmp_path/'runs',input_binding_path=binding_path)
    with pytest.raises(ValueError,match='monthly binding identity'):
        prod._execute(**runargs,resolution={'target_month':'2026-08','binding_id':'f'*64})
    with pytest.raises(ReachedScoring):prod.run_offline(**runargs)
    forged={**binding,'canonical_input_sha256':'d'*64};forged['binding_id']=sha256_json({k:v for k,v in forged.items() if k!='binding_id'});binding_path.write_text(json.dumps(forged))
    with pytest.raises(ValueError,match='composition differs'):prod.run_offline(**runargs)


def test_cycle_reuse_and_new_vintage_requires_approved_evidence():
    iid='a'*64;reuse=plan_governed_local_cycle(target_month='2026-08',active_inventory_id=iid,active_vintage=2024)
    assert reuse['action']=='reuse_immutable_inventory' and not reuse['catalog_pointer_advance']
    with pytest.raises(ValueError,match='approval required'):plan_governed_local_cycle(target_month='2026-09',active_inventory_id=iid,active_vintage=2024,proposed_vintage=2025)
    acceptance='b'*64;row={'zip_geo_id':'20019_dc__zip','zcta':'20019','zcta_geo_id':'zcta_20019__2020','geography_vintage':2020,'acs_vintage':2025,'reviewer_disposition':'approved','reviewer':'reviewer','acceptance_identity':acceptance,'boundary_equivalence':'not_established'}
    body={'vintage':2025,'reviewer_disposition':'approved','reviewer':'reviewer','provider_geography_evidence_sha256':'c'*64,'acceptance_identity':acceptance,'mappings':[row]};approval={**body,'approval_id':sha256_json(body)}
    future=plan_governed_local_cycle(target_month='2026-09',active_inventory_id=iid,active_vintage=2024,proposed_vintage=2025,approval=approval)
    assert future['action']=='preflight_new_vintage' and future['zctas']==['20019'] and not future['candidate_acquisition']
    body['mappings']=[{**row,'reviewer_disposition':'candidate'}];approval={**body,'approval_id':sha256_json(body)}
    with pytest.raises(ValueError,match='unapproved'):plan_governed_local_cycle(target_month='2026-09',active_inventory_id=iid,active_vintage=2024,proposed_vintage=2025,approval=approval)


def test_semantic_hash_retains_exact_float_bits():
    a=pd.DataFrame({'geo_id':['g'],'value':[1.0]});b=a.copy();b.loc[0,'value']=1.0000000000000002
    assert frame_sha(a,['geo_id'])!=frame_sha(b,['geo_id'])


def test_adoption_output_collision_fails_before_read(tmp_path):
    from scripts.validate_governed_local_acs5 import validate
    output=tmp_path/'binding.json';output.write_text('existing')
    with pytest.raises(FileExistsError):validate(db='missing',root='missing',mapping='missing',evidence='missing',acceptance='missing',production='missing',output=output)
    assert output.read_text()=='existing'


def test_cycle_cli_requires_binding_and_never_overwrites(tmp_path):
    from scripts.plan_governed_local_acs5_cycle import plan
    from regime.local_acs5_governed import VERSION
    body={'schema_version':VERSION,'inventory_id':'a'*64,'artifact_vintages':[2023,2024]};binding={**body,'binding_id':sha256_json(body)}
    source=tmp_path/'binding.json';source.write_text(json.dumps(binding));out=tmp_path/'cycle.json'
    result=plan(source,out,'2026-08');assert result['action']=='reuse_immutable_inventory' and result['binding_id']==binding['binding_id']
    with pytest.raises(FileExistsError):plan(source,out,'2026-08')
    source.write_text(json.dumps({**binding,'inventory_id':'b'*64}))
    with pytest.raises(ValueError,match='invalid binding'):plan(source,tmp_path/'bad.json','2026-08')


def test_read_only_adoption_reconciles_and_rejects_source_drift(tmp_path,monkeypatch):
    from regime.artifacts import RegimeArtifactStore
    from regime.serving_input import sha256_file
    import scripts.validate_governed_local_acs5 as verify
    eligible=pd.DataFrame({'geo_id':[f'g{i}' for i in range(139)],'geo_name':[str(i) for i in range(139)]})
    review=eligible[['geo_id']].assign(cohort='never_matched')
    review['candidate_vintages']=[[2011, 2020, 2021, 2024] if i == 0 else [] for i in range(len(review))]
    combined=pd.DataFrame({'geo_id':['g0'],'date':[pd.Timestamp('2024-12-31')],'canonical_metric_key':['population'],'value':[0.0],'metric_origin':['census_acs5_pop_total']})
    derived=pd.DataFrame(columns=['geo_id','date','canonical_metric_key','value']);lineage=pd.DataFrame(columns=['geo_id','date','derived_metric_key','component_metric_key'])
    native=pd.DataFrame({'geo_id':['g0'],'date':[pd.Timestamp('2024-12-31')],'canonical_metric_key':['population'],'native_geo_id':['zcta_00000__2020']})
    root=tmp_path/'runs';store=RegimeArtifactStore(root);store.initialize_run('p1',experiment_id='fixture')
    for name,frame in [('eligible_geographies',eligible),('continuity_cohorts',review),('source_metrics',pd.concat([combined,derived.assign(metric_origin='derived')],ignore_index=True)),('acs_mapping_lineage',native),('derived_lineage',lineage)]:store.write_dataframe('p1',name,frame)
    store.update_manifest('p1',status='complete');monkeypatch.setattr(verify,'LP1_MANIFEST',sha256_file(root/'p1'/'manifest.json'))
    monkeypatch.setattr(verify,'accept',lambda **kwargs:{'population_observations':1476,'income_observations':1421})
    binding={'binding_id':'fixture'};monkeypatch.setattr(verify,'assemble',lambda **kwargs:(binding,(eligible,combined,review,native,derived,lineage,[{}]*55)))
    result=verify.validate(db='unused',root='unused',mapping='unused',evidence='unused',acceptance='unused',production=root/'p1',output=tmp_path/'binding.json')
    assert result['exact_composition'] and result['omissions']==55 and json.loads((tmp_path/'binding.json').read_text())==binding
    broken=combined.copy();broken.loc[0,'value']=1.0
    monkeypatch.setattr(verify,'assemble',lambda **kwargs:(binding,(eligible,broken,review,native,derived,lineage,[{}]*55)))
    with pytest.raises(ValueError,match='source_metrics composition mismatch'):
        verify.validate(db='unused',root='unused',mapping='unused',evidence='unused',acceptance='unused',production=root/'p1',output=tmp_path/'bad.json')
    assert not (tmp_path/'bad.json').exists()


def test_vintage_parquet_round_trip_preserves_null_and_empty(tmp_path):
    import numpy as np
    from pandas.testing import assert_frame_equal
    from scripts.validate_governed_local_acs5 import equal
    frame=pd.DataFrame({'geo_id':['populated','empty','null'],
                        'candidate_vintages':[[2011,2012,2024],[],None], 'cohort':['a','b','c']})
    path=tmp_path/'cohorts.parquet';frame.to_parquet(path,index=False);persisted=pd.read_parquet(path)
    assert isinstance(persisted.loc[0,'candidate_vintages'],np.ndarray)
    assert isinstance(persisted.loc[1,'candidate_vintages'],np.ndarray)
    assert persisted.loc[1,'candidate_vintages'].size==0 and persisted.loc[2,'candidate_vintages'] is None
    with pytest.raises(AssertionError):assert_frame_equal(frame,persisted,check_dtype=False,check_exact=True)
    equal(frame,persisted,['geo_id'],'continuity_cohorts')
    # Neither the in-memory inputs nor the persisted file is changed.
    assert isinstance(frame.loc[0,'candidate_vintages'],list)
    assert isinstance(persisted.loc[0,'candidate_vintages'],np.ndarray)


@pytest.mark.parametrize('changed',[[2011,2013,2024],[2011,2024],[2011,2012,2023,2024],[2012,2011,2024],[],None])
def test_vintage_reconciliation_rejects_changed_sequences(tmp_path,changed):
    from scripts.validate_governed_local_acs5 import equal
    original=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[[2011,2012,2024]]})
    path=tmp_path/'cohorts.parquet';original.to_parquet(path,index=False);persisted=pd.read_parquet(path)
    altered=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[changed]})
    with pytest.raises(ValueError,match='continuity_cohorts composition mismatch'):
        equal(altered,persisted,['geo_id'],'continuity_cohorts')


@pytest.mark.parametrize('left,right',[(None,[]),([],None)])
def test_vintage_reconciliation_distinguishes_null_and_empty(left,right):
    from scripts.validate_governed_local_acs5 import equal
    a=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[left]})
    b=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[right]})
    with pytest.raises(ValueError,match='continuity_cohorts composition mismatch'):equal(a,b,['geo_id'],'continuity_cohorts')


def test_reconciliation_preserves_strict_scalar_and_schema_checks():
    import numpy as np
    from scripts.validate_governed_local_acs5 import equal
    a=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[[2024]],'share_2010_land':[1.0]})
    b=a.copy(deep=True);b.loc[0,'share_2010_land']=np.nextafter(1.0,2.0)
    with pytest.raises(ValueError,match='composition mismatch'):equal(a,b,['geo_id'],'continuity_cohorts')
    with pytest.raises(ValueError,match='schema or key mismatch'):equal(a,b.drop(columns='share_2010_land'),['geo_id'],'continuity_cohorts')
    malformed=pd.DataFrame({'geo_id':['g'],'candidate_vintages':[['2024']],'share_2010_land':[1.0]})
    with pytest.raises(ValueError,match='candidate_vintages element'):equal(malformed,a,['geo_id'],'continuity_cohorts')
    # A same-named field on another artifact must not receive vintage validation.
    equal(malformed,malformed.copy(),['geo_id'],'other_artifact')
