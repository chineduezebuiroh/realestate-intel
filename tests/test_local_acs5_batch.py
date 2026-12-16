import json
from pathlib import Path
import pytest
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.local_zcta import native_id
from sources.census_acs.local_zcta_batch import make_plan,mapping_review,request_batch,receipt_observations,validate_batch_response,load_acceptance


def mapping(code,year,state='11'):
    return {'zip_geo_id':f'zip_{code}','zcta':code,'zcta_geo_id':native_id(code,year),'acs_vintage':year,'request_state':state if year<2020 else ''}

def test_plan_batches_by_vintage_state_and_chunk():
    rows=[mapping('20001',2019),mapping('20002',2019),mapping('20744',2019,'24'),mapping('20001',2024),mapping('20002',2024)]
    multi=make_plan(rows,mode='multi',chunk_size=100)
    assert multi['request_count']==3 and multi['group_count']==3 and multi['maximum_metric_cells']==10
    assert make_plan(list(reversed(rows)),mode='multi')['plan_id']==multi['plan_id']
    assert make_plan(rows,mode='single')['request_count']==5
    assert make_plan(rows,mode='multi',chunk_size=1)['request_count']==5

def test_90_percent_screen_separate_from_acquisition():
    geos=[{'geo_slug':f'zip_{z}','geo_name':z+', DC'} for z in ('20001','20002','20003','20004','20005')]
    rows=[mapping('20001',2020),mapping('20001',2021),mapping('20002',2020),mapping('20002',2021),mapping('20003',2021),mapping('20004',2020)]
    rel=[{'zcta':'20001','share_2010_land':.9,'share_2020_land':.9,'cross_state_2020':False}, {'zcta':'20002','share_2010_land':.89,'share_2020_land':.99,'cross_state_2020':False}]
    result=mapping_review({'candidate_mappings':rows,'relationship_review':rel},geos)
    assert [r['cohort'] for r in result]==['continuous_geography_screen_pass','boundary_discontinuity','new_2020_basis','discontinued_after_2010_basis','never_matched']
    assert sum(x['acquisition_eligible_pairs'] for x in result)==6 and all(x['reviewer_disposition']=='not_approved' for x in result)

def test_strict_batch_and_resume_with_explicit_missing(tmp_path):
    batch=make_plan([mapping('20001',2024),mapping('20002',2024)],mode='multi')['batches'][0]
    payload=[['NAME','B01003_001E','B19013_001E','zip code tabulation area'],['ZCTA','12','34','20001']]
    class Reply:
        status_code=200
        def json(self):return payload
    class Session:
        def __init__(self):self.calls=0
        def get(self,*args,**kwargs):self.calls+=1;return Reply()
    session=Session();first=request_batch(batch,session=session,credential='secret-value',receipt_dir=tmp_path)
    assert first['missing']==['20002'] and first['missing_reason']=='not_returned_in_200_response'
    assert request_batch(batch,session=session,credential='secret-value',receipt_dir=tmp_path)==first and session.calls==1
    records=receipt_observations([first]);assert len(records)==2 and records[1]['missing_reason']=='not_returned_in_200_response'
    assert 'secret-value' not in (tmp_path/(batch['batch_id']+'.json')).read_text()
    with pytest.raises(ValueError,match='duplicate'):validate_batch_response(batch,200,payload+[payload[1]])
    bad=[payload[0],['ZCTA','12','34','99999']]
    with pytest.raises(ValueError,match='unexpected'):validate_batch_response(batch,200,bad)

def test_network_failure_can_resume(tmp_path):
    batch=make_plan([mapping('20001',2019)],mode='single')['batches'][0]
    class Failed:
        def get(self,*a,**kw):raise RuntimeError('private secret-value')
    with pytest.raises(ValueError) as exc:request_batch(batch,session=Failed(),credential='secret-value',receipt_dir=tmp_path)
    assert 'secret-value' not in str(exc.value) and not list(tmp_path.iterdir())

def test_acceptance_requires_exact_hash(tmp_path):
    path=tmp_path/'acceptance.json';obj={'candidate_mappings':[]};obj['acceptance_identity']=sha256_json(obj);path.write_text(json.dumps(obj))
    with pytest.raises(ValueError,match='SHA256'):load_acceptance(path)


def test_theoretical_groups_cover_all_vintages_and_states():
    rows=[]
    for y in range(2011,2025):
        rows.append(mapping('20001',y,'11'))
        if y<=2019: rows.append(mapping('20744',y,'24'))
    plan=make_plan(rows,mode='multi')
    assert plan['group_count']==23 and plan['request_count']==23
    assert sum(len(x['zctas']) for x in plan['batches'])==23


def test_conflicting_state_batches_fail_closed(tmp_path):
    from sources.census_acs.local_zcta_batch import receipt_observations
    rows=[mapping('20001',2019,'11'),{**mapping('20001',2019,'24'),'zip_geo_id':'other'}]
    batches=make_plan(rows,mode='single')['batches']
    class Reply:
        status_code=200
        def __init__(self,state):self.state=state
        def json(self):return [['NAME','B01003_001E','B19013_001E','zip code tabulation area','state'],['ZCTA','12','34' if self.state=='11' else '35','20001',self.state]]
    class Client:
        def get(self,url,*,params,timeout):return Reply(params['in'][-2:])
    receipts=[request_batch(b,session=Client(),credential='secret-value',receipt_dir=tmp_path) for b in batches]
    with pytest.raises(ValueError,match='conflicting'):receipt_observations(receipts)
