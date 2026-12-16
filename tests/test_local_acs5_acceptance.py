import hashlib,json
from pathlib import Path
import duckdb
import pandas as pd
import pytest
from regime.local_acs5_input import (_verify_experimental_artifact, compose_verified_inventory,
                                     safe_local_percent_change, verify_supplement_inventory)
from scripts.build_local_acs5_supplement import materialize_inventory
from sources.census_acs.local_zcta import EVIDENCE_SHA256, build_supplement, native_id
from sources.census_acs.local_zcta_batch import make_plan,request_batch


def mapping(year):
    return {'zip_geo_id':'20019_district_of_columbia_dc__zip','zip5':'20019','zcta':'20019','zcta_geo_id':native_id('20019',year),
        'acs_vintage':year,'geography_vintage':2010 if year<=2020 else 2020,'request_state':'11' if year<2020 else '',
        'mapping_version':'local_zip_zcta_same_code_proxy_v1','reviewer_disposition':'approved','reviewer':'test','evidence_sha256':EVIDENCE_SHA256}

class Session:
    def get(self,url,*,params,timeout):
        class Reply:
            status_code=200
            def json(self):return [['NAME','B01003_001E','B19013_001E','zip code tabulation area'],['ZCTA','0','100','20019']]
        return Reply()


def fixture_inventory(tmp_path):
    root=tmp_path/'supplement';root.mkdir();maps=[mapping(2020),mapping(2021)]
    mapping_path=tmp_path/'mapping.json';mapping_path.write_text(json.dumps(maps));mapping_hash=hashlib.sha256(mapping_path.read_bytes()).hexdigest()
    plan=make_plan(maps,mode='single');session=Session()
    receipts=[request_batch(b,session=session,credential='not-a-real-key',receipt_dir=root/'receipts') for b in plan['batches']]
    inv=materialize_inventory(root,receipts,mapping_sha256=mapping_hash,acceptance_identity='test',preflight_id='test',plan_id=plan['plan_id'])
    return root,mapping_path,mapping_hash,maps,receipts,plan,inv


def test_writer_to_verifier_revision_and_hash(tmp_path):
    root,_,mapping_hash,_,_,_,inv=fixture_inventory(tmp_path);item=inv['artifacts'][0];path=root/f"acs5-{item['vintage']}"
    manifest=_verify_experimental_artifact(path,item['artifact_id'],mapping_hash)
    assert 'revision' not in manifest
    p=path/'manifest.json';original=p.read_text()
    for invalid in (item['artifact_id'].replace('__r1__','__r0__'),item['artifact_id'].replace('__r1__','__r2__')):
        obj=json.loads(original);obj['artifact_id']=invalid;p.write_text(json.dumps(obj))
        with pytest.raises(ValueError,match='revision|identity'):_verify_experimental_artifact(path,invalid,mapping_hash)
    obj=json.loads(original);obj['revision']=2;p.write_text(json.dumps(obj))
    with pytest.raises(ValueError,match='revision'):_verify_experimental_artifact(path,item['artifact_id'],mapping_hash)
    obj=json.loads(original);obj['artifact_content_hash']='0'*64;p.write_text(json.dumps(obj))
    with pytest.raises(ValueError,match='content identity'):_verify_experimental_artifact(path,item['artifact_id'],mapping_hash)
    p.write_text(original)


def test_multivintage_resume_and_composition(tmp_path,monkeypatch):
    root,mapping_path,mapping_hash,maps,receipts,plan,inv=fixture_inventory(tmp_path)
    before={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}
    repeated=materialize_inventory(root,receipts,mapping_sha256=mapping_hash,acceptance_identity='test',preflight_id='test',plan_id=plan['plan_id'])
    assert repeated==inv and before=={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}
    inventory,_,_,data=verify_supplement_inventory(root/'inventory.json',inv['inventory_id'],mapping_hash)
    assert len(data)==4 and set(data.loc[data.metric_id.eq('census_acs5_pop_total'),'value'])=={0.0}
    db=tmp_path/'r3.duckdb'
    with duckdb.connect(str(db)) as con:
        con.execute('create table fact_timeseries(geo_id varchar,date date,source_id varchar,metric_id varchar,value double,property_type_id varchar)')
        for d in ('2020-12-31','2021-01-31','2021-12-31'):
            for metric,value in [('median_sale_price_nsa',200000),('median_sale_price_per_sqft',100),('inventory',10)]:
                con.execute('insert into fact_timeseries values (?,?,?,?,?,?)',['20019_district_of_columbia_dc__zip',d,'redfin',metric,value,'all'])
    dbhash=hashlib.sha256(db.read_bytes()).hexdigest()
    monkeypatch.setattr('regime.local_acs5_input._verified_mapping',lambda *args:maps)
    eligible,combined,derived,lineages,got=compose_verified_inventory(db,dbhash,root/'inventory.json',inv['inventory_id'],mapping_path,mapping_hash)
    assert len(eligible)==139 and got==dbhash==hashlib.sha256(db.read_bytes()).hexdigest()
    assert len(combined[combined.canonical_metric_key.eq('population')])==2
    assert set(combined[combined.canonical_metric_key.eq('population')].value)=={0}
    assert not derived.date.eq(pd.Timestamp('2021-01-31')).any()
    assert pd.isna(safe_local_percent_change(pd.Series([0,10])).iloc[1])
    assert before=={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}


def test_invalid_zero_income_is_not_infinite_ratio(tmp_path):
    from regime.local_acs5_input import compose_local_acs5
    db=tmp_path/'r3.duckdb'
    with duckdb.connect(str(db)) as con:
        con.execute('create table fact_timeseries(geo_id varchar,date date,source_id varchar,metric_id varchar,value double,property_type_id varchar)')
        for metric,value in [('median_sale_price_nsa',200000),('median_sale_price_per_sqft',100),('inventory',10)]:
            con.execute('insert into fact_timeseries values (?,?,?,?,?,?)',['20019_district_of_columbia_dc__zip','2021-12-31','redfin',metric,value,'all'])
    facts=pd.DataFrame([{'geo_id':native_id('20019',2021),'metric_id':'census_acs5_median_household_income','date':'2021-12-31','value':0,'source_id':'census_acs5','property_type_id':'all'}])
    _,combined,derived,_,_=compose_local_acs5(db,hashlib.sha256(db.read_bytes()).hexdigest(),facts,[mapping(2021)],mapping_sha256='a'*64)
    assert combined.loc[combined.canonical_metric_key.eq('median_household_income'),'value'].iloc[0]==0
    assert derived.empty
