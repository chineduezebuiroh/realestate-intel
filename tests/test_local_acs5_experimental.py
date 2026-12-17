import hashlib
from pathlib import Path
import pandas as pd
import pytest

from core.source_artifacts.validation import validate_artifact
from sources.census_acs.artifact import request_params
from sources.census_acs.local_zcta import (build_supplement, geography_vintage, native_id,
    reconcile_observations, request_plan, read_reviewed_evidence, EVIDENCE_SHA256)
from scripts.prepare_local_acs5_acceptance import relationship_review


def response(year=2019, state='11', income='34233', population='52232'):
    item={'level':'zcta','census_code':'20019','source_id':'census_acs5','vintage':year,'request_state':state if year<=2019 else ''}
    header=['NAME','B01003_001E','B19013_001E','zip code tabulation area']
    data=['ZCTA5 20019',population,income,'20019']
    if year<=2019: header+=['state'];data += [state]
    return {'vintage':year,'zcta':'20019','request_state':item['request_state'],'params':request_params(item),'summary_level':'860','http_status':200,'payload':[header,data]}


def test_request_is_acs5_only_and_preserves_existing_macro():
    a=response(); assert a['params']['in']=='state:11'
    assert 'in' not in response(2020)['params']
    assert geography_vintage(2020)==2010 and geography_vintage(2021)==2020
    assert native_id('00123',2021)=='zcta_00123__2020'
    with pytest.raises(ValueError): request_params({'level':'zcta','census_code':'20019','source_id':'census_acs1','vintage':2019,'request_state':'11'})
    assert request_params({'level':'county','census_code':'11001'})['in']=='state:11'
    with pytest.raises(ValueError): geography_vintage(2010)


def test_reconcile_duplicates_and_omissions():
    a=response(); b=response(state='24')
    rows, omissions=reconcile_observations([b,a]);assert len(rows)==2 and not omissions
    assert all(r['request_states']=='11|24' for r in rows)
    assert reconcile_observations([a,b])==reconcile_observations([b,a])
    with pytest.raises(ValueError,match='conflicting'):reconcile_observations([a,response(state='24',income='1')])
    bad=response();bad['payload'][1][-1]='24'
    with pytest.raises(ValueError,match='geography'):reconcile_observations([bad])
    bad=response(income='-1')
    with pytest.raises(ValueError):reconcile_observations([bad])
    rows,omissions=reconcile_observations([response(income='-666666666')]);assert len(rows)==1 and len(omissions)==1
    no=response();no.update(http_status=204,payload=None)
    with pytest.raises(ValueError,match='contradictory'):reconcile_observations([no,a])


def test_governed_artifact_native_lineage(tmp_path):
    output=tmp_path/'artifact'; manifest=build_supplement(output,[response()],mapping_sha256='a'*64,evidence_sha256=EVIDENCE_SHA256,retrieved_at='2026-01-01T00:00:00Z',artifact_created_at='2026-01-01T00:00:00Z')
    assert validate_artifact(output)['status']=='passed'
    data=pd.read_parquet(output/'data.parquet');lin=pd.read_parquet(output/'lineage.parquet')
    assert set(data.geo_id)=={'zcta_20019__2010'} and set(lin.geography_vintage)=={2010}
    assert lin.loc[lin.variable.eq('B19013_001E'),'income_dollar_year'].iloc[0]==2019
    assert manifest['identity_context']['mapping_sha256']=='a'*64


def test_boundary_review_does_not_assume_population(tmp_path):
    changes=tmp_path/'change'; counties=tmp_path/'counties'
    changes.write_text('old|new|overlap|oldarea|newarea\n20019|20019|80|100|90\n20019|20020|20|100|70\n')
    counties.write_text('zcta|county\n20019|11001\n20019|24033\n')
    rows=relationship_review(changes,counties,old_col='old',new_col='new',intersection_col='overlap',old_area_col='oldarea',new_area_col='newarea',county_zcta_col='zcta',county_col='county')
    x=next(r for r in rows if r['zcta']=='20019');assert x['cross_state_2020'] and x['share_2010_land']==.8 and len(x['related_2020_zctas'])==2
    assert 'not measure population' in x['caveat']


def test_rejects_unverified_evidence(tmp_path):
    path=tmp_path/'archive';path.write_bytes(b'wrong')
    with pytest.raises(ValueError,match='hash mismatch'):read_reviewed_evidence(path)


def test_local_composition_retains_native_provenance(tmp_path):
    import duckdb
    from regime.local_acs5_input import compose_local_acs5
    db=tmp_path/'input.duckdb'
    with duckdb.connect(str(db)) as con:
        con.execute('create table fact_timeseries(geo_id varchar,date date,source_id varchar,metric_id varchar,value double,property_type_id varchar)')
        rows=[('20019_district_of_columbia_dc__zip','2019-12-31','redfin',metric,value,'all') for metric,value in [('median_sale_price_nsa',200000),('median_sale_price_per_sqft',100),('inventory',10)]]
        con.executemany('insert into fact_timeseries values (?,?,?,?,?,?)',rows)
    before=hashlib.sha256(db.read_bytes()).hexdigest()
    observations=pd.DataFrame(reconcile_observations([response()])[0])
    mapping={'zip_geo_id':'20019_district_of_columbia_dc__zip','zcta':'20019','zcta_geo_id':'zcta_20019__2010','acs_vintage':2019,'geography_vintage':2010,'mapping_version':'local_zip_zcta_same_code_proxy_v1','reviewer_disposition':'approved','reviewer':'reviewer','zip5':'20019','evidence_sha256':EVIDENCE_SHA256}
    eligible,combined,derived,lineage,actual=compose_local_acs5(db,before,observations,[mapping],mapping_sha256='a'*64)
    assert actual==before==hashlib.sha256(db.read_bytes()).hexdigest()
    assert {'population','median_household_income'} <= set(combined.canonical_metric_key)
    assert set(derived.canonical_metric_key)<= {'price_to_income'}
    assert set(lineage[0].native_geo_id)=={'zcta_20019__2010'}
    assert len(eligible)==139
    with pytest.raises(ValueError,match='unapproved'):compose_local_acs5(db,before,observations,[{**mapping,'reviewer_disposition':'pending'}],mapping_sha256='a'*64)


def test_evidence_candidates_preserve_absent_zips_and_scope():
    import csv, io
    from sources.census_acs.local_zcta import evidence_mapping
    with open('config/geo_manifest.generated.csv',newline='') as f:
        geos=[r for r in csv.DictReader(f) if r['level']=='zip' and r['include_redfin']=='1']
    out=io.StringIO(); names=['vintage','geo_id','zip5','zcta_candidate','state_fips','same_code_returned']
    writer=csv.DictWriter(out,fieldnames=names);writer.writeheader()
    for r in geos:
        zip5=r['geo_name'].split(',')[0]
        for year in range(2009,2025):
            writer.writerow({'vintage':year,'geo_id':r['geo_slug'],'zip5':zip5,'zcta_candidate':zip5,'state_fips':'11','same_code_returned':'yes' if zip5=='20019' and year>=2011 else 'no'})
    mappings=evidence_mapping({'proposed_mapping_register.csv':out.getvalue().encode()},Path('config/geo_manifest.generated.csv'))
    assert len(mappings)==14 and {r['zip5'] for r in mappings}=={'20019'}
    assert len(request_plan(mappings))==14 and geography_vintage(2020)==2010


def test_discontinued_zcta_not_carried_across_2021(tmp_path):
    import duckdb
    from regime.local_acs5_input import compose_local_acs5
    db=tmp_path/'input.duckdb'
    with duckdb.connect(str(db)) as con:
        con.execute('create table fact_timeseries(geo_id varchar,date date,source_id varchar,metric_id varchar,value double,property_type_id varchar)')
        rows=[]
        for d in ('2020-12-31','2021-01-31'):
            rows.extend([('20019_district_of_columbia_dc__zip',d,'redfin',metric,value,'all') for metric,value in [('median_sale_price_nsa',200000),('median_sale_price_per_sqft',100),('inventory',10)]])
        con.executemany('insert into fact_timeseries values (?,?,?,?,?,?)',rows)
    before=hashlib.sha256(db.read_bytes()).hexdigest()
    observations=pd.DataFrame(reconcile_observations([response(2020)])[0])
    mapping={'zip_geo_id':'20019_district_of_columbia_dc__zip','zcta':'20019','zcta_geo_id':'zcta_20019__2010','acs_vintage':2020,'geography_vintage':2010,'mapping_version':'local_zip_zcta_same_code_proxy_v1','reviewer_disposition':'approved','reviewer':'reviewer','zip5':'20019','evidence_sha256':EVIDENCE_SHA256}
    _,combined,derived,_,_=compose_local_acs5(db,before,observations,[mapping],mapping_sha256='a'*64)
    assert {'population','median_household_income'}<=set(combined.canonical_metric_key)
    assert not (pd.to_datetime(derived.date).dt.year >= 2021).any()
