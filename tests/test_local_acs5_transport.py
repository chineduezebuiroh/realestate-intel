import copy,json
from pathlib import Path
import pandas as pd
import pytest
from core.source_artifacts.catalog import empty_catalog
from core.source_artifacts.hashing import sha256_json,sha256_file
from core.source_artifacts.storage import LocalArtifactResolver
from core.source_artifacts.validation import validate_artifact
from regime.local_acs5_transport import stage,materialize,register_staged_records
from core.source_artifacts.publication import create_receipt
from sources.census_acs.local_zcta import build_supplement,EVIDENCE_SHA256
from test_local_acs5_experimental import response


def test_offline_stage_and_catalog_resolution_preserve_source_bytes(tmp_path,monkeypatch):
    import regime.local_acs5_transport as t
    inputs=tmp_path/'inputs';inputs.mkdir();root=inputs/'inventory';root.mkdir();(root/'receipts').mkdir()
    mapping=inputs/'mapping.json';mapping.write_text('[]');acceptance=inputs/'acceptance.json'
    approval={'candidate_mappings':[]};aid=sha256_json(approval);acceptance.write_text(json.dumps({**approval,'acceptance_identity':aid}))
    evidence=inputs/'evidence.zip';evidence.write_bytes(b'fixture');mid=sha256_file(mapping)
    from sources.census_acs.local_zcta_batch import make_plan,request_batch
    from scripts.build_local_acs5_supplement import materialize_inventory
    m={'zip_geo_id':'20019_dc__zip','zcta':'20019','zcta_geo_id':'zcta_20019__2010','acs_vintage':2019,'request_state':'11'}
    batch=make_plan([m],mode='single')['batches'][0]
    class Reply:
        status_code=200
        def json(self):return [['NAME','B01003_001E','B19013_001E','zip code tabulation area','state'],['ZCTA 20019','12','34','20019','11']]
    class Client:
        def get(self,*args,**kwargs):return Reply()
    receipt=request_batch(batch,session=Client(),credential='fixture-secret',receipt_dir=root/'receipts')
    inventory=materialize_inventory(root,[receipt],mapping_sha256=mid,acceptance_identity=aid,preflight_id='fixture',plan_id='fixture')
    item=inventory['artifacts'][0];manifest=validate_artifact(root/'acs5-2019')['manifest'];physical=pd.read_parquet(root/'acs5-2019'/'data.parquet')
    body={'schema_version':'local_acs5_serving_binding_v1','serving_db_sha256':'d'*64,'inventory_id':inventory['inventory_id'],'inventory_sha256':sha256_file(root/'inventory.json'),'mapping_sha256':mid,'acceptance_sha256':sha256_file(acceptance),'acceptance_identity':aid,'evidence_sha256':sha256_file(evidence),'artifact_ids':[item['artifact_id']],'artifact_vintages':[2019],'receipt_sha256s':[receipt['receipt_sha256']],'physical_rows':len(physical),'omission_count':0,'omissions_sha256':sha256_json([])}
    binding={**body,'binding_id':sha256_json(body)};bp=inputs/'binding.json';bp.write_text(json.dumps(binding))
    out=tmp_path/'staged';result=stage(root=root,mapping=mapping,acceptance=acceptance,evidence=evidence,binding=bp,output=out);assert not result['catalog_pointer_advance']
    entry=result['artifacts'][0];uri=manifest['artifact_uri'];original=empty_catalog()
    meta={'source_id':'census_acs5','data_sha256':item['data_sha256'],'provider_release_id':manifest['provider_release_id'],'observation_max':manifest['observation_max']}
    pub=create_receipt(logical_artifact_uri=uri,object_id=item['artifact_id'],object_type='source',object_metadata=meta,artifact_content_hash=item['artifact_content_hash'],package_sha256=entry['package_sha256'],member_hashes={},remote_backend='fixture',remote_repository='fixture/repo',release_tag='source-artifact/fixture',release_id=1,asset_id=1,asset_filename=entry['package_filename'],published_at='fixture',verified_at='fixture',publication_state='published_immutable_verified',publisher_git_sha='fixture',contract_versions=['fixture'])
    catalog=register_staged_records(stage_manifest=out/'stage.json',expected_stage_id=result['stage_id'],catalog=original,publication_receipts=[pub])
    assert catalog['accepted']==original['accepted'] and original['immutable_records']==[]
    with pytest.raises(ValueError,match='inventory mismatch'):register_staged_records(stage_manifest=out/'stage.json',expected_stage_id=result['stage_id'],catalog=original,publication_receipts=[])
    before=copy.deepcopy(catalog);resolver=LocalArtifactResolver({uri:out/entry['package_filename']})
    args=dict(stage_manifest=out/'stage.json',expected_stage_id=result['stage_id'],expected_binding_id=binding['binding_id'],catalog=catalog,resolver=resolver,evidence_package=out/'evidence.tar')
    dest=tmp_path/'materialized';r=materialize(**args,output=dest);assert r['materialized_artifacts']==1 and catalog==before and not r['activated']
    assert validate_artifact(dest/'acs5-2019')['artifact_id']==item['artifact_id']
    assert sha256_file(dest/'acs5-2019'/'data.parquet')==item['data_sha256']
    resolved_dir=LocalArtifactResolver({uri:root/'acs5-2019'})
    second=materialize(**{**args,'resolver':resolved_dir},output=tmp_path/'from-resolved-directory')
    assert second['materialized_artifacts']==1 and catalog==before
    forged=copy.deepcopy(catalog);forged['immutable_records'][0]['artifact_content_hash']='f'*64
    with pytest.raises(ValueError,match='catalog artifact identity'):materialize(**{**args,'catalog':forged},output=tmp_path/'conflict')
    assert not (tmp_path/'conflict').exists()
    with pytest.raises(FileExistsError):materialize(**args,output=dest)
    with pytest.raises(ValueError,match='overlaps staged inputs'):materialize(**args,output=out/'nested')
    with pytest.raises(ValueError,match='missing from catalog'):materialize(**{**args,'catalog':empty_catalog()},output=tmp_path/'missing')
    assert not (tmp_path/'missing').exists()
    with pytest.raises(ValueError,match='stage identity'):materialize(**{**args,'expected_binding_id':'f'*64},output=tmp_path/'wrong')
