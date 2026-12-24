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


    from regime.local_acs5_transport import build_annual_aggregate,materialize_annual_aggregate
    from core.source_artifacts.catalog import add_record
    from core.source_artifacts.local_acs5_supplement import activate_verified
    from core.source_artifacts.object_package import validate_object_package
    from core.source_artifacts.publication import PublicationError
    from scripts.accept_local_acs5_aggregate_offline import accept as offline_accept
    offline=offline_accept(stage_dir=out,expected_stage_id=result['stage_id'],output=tmp_path/'offline-accept')
    assert offline['status']=='passed' and offline['source_count']==1 and not offline['network_used']
    annual=build_annual_aggregate(stage_manifest=out/'stage.json',expected_stage_id=result['stage_id'],catalog=catalog,resolver=resolver,evidence_package=out/'evidence.tar',output=tmp_path/'annual.tar')
    agg=annual['aggregate'];aid=agg['aggregate_id'];assert 'serving_db_sha256' not in agg and 'binding_id' not in agg
    assert 'binding.json' not in agg['evidence_member_hashes']
    meta={'member_hashes':annual['member_hashes'],'inventory_id':agg['inventory_id']}
    pub2=create_receipt(logical_artifact_uri='artifact://local_acs5_supplement/'+aid,object_id=aid,object_type='local_acs5_supplement',object_metadata=meta,artifact_content_hash=annual['artifact_content_hash'],package_sha256=annual['package_sha256'],member_hashes=annual['member_hashes'],remote_backend='fixture',remote_repository='fixture/repo',release_tag='local-acs5-supplement/fixture',release_id=2,asset_id=2,asset_filename='annual.tar',published_at='fixture',verified_at='fixture',publication_state='published_immutable_verified',publisher_git_sha='fixture',contract_versions=['fixture'])
    record={'object_type':'local_acs5_supplement','object_id':aid,'logical_artifact_uri':pub2['logical_artifact_uri'],'remote_repository':pub2['remote_repository'],'release_tag':pub2['release_tag'],'release_id':2,'asset_id':2,'asset_filename':'annual.tar','package_sha256':pub2['package_sha256'],'artifact_content_hash':pub2['artifact_content_hash'],'publication_receipt_id':pub2['receipt_id'],'publication_state':pub2['publication_state'],'metadata':meta}
    catalog2=add_record(catalog,record,pub2);assert catalog2['accepted']==catalog['accepted']
    extracted=validate_object_package(tmp_path/'annual.tar',tmp_path/'annual-extracted',object_type='local_acs5_supplement',expected={'member_hashes':annual['member_hashes'],'object_id':aid,'artifact_content_hash':annual['artifact_content_hash']})
    evidence2=extracted/'evidence.tar'
    r=materialize_annual_aggregate(aggregate=agg,evidence_package=evidence2,catalog=catalog2,resolver=resolver,output=tmp_path/'annual-materialized')
    assert r['verified'] and r['physical_rows']==len(physical)
    aggregate_resolver=LocalArtifactResolver({uri:out/entry['package_filename'],pub2['logical_artifact_uri']:extracted})
    active=activate_verified(catalog2,agg,expected_old=None,resolver=aggregate_resolver)
    assert active['accepted']['local_acs5_supplement']==aid and catalog2['accepted']==catalog['accepted']

    from core.source_artifacts.serving_market import create_serving_manifest
    from regime.local_acs5_cycle import resolve_cycle
    from core.source_artifacts.catalog import activate_object, record_key, validate_catalog
    import regime.local_acs5_cycle as cycle
    import regime.local_production as production
    import regime.local_acs5_governed as governed
    from jobs.monthly_refresh import local

    monkeypatch.setattr(local, 'INITIAL_ID', aid)
    monkeypatch.setattr(local, 'INITIAL_SHA', annual['package_sha256'])
    from test_local_lb1 import synthetic
    data, cohorts = synthetic()
    eligible = pd.DataFrame({'geo_id':cohorts.geo_id,'geo_name':cohorts.geo_id})
    native = pd.DataFrame({'geo_id':[cohorts.iloc[0].geo_id],'date':[pd.Timestamp('2024-12-31')],
                           'canonical_metric_key':['population']})

    def compose(db, *args, **kwargs):
        return eligible, data.copy(), None, (native.copy(), pd.DataFrame()), sha256_file(db)

    for module in (production, governed):
        monkeypatch.setattr(module, 'validate_geography', lambda *args: cohorts)
        monkeypatch.setattr(module, 'compose_verified_inventory_for_serving', compose)
    check_initial_transport(tmp_path, monkeypatch, out, result['stage_id'], aid, annual['package_sha256'])
    snapshots = []
    for month in ('2026-08','2026-09'):
        cycle_id = f'monthly_cycle__{month}__7cab1c5df177a1e4'
        serving = tmp_path/month
        serving.mkdir()
        db = serving/'market_serving.duckdb'
        db.write_bytes(month.encode())
        sm = create_serving_manifest(serving/'serving-market.json', database_path=db,
            canonical_market_artifact_id='market', canonical_database_sha256='c'*64,
            validation={'status':'passed','row_count':1,'reporting_month':month,'cycle_id':cycle_id},
            built_at='fixture', builder_git_sha='fixture')
        sid = sm['serving_artifact_id']
        both = copy.deepcopy(active)
        for number, (kind, oid, metadata) in enumerate([
            ('source_set','set',{'cycle_id':cycle_id}),
            ('canonical_market','market',{'source_set_id':'set'}),
            ('serving_market',sid,{'canonical_market_artifact_id':'market'})], 3):
            both['immutable_records'].append({**record, 'object_type':kind, 'object_id':oid,
                'asset_id':number, 'release_id':number, 'metadata':metadata,
                'logical_artifact_uri':'artifact://'+kind+'/'+oid, 'artifact_content_hash':sha256_json(sm)})
            both['immutable_records'].sort(key=record_key)
            both = activate_object(both, kind, oid)
        validate_catalog(both)
        assert both['accepted'][local.KIND] == aid
        unbound = copy.deepcopy(both)
        del unbound['accepted'][local.KIND]
        assert activate_verified(unbound, agg, expected_old=None, resolver=aggregate_resolver) == both
        all_resolver = LocalArtifactResolver({uri:out/entry['package_filename'],
            pub2['logical_artifact_uri']:extracted,'artifact://serving_market/'+sid:serving})
        run = local.monthly(catalog=both,resolver=all_resolver,cycle=cycle_id,
                                       serving_id=sid,workspace=tmp_path/('run-'+month))
        assert run['status'] == 'complete' and run['metadata']['input_mode'] == 'catalog'
        resolution = run['metadata']['cycle_resolution']
        assert run['metadata']['input_binding_id'] == resolution['binding_id']
        snapshots.append(resolution)
        with pytest.raises(ValueError,match='reporting month'):
            resolve_cycle(catalog=both,resolver=all_resolver,target_month='2026-07',output=tmp_path/'wrong')
        with pytest.raises(ValueError,match='canonical cycle'):
            local.monthly(catalog=both,resolver=all_resolver,cycle=cycle_id+'wrong',
                          serving_id=sid,workspace=tmp_path/'wrong')
        with pytest.raises(ValueError,match='serving identity'):
            local.monthly(catalog=both,resolver=all_resolver,cycle=cycle_id,
                          serving_id='wrong',workspace=tmp_path/'wrong')
    one, two = snapshots
    assert one['aggregate_id'] == two['aggregate_id'] == aid
    assert one['binding_id'] != two['binding_id']
    assert one['serving_artifact_id'] != two['serving_artifact_id']
    with pytest.raises(ValueError,match='accepted Local'):resolve_cycle(catalog=catalog2,resolver=all_resolver,target_month='2026-08',output=tmp_path/'unaccepted')

    with pytest.raises(PublicationError,match='stale'):activate_verified(active,agg,expected_old=None,resolver=aggregate_resolver)
    corrupted=tmp_path/'bad-evidence.tar';corrupted.write_bytes(evidence2.read_bytes()+b'x')
    with pytest.raises(ValueError,match='hash mismatch'):materialize_annual_aggregate(aggregate=agg,evidence_package=corrupted,catalog=catalog2,resolver=resolver,output=tmp_path/'bad')


def test_annual_catalog_schema_and_activation_are_additive():
    from core.source_artifacts.catalog import validate_catalog
    from core.source_artifacts.local_acs5_supplement import validate_aggregate, activate_verified
    from core.source_artifacts.publication import PublicationError
    old=empty_catalog();validate_catalog(old)
    old_without_source_set=copy.deepcopy(old);del old_without_source_set['accepted']['source_set'];validate_catalog(old_without_source_set)
    d='a'*64
    body={'schema_version':'local_acs5_supplement_v1','inventory_id':d,'inventory_sha256':d,'mapping_sha256':d,
          'acceptance_identity':d,'acceptance_sha256':d,'evidence_sha256':d,'evidence_package_sha256':d,
          'evidence_member_hashes':{n:d for n in ('inventory.json','mapping.json','acceptance.json','evidence.zip')},
          'artifacts':[{'vintage':2019,'artifact_id':'artifact','artifact_content_hash':d,'data_sha256':d,'package_sha256':d}]}
    aggregate={**body,'aggregate_id':'local_acs5_supplement__'+sha256_json(body)}
    validate_aggregate(aggregate)
    broken=copy.deepcopy(aggregate);broken['inventory_id']='b'*64
    with pytest.raises(PublicationError,match='identity mismatch'):validate_aggregate(broken)
    with pytest.raises(PublicationError,match='missing from catalog'):activate_verified(old,aggregate,expected_old=None,resolver=None)
    assert old['accepted']==empty_catalog()['accepted']


def test_no_implicit_hosted_authorization(tmp_path):
    from types import SimpleNamespace
    from scripts.local_acs5_initial import handoff
    from jobs.monthly_refresh.local import run
    api = SimpleNamespace(repository="fixture/repo")
    cas = SimpleNamespace(api=api, branch="main")
    with pytest.raises(ValueError, match="authorization"):
        handoff(cas, "publish", "", tmp_path, tmp_path, "stage")
    with pytest.raises(ValueError, match="absent"):
        handoff(cas, "activate", "", tmp_path)
    with pytest.raises(ValueError, match="authorization"):
        run(api=api, branch="main", cycle="cycle", serving_id="id", workspace=tmp_path, authorization="")


class MemoryGitHub:
    repository = 'fixture/repo'

    def __init__(self):
        self.catalog = empty_catalog()
        self.releases = {}
        self.assets = {}
        self.version = 1

    def request(self, method, url, *, payload=None, **kwargs):
        import base64
        from urllib.parse import unquote
        if url.startswith('/contents/'):
            oid = f'{self.version:040x}'
            if method == 'PUT':
                assert payload['sha'] == oid
                self.catalog = json.loads(base64.b64decode(payload['content']))
                self.version += 1
                return {}, {}
            return {'sha':oid, 'content':base64.b64encode(json.dumps(self.catalog).encode()).decode()}, {}
        if url.startswith('/releases/tags/'):
            tag = unquote(url.split('/tags/')[1])
            return next((r for r in self.releases.values() if r['tag_name'] == tag), None), {}
        if url == '/releases' and method == 'POST':
            number = len(self.releases)+1
            self.releases[number] = dict(payload, id=number, assets=[], upload_url=f'upload/{number}')
            return self.releases[number], {}
        if url.startswith('upload/'):
            path, name = url.split('?name=')
            number = int(path.split('/')[1])
            asset = {'id':number, 'name':unquote(name), 'state':'uploaded'}
            self.assets[number] = payload
            self.releases[number]['assets'].append(asset)
            return asset, {}
        assert url.startswith('/releases/')
        release = self.releases[int(url.split('/')[-1])]
        if method == 'PATCH':
            release.update(payload)
        return copy.deepcopy(release), {}

    def download_asset(self, asset_id, destination):
        destination.write_bytes(self.assets[asset_id])


def check_initial_transport(root, monkeypatch, stage, stage_id, oid, digest):
    from scripts import local_acs5_initial as initial
    from core.source_artifacts.github_release import GitHubCatalogCAS
    from core.source_artifacts.publication import PublicationError
    monkeypatch.setattr(initial, 'INITIAL_ID', oid)
    monkeypatch.setattr(initial, 'INITIAL_SHA', digest)
    api = MemoryGitHub()
    cas = GitHubCatalogCAS(api, 'config/artifact_catalog.json', 'main')
    target = f'fixture/repo/main/{oid}/{digest}'
    initial.handoff(cas, 'publish', f'PUBLISH/{target}/{stage_id}', root/'publish', stage, stage_id)
    assert api.catalog['accepted'] == empty_catalog()['accepted']
    assert len(api.releases) == 2
    auth = f'ACTIVATE/{target}/absent'
    original = api.assets[2]
    api.assets[2] = original + b'corrupt'
    with pytest.raises(PublicationError, match='package hash'):
        initial.handoff(cas, 'activate', auth, root/'corrupt', expected_old='absent')
    assert api.catalog['accepted'] == empty_catalog()['accepted']
    api.assets[2] = original
    initial.handoff(cas, 'activate', auth, root/'activate', expected_old='absent')
    assert api.catalog['accepted'][initial.KIND] == oid
    with pytest.raises(ValueError, match='stale'):
        initial.handoff(cas, 'activate', auth, root/'stale', expected_old='absent')
