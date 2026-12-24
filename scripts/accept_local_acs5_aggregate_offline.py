"""Offline fixture-catalog acceptance of an already verified Local source stage.

All catalog updates and activation are in memory. No provider, network,
publication, production catalog or scoring operation occurs.
"""
from __future__ import annotations
import argparse,json,tempfile
from pathlib import Path
from core.source_artifacts.catalog import empty_catalog
from core.source_artifacts.fixture_remote import CatalogPackageResolver,OfflineArtifactPublisher
from core.source_artifacts.hashing import sha256_file
from core.source_artifacts.object_package import publish_object
from core.source_artifacts.package import extract_publication_package
from core.source_artifacts.validation import validate_artifact
from core.source_artifacts.local_acs5_supplement import activate_verified
from regime.local_acs5_transport import register_staged_records,build_annual_aggregate,materialize_annual_aggregate


def build_fixture(*,stage_dir,expected_stage_id,output):
    stage_dir,output=Path(stage_dir),Path(output)
    if output.exists():raise FileExistsError(output)
    if output.resolve().is_relative_to(stage_dir.resolve()):raise ValueError('output overlaps source stage')
    stage=json.loads((stage_dir/'stage.json').read_text())
    output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
    receipts=[];packages={}
    with tempfile.TemporaryDirectory() as td:
        for number,item in enumerate(stage['artifacts'],1):
            package=stage_dir/item['package_filename']
            artifact=extract_publication_package(package,Path(td)/str(number),expected_sha256=item['package_sha256'])
            manifest=validate_artifact(artifact,expected_source_id='census_acs5')['manifest']
            metadata={'source_id':'census_acs5','data_sha256':item['data_sha256'],'provider_release_id':manifest['provider_release_id'],'observation_max':manifest['observation_max']}
            _, r, _ = publish_object(
                publisher=OfflineArtifactPublisher(), catalog=empty_catalog(), package=package,
                logical_uri=manifest['artifact_uri'], object_id=item['artifact_id'], object_type='source',
                object_metadata=metadata, artifact_content_hash=item['artifact_content_hash'],
                member_hashes={}, remote_repository='fixture/local', release_tag='source-artifact/local-fixture',
                release_id=number, asset_id=number, asset_filename=item['package_filename'],
                published_at='offline', publisher_git_sha='offline', contract_versions=['offline'])
            receipts.append(r);packages[number]=package
    original=empty_catalog();catalog=register_staged_records(stage_manifest=stage_dir/'stage.json',expected_stage_id=expected_stage_id,catalog=original,publication_receipts=receipts)
    rmap={r['receipt_id']:r for r in receipts};resolver=CatalogPackageResolver(catalog,packages,rmap,output/'source-cache')
    built=build_annual_aggregate(stage_manifest=stage_dir/'stage.json',expected_stage_id=expected_stage_id,catalog=catalog,resolver=resolver,evidence_package=stage_dir/'evidence.tar',output=output/'aggregate.tar')
    aggregate=built['aggregate'];oid=aggregate['aggregate_id'];asset_id=len(packages)+1
    uri='artifact://local_acs5_supplement/'+oid;metadata={'inventory_id':aggregate['inventory_id'],'member_hashes':built['member_hashes']}
    updated,receipt,_=publish_object(publisher=OfflineArtifactPublisher(),catalog=catalog,package=output/'aggregate.tar',logical_uri=uri,object_id=oid,object_type='local_acs5_supplement',artifact_content_hash=built['artifact_content_hash'],object_metadata=metadata,member_hashes=built['member_hashes'],remote_repository='fixture/local',release_tag='local-acs5-supplement/offline',release_id=asset_id,asset_id=asset_id,asset_filename='aggregate.tar',publisher_git_sha='offline',published_at='offline',contract_versions=['offline'])
    packages[asset_id]=output/'aggregate.tar';rmap[receipt['receipt_id']]=receipt
    resolver=CatalogPackageResolver(updated,packages,rmap,output/'catalog-cache')
    extracted=resolver.resolve(uri);active=activate_verified(updated,aggregate,expected_old=None,resolver=resolver)
    result=materialize_annual_aggregate(aggregate=aggregate,evidence_package=extracted/'evidence.tar',catalog=active,resolver=resolver,output=output/'materialized')
    report={'schema_version':'local_acs5_aggregate_offline_acceptance_v1','status':'passed','aggregate_id':oid,'aggregate_package_sha256':sha256_file(output/'aggregate.tar'),'inventory_id':aggregate['inventory_id'],'source_count':len(aggregate['artifacts']),'physical_rows':result['physical_rows'],'receipt_count':result['receipts'],'registration_and_activation':'in_memory_fixture_only','network_used':False,'scoring_performed':False}
    (output/'acceptance.json').write_text(json.dumps(report,sort_keys=True,indent=2)+'\n')
    return report, active, packages, rmap


def accept(*, stage_dir, expected_stage_id, output):
    return build_fixture(stage_dir=stage_dir, expected_stage_id=expected_stage_id, output=output)[0]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage-dir',type=Path,required=True);parser.add_argument('--expected-stage-id',required=True);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();print(json.dumps(accept(stage_dir=args.stage_dir,expected_stage_id=args.expected_stage_id,output=args.output),sort_keys=True,indent=2))

if __name__=='__main__':main()
