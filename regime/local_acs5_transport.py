"""Offline immutable source-package staging and catalog-backed materialization.

No catalog mutation, source activation, provider request or publication occurs.
"""
from __future__ import annotations
import json,tarfile,tempfile,shutil
from pathlib import Path,PurePosixPath
from core.source_artifacts.catalog import validate_catalog,add_record
from core.source_artifacts.publication import validate_receipt
from core.source_artifacts.hashing import sha256_file,sha256_json
from core.source_artifacts.object_package import build_object_package
from core.source_artifacts.package import build_publication_package,extract_publication_package
from core.source_artifacts.validation import validate_artifact
from regime.local_acs5_input import verify_supplement_inventory
from sources.census_acs.local_zcta_batch import load_acceptance
from sources.census_acs.local_zcta import reconcile_observations

VERSION='local_acs5_source_transport_stage_v1'


def stage(*,root,mapping,acceptance,evidence,binding,output):
    root,mapping,acceptance,evidence,binding,output=map(Path,(root,mapping,acceptance,evidence,binding,output))
    if output.exists():raise FileExistsError(output)
    if any(output.resolve().is_relative_to(p.resolve()) for p in (root,mapping.parent,acceptance.parent,evidence.parent)):raise ValueError('staging overlaps frozen input')
    b=json.loads(binding.read_text());bid=b.get('binding_id')
    if b.get('schema_version')!='local_acs5_serving_binding_v1' or bid!=sha256_json({k:v for k,v in b.items() if k!='binding_id'}):raise ValueError('invalid input binding')
    if any(sha256_file(p)!=b[key] for p,key in [(root/'inventory.json','inventory_sha256'),(mapping,'mapping_sha256'),(acceptance,'acceptance_sha256'),(evidence,'evidence_sha256')]):raise ValueError('bound evidence hash mismatch')
    load_acceptance(acceptance,expected_sha256=b['acceptance_sha256'],expected_id=b['acceptance_identity'])
    inv,receipts,records,physical=verify_supplement_inventory(root/'inventory.json',b['inventory_id'],b['mapping_sha256'])
    _,omissions=reconcile_observations(records)
    if inv.get('acceptance_identity')!=b['acceptance_identity'] or sorted(x['artifact_id'] for x in inv['artifacts'])!=b['artifact_ids'] or sorted(x['vintage'] for x in inv['artifacts'])!=b['artifact_vintages'] or sorted(r['receipt_sha256'] for r in receipts)!=b['receipt_sha256s'] or len(physical)!=b['physical_rows'] or len(omissions)!=b['omission_count'] or sha256_json(omissions)!=b['omissions_sha256']:raise ValueError('bound physical inventory mismatch')
    files=sorted({p for p in root.rglob('*') if p.is_file()}|{mapping,acceptance,evidence,binding})
    if any(p.is_symlink() for p in files):raise ValueError('symlink in frozen evidence')
    before={str(p):sha256_file(p) for p in files}
    if len({r['batch']['batch_id'] for r in receipts})!=len(receipts):raise ValueError('duplicate receipt batch identity')
    output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
    packages=[]
    for item in sorted(inv['artifacts'],key=lambda x:x['vintage']):
        name=f"acs5-{item['vintage']}.tar";meta=build_publication_package(root/f"acs5-{item['vintage']}",output/name)
        packages.append({'vintage':item['vintage'],'artifact_id':item['artifact_id'],'artifact_content_hash':item['artifact_content_hash'],'data_sha256':item['data_sha256'],'package_filename':name,'package_sha256':meta['package_sha256']})
    evidence_files={'inventory.json':root/'inventory.json','mapping.json':mapping,'acceptance.json':acceptance,'evidence.zip':evidence,'binding.json':binding}
    for r in receipts:
        key=r['batch']['batch_id'];evidence_files[f'receipt__{key}.json']=root/'receipts'/(key+'.json')
    packaged=build_object_package(evidence_files,output/'evidence.tar')
    if before!={str(p):sha256_file(p) for p in files}:raise ValueError('input changed during staging')
    body={'schema_version':VERSION,'binding_id':bid,'serving_db_sha256':b['serving_db_sha256'],'inventory_id':b['inventory_id'],'mapping_sha256':b['mapping_sha256'],'artifacts':packages,'evidence_package_sha256':packaged['package_sha256'],'evidence_member_hashes':packaged['member_hashes'],'catalog_pointer_advance':False}
    result={**body,'stage_id':sha256_json(body)}
    with (output/'stage.json').open('x',encoding='utf-8') as f:json.dump(result,f,sort_keys=True,indent=2);f.write('\n')
    return result


def register_staged_records(*,stage_manifest,expected_stage_id,catalog,publication_receipts):
    """Pure catalog update for verified source receipts; never activate pointers."""
    doc=json.loads(Path(stage_manifest).read_text());body={k:v for k,v in doc.items() if k!='stage_id'}
    if doc.get('schema_version')!=VERSION or doc.get('stage_id')!=expected_stage_id or doc.get('stage_id')!=sha256_json(body) or doc.get('catalog_pointer_advance') is not False:raise ValueError('invalid stage identity')
    validate_catalog(catalog)
    if not doc.get('artifacts') or len({x['artifact_id'] for x in doc['artifacts']})!=len(doc['artifacts']):raise ValueError('duplicate or missing artifact identity')
    by_id={}
    for receipt in publication_receipts:
        validate_receipt(receipt,require_eligible=True);key=receipt['object_id']
        if key in by_id:raise ValueError('duplicate publication receipt')
        by_id[key]=receipt
    if set(by_id)!={x['artifact_id'] for x in doc['artifacts']}:raise ValueError('publication receipt inventory mismatch')
    updated=catalog
    for entry in doc['artifacts']:
        r=by_id[entry['artifact_id']];meta=r['object_metadata']
        if r['object_type']!='source' or meta.get('source_id')!='census_acs5' or meta.get('data_sha256')!=entry['data_sha256'] or r['package_sha256']!=entry['package_sha256'] or r['artifact_content_hash']!=entry['artifact_content_hash'] or r['logical_artifact_uri']!=f"artifact://source/census_acs5/{entry['artifact_id']}":raise ValueError('publication receipt differs from staged source')
        record={'object_type':'source','object_id':r['object_id'],'logical_artifact_uri':r['logical_artifact_uri'],'remote_repository':r['remote_repository'],'release_tag':r['release_tag'],'release_id':r['release_id'],'asset_id':r['asset_id'],'asset_filename':r['asset_filename'],'package_sha256':r['package_sha256'],'artifact_content_hash':r['artifact_content_hash'],'publication_receipt_id':r['receipt_id'],'publication_state':r['publication_state'],'metadata':meta}
        updated=add_record(updated,record,r)
    if updated['accepted']!=catalog['accepted']:raise ValueError('staged source registration changed accepted pointers')
    return updated


def materialize(*,stage_manifest,expected_stage_id,expected_binding_id,catalog,resolver,evidence_package,output):
    """Resolve exact source records from the existing catalog; never activate."""
    stage_manifest,evidence_package,output=map(Path,(stage_manifest,evidence_package,output))
    if output.exists():raise FileExistsError(output)
    if any(output.resolve().is_relative_to(p.resolve()) for p in (stage_manifest.parent,evidence_package.parent)):raise ValueError('output overlaps staged inputs')
    doc=json.loads(stage_manifest.read_text());body={k:v for k,v in doc.items() if k!='stage_id'}
    if doc.get('schema_version')!=VERSION or doc.get('stage_id')!=sha256_json(body) or doc.get('stage_id')!=expected_stage_id or doc.get('binding_id')!=expected_binding_id or doc.get('catalog_pointer_advance') is not False:raise ValueError('invalid stage identity')
    validate_catalog(catalog);members=doc.get('evidence_member_hashes',{})
    if sha256_file(evidence_package)!=doc['evidence_package_sha256']:raise ValueError('evidence transport hash mismatch')
    if not doc.get('artifacts') or len({x['vintage'] for x in doc['artifacts']})!=len(doc['artifacts']) or len({x['artifact_id'] for x in doc['artifacts']})!=len(doc['artifacts']):raise ValueError('duplicate or missing artifact identity')
    resolved=[]
    for entry in doc['artifacts']:
        matches=[r for r in catalog['immutable_records'] if r['object_type']=='source' and r['object_id']==entry['artifact_id']]
        if len(matches)!=1:raise ValueError('source artifact missing from catalog')
        record=matches[0]
        if record['metadata'].get('source_id')!='census_acs5' or record['metadata'].get('data_sha256')!=entry['data_sha256'] or record['package_sha256']!=entry['package_sha256'] or record['artifact_content_hash']!=entry['artifact_content_hash']:raise ValueError('catalog artifact identity mismatch')
        path=Path(resolver.resolve(record['logical_artifact_uri']))
        if path.is_dir():
            manifest=validate_artifact(path,expected_source_id='census_acs5')['manifest']
            if manifest['artifact_id']!=entry['artifact_id'] or manifest['artifact_content_hash']!=entry['artifact_content_hash']:raise ValueError('resolved source identity mismatch')
            with tempfile.TemporaryDirectory() as temp:
                packed=build_publication_package(path,Path(temp)/'source.tar')
            if packed['package_sha256']!=entry['package_sha256']:raise ValueError('resolved source package hash mismatch')
        elif not path.is_file() or sha256_file(path)!=entry['package_sha256']:raise ValueError('source package hash mismatch')
        resolved.append((entry,path))
    with tarfile.open(evidence_package,'r:') as archive:
        items=archive.getmembers()
        if len(items)!=len(members) or {m.name for m in items}!=set(members):raise ValueError('evidence member inventory mismatch')
        for item in items:
            if not item.isfile() or item.issym() or item.islnk() or len(PurePosixPath(item.name).parts)!=1 or item.name in ('.','..'):raise ValueError('unsafe evidence member')
        output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
        for item in items:
            src=archive.extractfile(item)
            if src is None:raise ValueError('unreadable evidence member')
            target=output/item.name
            with target.open('xb') as f:
                while chunk:=src.read(1024*1024):f.write(chunk)
            if sha256_file(target)!=members[item.name]:raise ValueError('evidence member hash mismatch')
    receipts=output/'receipts';receipts.mkdir()
    for path in output.glob('receipt__*.json'):path.rename(receipts/(path.name[len('receipt__'):]))
    for entry,path in resolved:
        target=output/f"acs5-{entry['vintage']}"
        if path.is_dir():
            target.mkdir(exist_ok=False)
            for source in path.iterdir():shutil.copyfile(source,target/source.name)
            validate_artifact(target,expected_source_id='census_acs5')
        else:extract_publication_package(path,target,expected_sha256=entry['package_sha256'])
    binding=json.loads((output/'binding.json').read_text())
    if binding.get('binding_id')!=doc['binding_id'] or binding.get('inventory_id')!=doc['inventory_id'] or binding.get('mapping_sha256')!=doc['mapping_sha256'] or binding.get('serving_db_sha256')!=doc['serving_db_sha256'] or binding.get('binding_id')!=sha256_json({k:v for k,v in binding.items() if k!='binding_id'}):raise ValueError('materialized binding identity mismatch')
    for filename,key in [('inventory.json','inventory_sha256'),('mapping.json','mapping_sha256'),('acceptance.json','acceptance_sha256'),('evidence.zip','evidence_sha256')]:
        if sha256_file(output/filename)!=binding.get(key):raise ValueError('materialized evidence identity mismatch: '+filename)
    load_acceptance(output/'acceptance.json',expected_sha256=binding['acceptance_sha256'],expected_id=binding['acceptance_identity'])
    inv,receipts,records,physical=verify_supplement_inventory(output/'inventory.json',doc['inventory_id'],doc['mapping_sha256']);_,omissions=reconcile_observations(records)
    if inv.get('acceptance_identity')!=binding['acceptance_identity'] or sorted(x['artifact_id'] for x in inv['artifacts'])!=binding['artifact_ids'] or sorted(x['vintage'] for x in inv['artifacts'])!=binding['artifact_vintages'] or sorted(x['receipt_sha256'] for x in receipts)!=binding['receipt_sha256s'] or len(physical)!=binding['physical_rows'] or len(omissions)!=binding['omission_count'] or sha256_json(omissions)!=binding['omissions_sha256']:raise ValueError('materialized inventory differs from binding')
    return {'stage_id':doc['stage_id'],'binding_id':doc['binding_id'],'materialized_artifacts':len(resolved),'catalog_changed':False,'activated':False}


def build_annual_aggregate(*, stage_manifest, expected_stage_id, catalog, resolver, evidence_package, output):
    """Verify an adoption stage and create a serving-independent annual package offline."""
    from core.source_artifacts.local_acs5_supplement import VERSION as AGG_VERSION, validate_aggregate
    output=Path(output)
    if output.exists(): raise FileExistsError(output)
    doc=json.loads(Path(stage_manifest).read_text())
    with tempfile.TemporaryDirectory() as td:
        scratch=Path(td)
        materialize(stage_manifest=stage_manifest,expected_stage_id=expected_stage_id,
                    expected_binding_id=doc['binding_id'],catalog=catalog,resolver=resolver,
                    evidence_package=evidence_package,output=scratch/'verified')
        verified=scratch/'verified';binding=json.loads((verified/'binding.json').read_text())
        files={n:verified/n for n in ('inventory.json','mapping.json','acceptance.json','evidence.zip')}
        for path in sorted((verified/'receipts').glob('*.json')): files['receipt__'+path.name]=path
        annual_evidence=scratch/'evidence.tar';packed=build_object_package(files,annual_evidence)
        artifacts=[{k:item[k] for k in ('vintage','artifact_id','artifact_content_hash','data_sha256','package_sha256')} for item in doc['artifacts']]
        body={'schema_version':AGG_VERSION,'inventory_id':binding['inventory_id'],'inventory_sha256':binding['inventory_sha256'],
              'mapping_sha256':binding['mapping_sha256'],'acceptance_identity':binding['acceptance_identity'],
              'acceptance_sha256':binding['acceptance_sha256'],'evidence_sha256':binding['evidence_sha256'],
              'evidence_package_sha256':packed['package_sha256'],'evidence_member_hashes':packed['member_hashes'],
              'artifacts':sorted(artifacts,key=lambda x:x['vintage'])}
        aggregate={**body,'aggregate_id':'local_acs5_supplement__'+sha256_json(body)};validate_aggregate(aggregate)
        manifest=scratch/'local-acs5-supplement.json';manifest.write_text(json.dumps(aggregate,sort_keys=True,indent=2)+'\n')
        package=build_object_package({'local-acs5-supplement.json':manifest,'evidence.tar':annual_evidence},output)
        return {'aggregate':aggregate,'artifact_content_hash':sha256_json(aggregate),**package}


def materialize_annual_aggregate(*, aggregate, evidence_package, catalog, resolver, output):
    """Verify all physical sources and immutable annual evidence without a serving binding."""
    from core.source_artifacts.local_acs5_supplement import validate_aggregate,verify_catalog_dependencies
    validate_aggregate(aggregate);verify_catalog_dependencies(catalog,aggregate)
    output=Path(output);evidence_package=Path(evidence_package)
    if output.exists():raise FileExistsError(output)
    if sha256_file(evidence_package)!=aggregate['evidence_package_sha256']:raise ValueError('annual evidence package hash mismatch')
    resolved=[]
    for entry in aggregate['artifacts']:
        record=next(r for r in catalog['immutable_records'] if r['object_type']=='source' and r['object_id']==entry['artifact_id'])
        path=Path(resolver.resolve(record['logical_artifact_uri']))
        if path.is_dir():
            manifest=validate_artifact(path,expected_source_id='census_acs5')['manifest']
            if manifest['artifact_id']!=entry['artifact_id'] or manifest['artifact_content_hash']!=entry['artifact_content_hash']:raise ValueError('source identity mismatch')
            with tempfile.TemporaryDirectory() as td:
                if build_publication_package(path,Path(td)/'source.tar')['package_sha256']!=entry['package_sha256']:raise ValueError('source transport hash mismatch')
        elif not path.is_file() or sha256_file(path)!=entry['package_sha256']:raise ValueError('source transport hash mismatch')
        resolved.append((entry,path))
    members=aggregate['evidence_member_hashes']
    with tarfile.open(evidence_package,'r:') as archive:
        items=archive.getmembers()
        if len(items)!=len(members) or {x.name for x in items}!=set(members):raise ValueError('annual evidence inventory mismatch')
        for item in items:
            if not item.isfile() or item.issym() or item.islnk() or len(PurePosixPath(item.name).parts)!=1:raise ValueError('unsafe annual evidence member')
        output.parent.mkdir(parents=True,exist_ok=True);output.mkdir(exist_ok=False)
        for item in items:
            src=archive.extractfile(item)
            if src is None:raise ValueError('unreadable evidence')
            (output/item.name).write_bytes(src.read())
            if sha256_file(output/item.name)!=members[item.name]:raise ValueError('annual evidence member mismatch')
    (output/'receipts').mkdir()
    for path in output.glob('receipt__*.json'):path.rename(output/'receipts'/path.name[len('receipt__'):])
    for entry,path in resolved:
        dest=output/f"acs5-{entry['vintage']}"
        if path.is_dir():
            dest.mkdir()
            for source in path.iterdir():
                if source.is_symlink() or not source.is_file():raise ValueError('unsafe source member')
                shutil.copyfile(source,dest/source.name)
        else:extract_publication_package(path,dest,expected_sha256=entry['package_sha256'])
    load_acceptance(output/'acceptance.json',expected_sha256=aggregate['acceptance_sha256'],expected_id=aggregate['acceptance_identity'])
    inventory,receipts,records,physical=verify_supplement_inventory(output/'inventory.json',aggregate['inventory_id'],aggregate['mapping_sha256'])
    if inventory.get('acceptance_identity')!=aggregate['acceptance_identity'] or sorted(x['artifact_id'] for x in inventory['artifacts'])!=sorted(x['artifact_id'] for x in aggregate['artifacts']):raise ValueError('annual inventory mismatch')
    from regime.local_acs5_successor import verify_transition
    verify_transition(aggregate, inventory, catalog, resolver)
    reconcile_observations(records)
    return {'aggregate_id':aggregate['aggregate_id'],'verified':True,'physical_rows':len(physical),'receipts':len(receipts)}
