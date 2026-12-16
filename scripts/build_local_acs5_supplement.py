"""Acquire a reviewed, resumable, multi-vintage experimental ACS5 supplement.

Manual only. Never publishes or changes production pointers or R3.
"""
from __future__ import annotations
import argparse,hashlib,json,os
from pathlib import Path
import requests
from core.source_artifacts.hashing import sha256_json
from core.source_artifacts.validation import validate_artifact
from regime.local_acs5_input import _verify_experimental_artifact
from sources.census_acs.local_zcta import EVIDENCE_SHA256, build_supplement, evidence_mapping, read_reviewed_evidence
from sources.census_acs.local_zcta_batch import load_acceptance,make_plan,request_batch,receipt_observations


def materialize_inventory(out, receipts, *, mapping_sha256, acceptance_identity, preflight_id, plan_id):
    records=receipt_observations(receipts);mapping_hash=mapping_sha256;artifacts=[]
    for year in sorted({r['vintage'] for r in records}):
        target=out/f'acs5-{year}';year_receipts=[r for r in receipts if r['batch']['vintage']==year]
        year_records=[r for r in records if r['vintage']==year]
        expected_snapshot=[{k:r[k] for k in ('vintage','zcta','request_state','params','summary_level','http_status','payload','missing_reason','batch_id','receipt_sha256') if k in r} for r in year_records]
        expected_snapshot.sort(key=lambda r:json.dumps(r,sort_keys=True,separators=(',',':')))
        if target.exists():
            manifest=validate_artifact(target,expected_source_id='census_acs5')['manifest']
            _verify_experimental_artifact(target,manifest['artifact_id'],mapping_hash)
            if (manifest.get('identity_context',{}).get('mapping_sha256')!=mapping_hash
                    or manifest.get('identity_context',{}).get('snapshot_sha256')!=sha256_json(expected_snapshot)):
                raise ValueError('existing artifact mapping or response mismatch')
        else:
            timestamp=max(r['retrieved_at'] for r in year_receipts)
            manifest=build_supplement(target,[r for r in records if r['vintage']==year],mapping_sha256=mapping_hash,
                evidence_sha256=EVIDENCE_SHA256,retrieved_at=timestamp,artifact_created_at=timestamp)
        artifacts.append({'vintage':year,'artifact_id':manifest['artifact_id'],'artifact_content_hash':manifest['artifact_content_hash'],
            'manifest_sha256':hashlib.sha256((target/'manifest.json').read_bytes()).hexdigest(),'data_sha256':manifest['data_sha256'],'lineage_sha256':manifest['lineage_sha256']})
    inventory={'schema_version':'local_acs5_supplement_inventory_v1','acceptance_identity':acceptance_identity,
        'preflight_id':preflight_id,'plan_id':plan_id,'mapping_sha256':mapping_hash,'receipt_sha256s':sorted(r['receipt_sha256'] for r in receipts),'artifacts':artifacts}
    inventory['inventory_id']=sha256_json(inventory);path=out/'inventory.json'
    if path.exists():
        if json.loads(path.read_text())!=inventory:raise ValueError('immutable inventory mismatch')
    else:
        with path.open('x',encoding='utf-8') as f:json.dump(inventory,f,sort_keys=True,indent=2);f.write('\n')
    return inventory


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('evidence','acceptance','mapping','preflight','output'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--provider-proof',type=Path);a=p.parse_args()
    root=Path('artifacts/local_acs5_experimental').resolve();out=a.output.resolve()
    if not out.is_relative_to(root) or out==root:raise ValueError('output must be inside experimental artifact root')
    acceptance=load_acceptance(a.acceptance);candidates=evidence_mapping(read_reviewed_evidence(a.evidence),Path('config/geo_manifest.generated.csv'))
    if acceptance['candidate_mappings']!=candidates:raise ValueError('acceptance scope differs from evidence')
    pre=json.loads(a.preflight.read_text());pre_id=pre['preflight_id']
    if sha256_json({k:v for k,v in pre.items() if k!='preflight_id'})!=pre_id or pre['acceptance_identity']!=acceptance['acceptance_identity']:raise ValueError('preflight identity mismatch')
    mapping_bytes=a.mapping.read_bytes();reviewed=json.loads(mapping_bytes)
    if not isinstance(reviewed,list) or not reviewed:raise ValueError('approved mapping list required')
    allowed={(m['zip_geo_id'],m['acs_vintage']):m for m in candidates};seen=set()
    for row in reviewed:
        key=(row['zip_geo_id'],row['acs_vintage']);candidate=allowed.get(key)
        if (key in seen or candidate is None or any(row.get(k)!=v for k,v in candidate.items()) or row.get('acceptance_identity')!=acceptance['acceptance_identity'] or row.get('reviewer_disposition')!='approved' or not row.get('reviewer')):raise ValueError('unapproved or out-of-scope mapping')
        seen.add(key)
    plan=make_plan(reviewed,mode=pre['plan']['mode'],chunk_size=pre['plan']['chunk_size'])
    if plan['plan_id']!=pre['plan']['plan_id']:raise ValueError('reviewed mapping does not cover exact preflight scope')
    if plan['mode']=='multi':
        if not a.provider_proof:raise ValueError('batch provider proof required; alternatively preflight single mode')
        proof=json.loads(a.provider_proof.read_text());pid=proof.pop('proof_id',None)
        if pid!=sha256_json(proof) or proof.get('plan_id')!=plan['plan_id'] or not proof.get('supports_tested_state_and_national_batches'):raise ValueError('invalid provider batch proof')
        receipts=proof.get('receipts',[])
        if len(receipts)!=2 or {r['batch']['vintage'] for r in receipts}!={2019,2024}:raise ValueError('missing representative provider proof')
        for receipt in receipts:
            receipt_observations([receipt])
            b=receipt['batch']; original=next((x for x in plan['batches'] if x['vintage']==b['vintage'] and x['request_state']==b['request_state'] and x['zctas'][:2]==b['zctas']),None)
            if original is None or receipt['missing'] or len(receipt['returned'])!=2:raise ValueError('incomplete or out-of-plan batch probe')
    credential=os.environ.get('CENSUS_API_KEY','').strip()
    if not credential:raise ValueError('CENSUS_API_KEY required')
    out.mkdir(parents=True,exist_ok=True);client=requests.Session();receipts=[]
    for batch in plan['batches']:receipts.append(request_batch(batch,session=client,credential=credential,receipt_dir=out/'receipts'))
    inventory=materialize_inventory(out,receipts,mapping_sha256=hashlib.sha256(mapping_bytes).hexdigest(),
        acceptance_identity=acceptance['acceptance_identity'],preflight_id=pre_id,plan_id=plan['plan_id'])
    print('Experimental supplement inventory:',inventory['inventory_id'])
if __name__=='__main__':main()
