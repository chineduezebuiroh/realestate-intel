"""Bounded provider batch-syntax probe; at most two representative requests."""
from __future__ import annotations
import argparse,json,os
from pathlib import Path
import requests
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.local_zcta_batch import request_batch


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--preflight',type=Path,required=True);p.add_argument('--receipt-dir',type=Path,required=True);a=p.parse_args()
    doc=json.loads(a.preflight.read_text());body={k:v for k,v in doc.items() if k!='preflight_id'}
    if sha256_json(body)!=doc['preflight_id']:raise ValueError('preflight identity mismatch')
    plan=doc['plan'];core={k:v for k,v in plan.items() if k!='plan_id'}
    if sha256_json(core)!=plan['plan_id'] or plan['mode']!='multi':raise ValueError('multi plan required')
    probes=[]
    for vintage in (2019,2024):
        source=next((b for b in plan['batches'] if b['vintage']==vintage and len(b['zctas'])>=2),None)
        if source is None:raise ValueError('two representative identities required for each geography type')
        zctas=source['zctas'][:2];params=dict(source['params']);params['for']='zip code tabulation area:'+','.join(zctas)
        item={'vintage':vintage,'request_state':source['request_state'],'zctas':zctas,'params':params,'summary_level':'860'}
        probes.append({**item,'batch_id':sha256_json(item)})
    credential=os.environ.get('CENSUS_API_KEY','').strip();client=requests.Session();receipts=[]
    for batch in probes:
        receipt=request_batch(batch,session=client,credential=credential,receipt_dir=a.receipt_dir)
        if receipt['missing'] or set(receipt['returned'])!=set(batch['zctas']):raise ValueError('provider did not return the exact requested batch; use single mode')
        receipts.append(receipt)
    proof={'schema_version':'local_acs5_batch_probe_v1','plan_id':plan['plan_id'],'receipts':receipts,'supports_tested_state_and_national_batches':True}
    proof['proof_id']=sha256_json(proof);path=a.receipt_dir/'batch_probe.json'
    with path.open('x',encoding='utf-8') as f:json.dump(proof,f,sort_keys=True,indent=2);f.write('\n')
    print('Provider batch probe passed; tested two identities per geography form. Larger chunks remain subject to response validation.')
if __name__=='__main__':main()
