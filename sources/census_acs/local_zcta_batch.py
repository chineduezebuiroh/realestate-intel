"""Deterministic experimental ACS5 batch plans and immutable request receipts."""
from __future__ import annotations
import hashlib
import json
import os
import re
import html
from urllib.parse import quote, quote_plus
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.artifact import VARIABLES
from sources.census_acs.local_zcta import geography_vintage, native_id, reconcile_observations

ACCEPTANCE_SHA256='b1a8c1738d96431c9a37582ddb2d3a1eef0336305b1448196b3b59b79be9758f'
ACCEPTANCE_ID='6556b9bd5ea3fccae42365cfa60f7e636e4580f24c6ea055c9c1c3e3d2129d8c'
GEO='zip code tabulation area'
CORE_13=frozenset('20002 20019 20020 20744 20772 20783 20743 20747 20906 20878 20874 20854 20852'.split())


def load_acceptance(path: Path, *, expected_sha256: str = ACCEPTANCE_SHA256, expected_id: str = ACCEPTANCE_ID) -> dict:
    content=path.read_bytes()
    if hashlib.sha256(content).hexdigest()!=expected_sha256: raise ValueError('acceptance file SHA256 mismatch')
    obj=json.loads(content); identity=obj.get('acceptance_identity')
    if identity!=expected_id or sha256_json({k:v for k,v in obj.items() if k!='acceptance_identity'})!=identity:
        raise ValueError('acceptance identity mismatch')
    return obj


def mapping_review(acceptance: dict, manifest: list[dict]) -> list[dict]:
    mappings=acceptance['candidate_mappings']; byzip=defaultdict(list)
    for m in mappings: byzip[m['zip_geo_id']].append(m)
    rel={r['zcta']:r for r in acceptance['relationship_review']}
    output=[]
    for geo in sorted(manifest, key=lambda r:r['geo_slug']):
        zip_id=geo['geo_slug'];code=geo['geo_name'].split(',')[0];matches=byzip.get(zip_id,[])
        years=sorted(m['acs_vintage'] for m in matches);r=rel.get(code)
        old=any(y<=2020 for y in years);new=any(y>=2021 for y in years)
        a=r.get('share_2010_land') if r else None;b=r.get('share_2020_land') if r else None
        comparable=old and new and a is not None and b is not None and a>=.90 and b>=.90
        if not years: cohort='never_matched'
        elif old and new and (a is None or b is None): cohort='relationship_unverified'
        elif old and new: cohort='continuous_geography_screen_pass' if comparable else 'boundary_discontinuity'
        elif new: cohort='new_2020_basis'
        else: cohort='discontinued_after_2010_basis'
        output.append({'zip_geo_id':zip_id,'zip5':code,'core_reference':code in CORE_13,'candidate_vintages':years,'acquisition_eligible_pairs':len(years),
            'cohort':cohort,'share_2010_land':a,'share_2020_land':b,
            'cross_state_2020':r.get('cross_state_2020') if r else None,'continuity_screen_pass':bool(comparable),
            'continuity_policy':'90_percent_bidirectional_land_screen_not_population_equivalence',
            'reviewer_disposition':'not_approved'})
    if set(byzip)-{x['zip_geo_id'] for x in output}:raise ValueError('acceptance mapping outside manifest')
    return output


def make_plan(mappings: list[dict], *, mode: str, chunk_size: int = 200) -> dict:
    if mode not in ('multi','single') or type(chunk_size) is not int or not 1<=chunk_size<=200:
        raise ValueError('invalid request mode or chunk size')
    groups=defaultdict(set); seen=set()
    for m in mappings:
        y=m['acs_vintage'];z=m['zcta'];state=m['request_state'];geography_vintage(y)
        if m['zcta_geo_id']!=native_id(z,y):raise ValueError('native identity mismatch')
        if y<=2019 and not re.fullmatch(r'[0-9]{2}',state):raise ValueError('state required')
        if y>=2020 and state:raise ValueError('unexpected state qualifier')
        key=(m['zip_geo_id'],y)
        if key in seen:raise ValueError('duplicate mapping pair')
        seen.add(key);groups[(y,state)].add(z)
    size=1 if mode=='single' else chunk_size; batches=[]
    for (y,state),codes in sorted(groups.items()):
        codes=sorted(codes)
        for i in range(0,len(codes),size):
            chunk=codes[i:i+size];params={'get':'NAME,'+','.join(VARIABLES),'for':GEO+':'+','.join(chunk)}
            if state:params['in']='state:'+state
            body={'vintage':y,'request_state':state,'zctas':chunk,'params':params,'summary_level':'860'}
            batches.append({**body,'batch_id':sha256_json(body)})
    plan={'schema_version':'local_acs5_batch_plan_v1','mode':mode,'chunk_size':size,'mapping_pair_count':len(seen),
        'maximum_metric_cells':len(seen)*len(VARIABLES),'group_count':len(groups),'request_count':len(batches),
        'batches':batches,'provider_batch_support':'not_verified' if mode=='multi' else 'single_identity'}
    return {**plan,'plan_id':sha256_json(plan)}


def validate_batch_response(batch: dict, status: int, payload: Any) -> dict:
    body={k:batch[k] for k in ('vintage','request_state','zctas','params','summary_level')}
    geography_vintage(batch['vintage']); codes=batch['zctas'];state=batch['request_state']
    if (batch.get('batch_id')!=sha256_json(body) or not codes or codes!=sorted(set(codes))
            or any(not re.fullmatch(r'[0-9]{5}',z) for z in codes) or batch['summary_level']!='860'):
        raise ValueError('invalid batch scope identity')
    if (batch['vintage']<=2019 and not re.fullmatch(r'[0-9]{2}',state)) or (batch['vintage']>=2020 and state):raise ValueError('invalid batch state')
    params={'get':'NAME,'+','.join(VARIABLES),'for':GEO+':'+','.join(codes)}
    if state:params['in']='state:'+state
    if batch['params']!=params:raise ValueError('batch request parameters mismatch')
    wanted=set(codes)
    if status==204:
        if payload is not None:raise ValueError('invalid 204 body')
        return {'returned':{},'missing':sorted(wanted),'missing_reason':'provider_no_content'}
    if status!=200 or not isinstance(payload,list) or len(payload)<1 or not isinstance(payload[0],list):raise ValueError('invalid provider batch response')
    header=payload[0]; expected={'NAME',GEO,*VARIABLES}
    if batch['request_state']:expected.add('state')
    if len(set(header))!=len(header) or set(header)!=expected:raise ValueError('batch response columns mismatch')
    returned={}
    for cells in payload[1:]:
        if not isinstance(cells,list) or len(cells)!=len(header):raise ValueError('invalid batch row')
        row=dict(zip(header,cells));z=row[GEO]
        if z not in wanted or z in returned or not row['NAME'] or (batch['request_state'] and row.get('state')!=batch['request_state']):raise ValueError('unexpected or duplicate batch identity')
        returned[z]=cells
    return {'returned':returned,'missing':sorted(wanted-set(returned)), 'missing_reason':'not_returned_in_200_response'}


def request_batch(batch: dict, *, session, credential: str, receipt_dir: Path,
                  authorization=None, expected_authorization_id=None) -> dict:
    """A completed exact-request receipt is immutable; failed calls are resumable."""
    if batch['vintage'] > 2024:
        if (not authorization or authorization.get('authorization_id') != expected_authorization_id
                or sha256_json({k:v for k,v in authorization.items() if k!='authorization_id'}) != expected_authorization_id
                or batch not in authorization['batches']['batches']
                or not authorization['plan']['candidate_acquisition']):
            raise ValueError('approved annual acquisition authorization required')
    if not credential:raise ValueError('credential required')
    body={k:batch[k] for k in ('vintage','request_state','zctas','params','summary_level')}
    if sha256_json(body)!=batch.get('batch_id'):raise ValueError('invalid batch identity')
    receipt_dir.mkdir(parents=True,exist_ok=True);path=receipt_dir/(batch['batch_id']+'.json')
    if path.exists():
        receipt=json.loads(path.read_text());raw={k:v for k,v in receipt.items() if k!='receipt_sha256'}
        if receipt.get('receipt_sha256')!=sha256_json(raw) or raw.get('batch')!=batch:raise ValueError('receipt mismatch')
        checked=validate_batch_response(batch,raw['http_status'],raw['payload'])
        if raw['returned']!=sorted(checked['returned']) or raw['missing']!=checked['missing'] or raw['missing_reason']!=checked['missing_reason']:raise ValueError('receipt accounting mismatch')
        return receipt
    try:
        resp=session.get(f"https://api.census.gov/data/{batch['vintage']}/acs/acs5",params={**batch['params'],'key':credential},timeout=60)
        status=resp.status_code
        if status==204:
            if resp.content!=b'':raise ValueError('invalid 204')
            payload=None
        elif status==200:payload=resp.json()
        else:raise ValueError('request failed')
    except Exception:raise ValueError('Census batch request failed or returned invalid JSON') from None
    checked=validate_batch_response(batch,status,payload)
    # Unrecognized/sentinel values are classified by the shared validator after
    # splitting; never write a receipt containing the credential.
    encoded=json.dumps(payload,ensure_ascii=False)
    if any(token and token in encoded for token in (credential,quote(credential,safe=''),quote_plus(credential),html.escape(credential))):raise ValueError('credential in provider payload')
    body={'schema_version':'local_acs5_batch_receipt_v1','batch':batch,'http_status':status,'payload':payload,'retrieved_at':datetime.now(timezone.utc).isoformat(),
          'returned':sorted(checked['returned']),'missing':checked['missing'],'missing_reason':checked['missing_reason']}
    receipt={**body,'receipt_sha256':sha256_json(body)}
    temp=receipt_dir/(batch['batch_id']+'.tmp')
    with temp.open('x',encoding='utf-8') as f:json.dump(receipt,f,sort_keys=True,separators=(',',':'));f.write('\n');f.flush();os.fsync(f.fileno())
    try:os.link(temp,path)
    finally:temp.unlink()
    return receipt


def receipt_observations(receipts: list[dict]) -> list[dict]:
    result=[]
    for receipt in receipts:
        body={k:v for k,v in receipt.items() if k!='receipt_sha256'}
        if receipt.get('receipt_sha256')!=sha256_json(body):raise ValueError('receipt hash mismatch')
        batch=body['batch'];checked=validate_batch_response(batch,body['http_status'],body['payload'])
        if body['returned']!=sorted(checked['returned']) or body['missing']!=checked['missing'] or body['missing_reason']!=checked['missing_reason']:raise ValueError('receipt accounting mismatch')
        header=body['payload'][0] if body['payload'] is not None else None
        for z,cells in sorted(checked['returned'].items()):
            params={'get':'NAME,'+','.join(VARIABLES),'for':GEO+':'+z}
            if batch['request_state']:params['in']='state:'+batch['request_state']
            result.append({'vintage':batch['vintage'],'zcta':z,'request_state':batch['request_state'],'params':params,
                           'summary_level':'860','http_status':200,'payload':[header,cells],
                           'batch_id':batch['batch_id'],'receipt_sha256':receipt['receipt_sha256']})
        for z in checked['missing']:
            params={'get':'NAME,'+','.join(VARIABLES),'for':GEO+':'+z}
            if batch['request_state']:params['in']='state:'+batch['request_state']
            result.append({'vintage':batch['vintage'],'zcta':z,'request_state':batch['request_state'],'params':params,
                           'summary_level':'860','http_status':body['http_status'],'payload':None,
                           'missing_reason':checked['missing_reason'],'batch_id':batch['batch_id'],'receipt_sha256':receipt['receipt_sha256']})
    reconcile_observations(result)
    return result


def plan_governed_local_cycle(*, target_month: str, active_inventory_id: str, active_vintage: int,
                              proposed_vintage: int | None = None, approval: dict | None = None,
                              provider: dict | None = None) -> dict:
    """Plan annual reuse or a reviewed future ZCTA release without provider calls.

    This offline interface never advances a catalog. Acquisition separately binds the
    preflight to reviewed provider evidence and the accepted aggregate.
    """
    if not isinstance(target_month,str) or not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',target_month):raise ValueError('invalid target month')
    if not isinstance(active_inventory_id,str) or not re.fullmatch(r'[0-9a-f]{64}',active_inventory_id):raise ValueError('immutable active inventory identity required')
    if type(active_vintage) is not int or active_vintage<2011:raise ValueError('invalid active vintage')
    base={'schema_version':'local_acs5_cycle_plan_v1','target_month':target_month,'active_inventory_id':active_inventory_id,'active_vintage':active_vintage,'catalog_pointer_advance':False}
    if proposed_vintage is None or proposed_vintage==active_vintage:
        result={**base,'action':'reuse_immutable_inventory','provider_readiness_check_required':False,'candidate_acquisition':False}
    else:
        if type(proposed_vintage) is not int or proposed_vintage<=active_vintage:raise ValueError('new vintage must advance')
        if not isinstance(approval,dict):raise ValueError('explicit new-vintage approval required')
        identifier=approval.get('approval_id');body={k:v for k,v in approval.items() if k!='approval_id'}
        if identifier!=sha256_json(body) or approval.get('vintage')!=proposed_vintage or approval.get('reviewer_disposition')!='approved' or not approval.get('reviewer') or not re.fullmatch(r'[0-9a-f]{64}',str(approval.get('provider_geography_evidence_sha256',''))) or not re.fullmatch(r'[0-9a-f]{64}',str(approval.get('acceptance_identity',''))):raise ValueError('invalid new-vintage approval or provider evidence')
        mappings=approval.get('mappings')
        if not isinstance(mappings,list) or not mappings:raise ValueError('explicit approved geography mappings required')
        keys=set();codes=set()
        for row in mappings:
            if not isinstance(row,dict) or row.get('acs_vintage')!=proposed_vintage or row.get('reviewer_disposition')!='approved' or not row.get('reviewer') or row.get('acceptance_identity')!=approval['acceptance_identity']:raise ValueError('unapproved future mapping')
            code=row.get('zcta');geo=row.get('zip_geo_id');basis=row.get('geography_vintage')
            if not isinstance(geo,str) or not geo.endswith('__zip') or not isinstance(code,str) or not re.fullmatch(r'\d{5}',code) or type(basis) is not int or row.get('zcta_geo_id')!=f'zcta_{code}__{basis}' or row.get('boundary_equivalence')!='not_established':raise ValueError('invalid future geography identity')
            if geo in keys:raise ValueError('duplicate future ZIP mapping')
            keys.add(geo);codes.add(code)
        if len(codes)!=len(keys):raise ValueError('ambiguous future native mapping')
        result={**base,'action':'preflight_new_vintage','proposed_vintage':proposed_vintage,'approval_id':identifier,'zctas':sorted(codes),'summary_level':'860','params':{'get':'NAME,'+','.join(VARIABLES),'for':GEO+':'+','.join(sorted(codes))},'provider_readiness_check_required':True,'candidate_acquisition':False,'execution_blocked_reason':'provider_evidence_and_authorization_required'}
        if provider is not None:
            from sources.census_acs.historical import exact_dataset, validate_metadata
            if (proposed_vintage != active_vintage + 1
                    or not isinstance(provider, dict)
                    or sha256_json(provider) != approval['provider_geography_evidence_sha256']
                    or set(provider) != {'dataset','available','geography_vintage','summary_level','variables','zctas'}
                    or provider['available'] is not True or provider['summary_level'] != '860'
                    or provider['geography_vintage'] != 2020 or provider['zctas'] != sorted(codes)
                    or any(m['geography_vintage'] != 2020 for m in mappings)
                    or not isinstance(provider['dataset'], dict) or not isinstance(provider['variables'], dict)
                    or set(provider['variables']) != set(VARIABLES)):
                raise ValueError('provider availability, geography or variable evidence mismatch')
            exact_dataset('census_acs5', proposed_vintage, {'dataset':[provider['dataset']]})
            validate_metadata(provider, source_id='census_acs5', vintage=proposed_vintage)
            result.update(provider_readiness_check_required=False, candidate_acquisition=True,
                          execution_blocked_reason='acquisition_authorization_required')
    return {**result,'plan_id':sha256_json(result)}
