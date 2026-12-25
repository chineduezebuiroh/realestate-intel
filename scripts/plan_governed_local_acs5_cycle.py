"""Offline Local annual reuse/future preflight; no provider or catalog writes."""
import argparse,json
from pathlib import Path
from core.source_artifacts.hashing import sha256_json
from regime.local_acs5_governed import VERSION
from sources.census_acs.local_zcta_batch import plan_governed_local_cycle


def plan(binding_path,output,target_month,*,proposed_vintage=None,approval_path=None,provider_path=None):
    binding_path=Path(binding_path);output=Path(output)
    if output.exists():raise FileExistsError(output)
    if output.resolve()==binding_path.resolve():raise ValueError('output overlaps input')
    b=json.loads(binding_path.read_text());identity=b.get('binding_id')
    if b.get('schema_version')!=VERSION or identity!=sha256_json({k:v for k,v in b.items() if k!='binding_id'}):raise ValueError('invalid binding identity')
    vintages=b.get('artifact_vintages')
    if not vintages or any(type(x) is not int for x in vintages) or vintages!=sorted(set(vintages)):raise ValueError('invalid inventory vintages')
    approval=json.loads(Path(approval_path).read_text()) if approval_path else None
    provider=json.loads(Path(provider_path).read_text()) if provider_path else None
    result=plan_governed_local_cycle(target_month=target_month,active_inventory_id=b['inventory_id'],active_vintage=max(vintages),proposed_vintage=proposed_vintage,approval=approval,provider=provider)
    result={**result,'binding_id':identity};result['plan_id']=sha256_json({k:v for k,v in result.items() if k!='plan_id'})
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('x',encoding='utf-8') as f:json.dump(result,f,sort_keys=True,indent=2);f.write('\n')
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binding',required=True);p.add_argument('--target-month',required=True);p.add_argument('--proposed-vintage',type=int);p.add_argument('--approval');p.add_argument('--provider');p.add_argument('--output',required=True)
    a=p.parse_args();print(json.dumps(plan(a.binding,a.output,a.target_month,proposed_vintage=a.proposed_vintage,approval_path=a.approval,provider_path=a.provider),sort_keys=True,indent=2))
if __name__=='__main__':main()
