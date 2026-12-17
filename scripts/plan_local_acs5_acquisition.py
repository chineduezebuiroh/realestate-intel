"""Offline Local ACS5 mapping review and batch preflight; never acquires history."""
from __future__ import annotations
import argparse,csv,json
from pathlib import Path
from collections import Counter
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.local_zcta_batch import CORE_13,load_acceptance,make_plan,mapping_review


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--acceptance',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--manifest',type=Path,default=Path('config/geo_manifest.generated.csv'))
    p.add_argument('--mode',choices=('multi','single'),default='multi');p.add_argument('--chunk-size',type=int,default=200)
    a=p.parse_args(); acceptance=load_acceptance(a.acceptance)
    with a.manifest.open(newline='',encoding='utf-8') as f: geos=[r for r in csv.DictReader(f) if r['level']=='zip' and r['include_redfin']=='1']
    if len(geos)!=139:raise ValueError('unexpected Local universe')
    mappings=acceptance['candidate_mappings'];review=mapping_review(acceptance,geos);plan=make_plan(mappings,mode=a.mode,chunk_size=a.chunk_size)
    if len(mappings)!=1476 or len({(m['zip_geo_id'],m['acs_vintage']) for m in mappings})!=1476:raise ValueError('unexpected candidate scope')
    expected={'continuous_geography_screen_pass':74,'boundary_discontinuity':29,'new_2020_basis':6,'discontinued_after_2010_basis':1,'never_matched':29}
    if dict(Counter(x['cohort'] for x in review))!=expected:raise ValueError('mapping cohort counts differ from independently reviewed evidence')
    if {r['zip5'] for r in review if r['core_reference'] and r['continuity_screen_pass']}!=CORE_13:raise ValueError('core reference review differs from accepted evidence')
    if len({m['zcta'] for m in mappings})!=110 or acceptance.get('missing_relationship_zctas'):
        raise ValueError('ZCTA identity or relationship completeness mismatch')
    result={'schema_version':'local_acs5_acquisition_preflight_v1','acceptance_identity':acceptance['acceptance_identity'],
            'mapping_review':review,'cohort_counts':dict(sorted(Counter(x['cohort'] for x in review).items())),
            'plan':plan,'approved':False,'provider_verification_required':a.mode=='multi',
            'note':'Candidate planning is not mapping approval or acquisition authorization.'}
    result['preflight_id']=sha256_json(result)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x',encoding='utf-8') as f:json.dump(result,f,sort_keys=True,indent=2);f.write('\n')
    print('Candidate pairs:',plan['mapping_pair_count'],'maximum metric cells:',plan['maximum_metric_cells'])
    print('Theoretical unchunked groups:',plan['group_count'],'planned requests:',plan['request_count'])
    print('Cohorts:',result['cohort_counts'])
    if a.mode=='multi':print('Provider multi-identity support remains unverified; do not acquire until the separate bounded probe passes.')
if __name__=='__main__':main()
