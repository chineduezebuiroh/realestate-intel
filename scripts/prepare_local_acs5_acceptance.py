"""Offline acceptance of reviewed L-ACS.2A.5 evidence and Census relationship files.

No network, acquisition, database mutation, or scoring. See docs contract.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import json
import urllib.request
from collections import defaultdict
from pathlib import Path
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.local_zcta import EVIDENCE_SHA256, evidence_mapping, read_reviewed_evidence, request_plan


def digest(path): return hashlib.sha256(path.read_bytes()).hexdigest()

def relationship_review(change_path, county_path, *, old_col, new_col, intersection_col, old_area_col, new_area_col, county_zcta_col, county_col, delimiter='|'):
    with change_path.open(newline='', encoding='utf-8-sig') as f: change = list(csv.DictReader(f, delimiter=delimiter))
    with county_path.open(newline='', encoding='utf-8-sig') as f: counties = list(csv.DictReader(f, delimiter=delimiter))
    if not change or not counties: raise ValueError('empty relationship file')
    if not {old_col,new_col,intersection_col,old_area_col,new_area_col} <= set(change[0]) or not {county_zcta_col,county_col} <= set(counties[0]): raise ValueError('relationship column names not present')
    old_links=defaultdict(set); new_links=defaultdict(set); intersections=defaultdict(int); old_areas={}; new_areas={}
    for r in change:
        old,new=r[old_col].strip(),r[new_col].strip()
        if (old and (len(old)!=5 or not old.isdigit())) or (new and (len(new)!=5 or not new.isdigit())) or not (old or new): raise ValueError('invalid ZCTA relationship code')
        def area(field):
            value=r[field].strip()
            if not value: return None
            value=int(value)
            if value<0: raise ValueError('negative land area')
            return value
        overlap,old_area,new_area=(area(k) for k in (intersection_col,old_area_col,new_area_col))
        if old:
            if old_area is None: raise ValueError('missing old geography area')
            if old in old_areas and old_areas[old]!=old_area: raise ValueError('inconsistent old geography area')
            old_areas[old]=old_area; old_links[old]
        if new:
            if new_area is None: raise ValueError('missing new geography area')
            if new in new_areas and new_areas[new]!=new_area: raise ValueError('inconsistent new geography area')
            new_areas[new]=new_area; new_links[new]
        if old and new:
            if overlap is None: raise ValueError('missing intersection area')
            intersections[(old,new)]+=overlap;old_links[old].add(new);new_links[new].add(old)
    states=defaultdict(set)
    for r in counties:
        z,c=r[county_zcta_col].strip(),r[county_col].strip()
        if not z or not c: continue
        if len(z)!=5 or not z.isdigit() or len(c)!=5 or not c.isdigit(): raise ValueError('invalid county relationship identity')
        states[z].add(c[:2])
    result=[]
    for z in sorted(set(old_links)|set(new_links)):
        common=intersections.get((z,z),0);a=old_areas.get(z);b=new_areas.get(z)
        if a and common>a or b and common>b: raise ValueError('intersection exceeds geography land area')
        result.append({'zcta':z,'same_code_intersection_land':common,'share_2010_land':common/a if a else None,
            'share_2020_land':common/b if b else None,'related_2020_zctas':sorted(old_links[z]),
            'related_2010_zctas':sorted(new_links[z]),'county_states_2020':sorted(states[z]),
            'cross_state_2020':(len(states[z])>1 if states[z] else None),'caveat':'land-area overlap does not measure population equivalence'})
    return result

RELATIONSHIP_URLS = {
    'change': 'https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta510_zcta520_natl.txt',
    'county': 'https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_county20_natl.txt',
}

def download_relationships(directory):
    """Download exactly the two specified Census files, never overwrite."""
    directory.mkdir(parents=True, exist_ok=False)
    result = {}
    for label, url in RELATIONSHIP_URLS.items():
        with urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'local-acs5-acceptance/1.0'}), timeout=45) as response:
            if response.geturl() != url: raise ValueError('unexpected relationship redirect')
            data = response.read(50000001)
        if not data or len(data) > 50000000 or data.lstrip().lower().startswith((b'<html', b'<!doctype')):
            raise ValueError('invalid or oversized relationship response')
        path = directory / (label + '.txt')
        with path.open('xb') as f: f.write(data)
        result[label] = path
    return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for flag in ('evidence','output'): p.add_argument('--'+flag,required=True,type=Path)
    for flag in ('change-file','county-file','download-directory'): p.add_argument('--'+flag,type=Path)
    p.add_argument('--manifest',type=Path,default=Path('config/geo_manifest.generated.csv'))
    for flag,default in {'old-col':'GEOID_ZCTA5_10','new-col':'GEOID_ZCTA5_20','intersection-col':'AREALAND_PART','old-area-col':'AREALAND_ZCTA5_10','new-area-col':'AREALAND_ZCTA5_20','county-zcta-col':'GEOID_ZCTA5_20','county-col':'GEOID_COUNTY_20'}.items(): p.add_argument('--'+flag,default=default)
    p.add_argument('--delimiter',default='|');a=p.parse_args()
    files=read_reviewed_evidence(a.evidence); mappings=evidence_mapping(files,a.manifest)
    if a.download_directory:
        if a.change_file or a.county_file: p.error('use either download directory or both local relationship files')
        downloaded=download_relationships(a.download_directory); a.change_file=downloaded['change']; a.county_file=downloaded['county']
    if not a.change_file or not a.county_file: p.error('two relationship files or a download directory are required')
    review=relationship_review(a.change_file,a.county_file,old_col=a.old_col,new_col=a.new_col,intersection_col=a.intersection_col,old_area_col=a.old_area_col,new_area_col=a.new_area_col,county_zcta_col=a.county_zcta_col,county_col=a.county_col,delimiter=a.delimiter)
    candidates={m['zcta'] for m in mappings}; selected=[r for r in review if r['zcta'] in candidates]
    output={'schema_version':'local_acs5_acceptance_v1','evidence_sha256':EVIDENCE_SHA256,
        'manifest_sha256':digest(a.manifest),'change_file_sha256':digest(a.change_file),'county_file_sha256':digest(a.county_file),
        'mapping_version':'local_zip_zcta_same_code_proxy_v1','candidate_mappings':mappings,
        'requests':request_plan(mappings),'relationship_review':selected,
        'missing_relationship_zctas':sorted(candidates-{r['zcta'] for r in selected}),
        'approval':'not_recorded','limitations':['same-code is a proxy, not ZIP boundary equivalence','land overlap is not population equivalence','review exceptions and state-qualified identities before acquisition']}
    output['acceptance_identity']=sha256_json(output)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x',encoding='utf-8') as f: json.dump(output,f,sort_keys=True,indent=2);f.write('\n')
    print('wrote candidate acceptance; no acquisition or approval performed')
if __name__=='__main__':main()
